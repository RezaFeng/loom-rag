# -*- coding: utf-8 -*-
"""PR25 支柱 C（视觉、存储、稀疏编码、发布、QoS、派发与 Worker）全量等价性、围栏与微基准测试。"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import math
import re
import sys
import time
import zlib
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import BackgroundTasks
from PIL import Image
from pypinyin import Style, lazy_pinyin
from redis.exceptions import ResponseError
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException, QoSDeferred
from app.core.enums import (
    BBoxPrecision,
    BuildStatus,
    CircuitCompartment,
    ContentLayer,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
    QoSPriority,
    VisionProviderKind,
)
from app.core.transitions import TransitionConflictKind, normalize_clock_time
from app.documents.docpack import build_indexed_zip64_docpack
from app.integrations.qos import (
    LUA_ACQUIRE_BULK_ATOMIC,
    LUA_ACQUIRE_LEASE,
    LUA_LIST_LEASES,
    LUA_POOL_WAIT,
    LUA_RECORD_WINDOW,
    LUA_RELEASE_AND_RECORD_WINDOW,
    LUA_RELEASE_LEASE,
    LUA_RENEW_LEASE,
    LUA_THROTTLE,
    CompartmentCircuitBreaker,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    VisionBlock,
    VisionPageCache,
    VisionPageResult,
    VisionProviderRegistry,
    compute_image_sha256,
)
from app.models.base import Base, shanghai_now
from app.models.document import KbActivePointer, KbBulkAdmission, KbChunkEvidence, KbDocBuild, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord, DOMNode, SourceRef, UnifiedDOM
from app.services.document_service import reconcile_orphan_objects
from app.services.ingestion import admission as admission_mod
from app.services.ingestion import dispatcher as dispatcher_mod
from app.services.ingestion import transitions as transitions_mod
from app.services.ingestion import upload_streaming as upload_streaming_mod
from app.services.ingestion import worker_runner as worker_runner_mod
from app.services.publication import indexer as indexer_mod
from app.services.publication import mutations as mutations_mod
from app.services.publication.chunk_loader import load_chunks_from_docpack_key
from app.services.publication.cleanup import cleanup_build_artifacts
from app.services.publication.mutations import enqueue_outbox_event_in_tx
from app.services.publication.tables import delete_structured_tables_for_document, extract_and_upload_structured_tables
from app.tasks import pg_dispatcher as pg_dispatcher_mod
from app.utils import sparse_encoder as sparse_mod
from app.utils.html_table import TableCellSpec, TableGrid

# --- Merged from test_pr25_ingest_publish_perf.py ---


def _make_png_bytes(color: tuple[int, int, int] = (255, 255, 255), size: tuple[int, int] = (32, 32)) -> bytes:
    """生成最小合法 PNG 字节流用于视觉解析测试。"""
    img = Image.new("RGB", size, color=color)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _make_multipage_pdf_bytes(num_pages: int = 4) -> bytes:
    """使用 Pillow 生成多页真实 PDF 字节流用于 pypdfium2 单文档复用测试。"""
    pages = [Image.new("RGB", (64, 64), color=(240, 240 - (i % 5) * 10, 255)) for i in range(num_pages)]
    buf = io.BytesIO()
    pages[0].save(buf, format="PDF", save_all=True, append_images=pages[1:])
    return buf.getvalue()


def test_mineru_pdf_batch_single_pdfium_doc_and_precomputed_sha256(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 MinerU 批路径复用单个 pypdfium2.PdfDocument、透传 content_sha256 且并发读写缓存。"""
    import pypdfium2

    pdf_bytes = _make_multipage_pdf_bytes(num_pages=4)
    precomputed_sha = compute_image_sha256(pdf_bytes)

    pdfium_open_calls = 0
    real_pdf_doc = pypdfium2.PdfDocument

    def _counting_pdf_doc(*args: Any, **kwargs: Any) -> Any:
        nonlocal pdfium_open_calls
        pdfium_open_calls += 1
        return real_pdf_doc(*args, **kwargs)

    monkeypatch.setattr(pypdfium2, "PdfDocument", _counting_pdf_doc)

    # 断言不重复对 pdf_bytes 做 SHA-256 哈希
    def _forbid_rehash(_: bytes) -> str:
        raise AssertionError("传入 content_sha256 时不应重复计算 pdf_bytes 哈希")

    monkeypatch.setattr("app.integrations.vision_spi.compute_image_sha256", _forbid_rehash)

    batch_calls: list[int] = []

    class _FakeMinerUClient:
        async def aio_batch_two_step_extract(self, pil_images: list[Image.Image]) -> list[list[dict[str, Any]]]:
            batch_calls.append(len(pil_images))
            await asyncio.sleep(0.01)
            return [[{"type": "text", "bbox": [0.1, 0.1, 0.9, 0.2], "content": f"mineru-page-{idx + 1}"}] for idx in range(len(pil_images))]

    async def _run() -> dict[int, VisionPageResult]:
        storage = RustFSClient(enabled=False, local_dir=tmp_path / "storage")
        cache = VisionPageCache(storage=storage)
        provider = MinerUProvider(mineru_client=_FakeMinerUClient(), model_ver="mineru-pr25")
        registry = VisionProviderRegistry(providers=[provider], cache=cache)

        # 预热第 2 页缓存
        cached_p2 = VisionPageResult(
            page_no=2,
            blocks=[VisionBlock(kind="paragraph", text="cached-page-2", bbox=[100, 100, 900, 200])],
            bbox_precision=BBoxPrecision.EXACT_ELEMENT,
            confidence=0.96,
            provider_kind=VisionProviderKind.MINERU,
        )
        await cache.put(
            VisionProviderKind.MINERU,
            b"",
            cached_p2,
            page_no=2,
            model_ver="mineru-pr25",
            content_sha256=precomputed_sha,
        )

        return await registry.parse_pdf_batch_with_fallback(
            pdf_bytes,
            page_nos=[4, 2, 1, 3],
            slice_fn=lambda b, _s, _e: b,
            render_page_fn=lambda _b, _p: None,
            prefer_layout=True,
            use_cache=True,
            content_sha256=precomputed_sha,
        )

    results = asyncio.run(_run())

    assert list(results.keys()) == [1, 2, 3, 4]
    assert pdfium_open_calls == 1
    assert batch_calls == [3]  # 仅对未缓存的 [1, 3, 4] 调用一次批提取
    assert results[2].cached is True
    assert results[2].plain_text() == "cached-page-2"
    assert results[1].plain_text() == "mineru-page-1"
    assert results[3].plain_text() == "mineru-page-2"
    assert results[4].plain_text() == "mineru-page-3"


def test_vision_fallback_bounded_concurrency_deterministic_order() -> None:
    """验证逐页回退循环并发上限为 Semaphore(8) 且输出页序确定。"""
    png_bytes = _make_png_bytes()
    active = 0
    max_active = 0

    class _FailingBatchPaddle(PaddleOCRProvider):
        async def parse_pdf_batch(self, *args: Any, **kwargs: Any) -> list[VisionPageResult]:
            raise RuntimeError("batch endpoint down")

        async def parse_page(self, image_bytes: bytes, *, page_no: int = 1, **kwargs: Any) -> VisionPageResult:
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            try:
                await asyncio.sleep(0.015 * ((13 - page_no) % 4 + 1) * 0.25)
                return VisionPageResult(
                    page_no=page_no,
                    blocks=[VisionBlock(kind="paragraph", text=f"fallback-p{page_no}", bbox=[0, 0, 1000, 1000])],
                    bbox_precision=BBoxPrecision.EXACT_ELEMENT,
                    confidence=0.95,
                    provider_kind=VisionProviderKind.PADDLEOCR,
                )
            finally:
                active -= 1

    class _BackupMinerU(MinerUProvider):
        async def parse_page(self, image_bytes: bytes, *, page_no: int = 1, **kwargs: Any) -> VisionPageResult:
            return VisionPageResult(
                page_no=page_no,
                blocks=[VisionBlock(kind="paragraph", text=f"backup-p{page_no}")],
                bbox_precision=BBoxPrecision.PAGE_ANCHOR,
                confidence=0.95,
                provider_kind=VisionProviderKind.MINERU,
            )

    registry = VisionProviderRegistry(
        providers=[
            _FailingBatchPaddle(transport=lambda _: {}),
            _BackupMinerU(mineru_client=object()),
        ],
    )
    page_nos = list(range(1, 13))
    results = asyncio.run(
        registry.parse_pdf_batch_with_fallback(
            b"%PDF-1.4 synthetic",
            page_nos=page_nos,
            slice_fn=lambda b, _s, _e: b,
            render_page_fn=lambda _b, _p: png_bytes,
            use_cache=False,
        ),
    )

    assert list(results.keys()) == page_nos
    assert [results[p].plain_text() for p in page_nos] == [f"fallback-p{p}" for p in page_nos]
    assert 2 <= max_active <= 8


def test_storage_delete_objects_s3_batching_and_partial_failure() -> None:
    """验证 S3 批量删除按 1000 键分批且部分失败逐键上报、绝不误记为已删除。"""
    batch_sizes: list[int] = []

    class _FakeS3Client:
        def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
            assert Bucket == "kb-docpack"
            objs = Delete["Objects"]
            batch_sizes.append(len(objs))
            deleted = []
            errors = []
            for item in objs:
                k = item["Key"]
                if k in {"k-0005", "k-1001"}:
                    errors.append({"Key": k, "Code": "AccessDenied", "Message": "denied"})
                else:
                    deleted.append({"Key": k})
            return {"Deleted": deleted, "Errors": errors}

    storage = RustFSClient(enabled=True, client=_FakeS3Client())
    keys = [f"k-{i:04d}" for i in range(1005)]
    deleted, failed = asyncio.run(storage.delete_objects("kb-docpack", keys))

    assert batch_sizes == [1000, 5]
    assert len(deleted) == 1003
    assert set(deleted).isdisjoint({"k-0005", "k-1001"})
    assert dict(failed) == {
        "k-0005": "AccessDenied: denied",
        "k-1001": "AccessDenied: denied",
    }


def test_storage_delete_objects_local_partial_failure_and_reconcile(tmp_path: Path) -> None:
    """验证本地批量删除与 reconcile_orphan_objects 逐键上报失败、不误删受引用对象。"""

    async def _run() -> None:
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

        storage = RustFSClient(enabled=False, local_dir=tmp_path / "storage")
        await storage.put_object(storage.bucket_docpack, "orphan/ok.zip", b"orphan1")
        await storage.put_object(storage.bucket_docpack, "orphan/fail.zip", b"orphan2")
        await storage.put_object(storage.bucket_docpack, "live/keep.zip", b"live")

        orig_delete_objects = storage.delete_objects

        async def _partial_fail_delete(bucket: str, keys: list[str]) -> tuple[list[str], list[tuple[str, str]]]:
            good = [k for k in keys if k != "orphan/fail.zip"]
            bad = [(k, "SimulatedIOError: locked") for k in keys if k == "orphan/fail.zip"]
            deleted_good, failed_good = await orig_delete_objects(bucket, good)
            return deleted_good, failed_good + bad

        storage.delete_objects = _partial_fail_delete  # type: ignore[method-assign]

        async with session_factory() as db:
            db.add(
                KbDocument(
                    doc_uid="doc-live-1",
                    tenant_id="t1",
                    kb_id="kb1",
                    title="Live Doc",
                    mime_type="text/markdown",
                    doc_sha256="b" * 64,
                    raw_object_key="bb/bb/" + ("b" * 64),
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    docpack_object_key="live/keep.zip",
                ),
            )
            await db.commit()

            report = await reconcile_orphan_objects(
                db,
                storage_client=storage,
                grace_period_seconds=0,
                dry_run=False,
            )

        docpack_rep = report["buckets"]["docpack"]
        assert docpack_rep["orphans"] == 2
        assert docpack_rep["deleted"] == 1
        assert docpack_rep["deleted_keys"] == ["orphan/ok.zip"]
        assert docpack_rep["failed"] == 1
        assert docpack_rep["failed_keys"] == [{"key": "orphan/fail.zip", "error": "SimulatedIOError: locked"}]
        assert report["failed_total"] == 1
        assert await storage.exists(storage.bucket_docpack, "live/keep.zip") is True
        assert await storage.exists(storage.bucket_docpack, "orphan/ok.zip") is False
        assert await storage.exists(storage.bucket_docpack, "orphan/fail.zip") is True
        await engine.dispose()

    asyncio.run(_run())


def test_cleanup_build_artifacts_batches_parquet_check_and_delete(tmp_path: Path) -> None:
    """验证 cleanup_build_artifacts 批量校验共享 Parquet 并调用 delete_objects 批量删除。"""

    async def _run() -> None:
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

        storage = RustFSClient(enabled=False, local_dir=tmp_path / "storage")
        await storage.put_object(storage.bucket_docpack, "dp/retired.zip", b"dp")
        await storage.put_object(storage.bucket_parquet, "t1/kb1/b-old/t1.parquet", b"p1")
        await storage.put_object(storage.bucket_parquet, "t1/kb1/b-old/t2.parquet", b"p2")
        await storage.put_object(storage.bucket_parquet, "t1/kb1/b-old/shared.parquet", b"ps")

        delete_calls: list[tuple[str, list[str]]] = []
        orig_delete_objects = storage.delete_objects

        async def _spy_delete_objects(bucket: str, keys: list[str]) -> tuple[list[str], list[tuple[str, str]]]:
            delete_calls.append((bucket, list(keys)))
            return await orig_delete_objects(bucket, keys)

        storage.delete_objects = _spy_delete_objects  # type: ignore[method-assign]

        old_time = datetime.now(tz=UTC) - timedelta(hours=2)
        async with session_factory() as db:
            db.add(
                KbDocBuild(
                    build_uid="b-old",
                    tenant_id="t1",
                    kb_id="kb1",
                    doc_uid="d1",
                    doc_version=1,
                    generation=1,
                    build_status=BuildStatus.RETIRED.value,
                    docpack_object_key="dp/retired.zip",
                    raw_object_key="aa/bb/raw1",
                    manifest_json={"parquet_object_keys": ["t1/kb1/b-old/t1.parquet", "t1/kb1/b-old/t2.parquet", "t1/kb1/b-old/shared.parquet"]},
                    update_time=old_time,
                ),
            )
            db.add(
                KbTableMeta(
                    table_uid="tbl-shared",
                    tenant_id="t1",
                    kb_id="kb1",
                    doc_uid="d1",
                    doc_version=2,
                    build_uid="b-new",
                    table_title="Shared",
                    schema_json={},
                    row_count=10,
                    parquet_object_key="t1/kb1/b-old/shared.parquet",
                ),
            )
            await db.commit()

            report = await cleanup_build_artifacts(
                db,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="d1",
                build_uid="b-old",
                storage=storage,
                retention_seconds=60,
            )

        assert report.cleaned is True
        assert "t1/kb1/b-old/shared.parquet" in report.preserved_shared_objects
        assert len(delete_calls) == 2  # 1x docpack, 1x parquet batch
        parquet_call = next(keys for bucket, keys in delete_calls if bucket == storage.bucket_parquet)
        assert set(parquet_call) == {"t1/kb1/b-old/t1.parquet", "t1/kb1/b-old/t2.parquet"}
        assert await storage.exists(storage.bucket_parquet, "t1/kb1/b-old/shared.parquet") is True
        await engine.dispose()

    asyncio.run(_run())


def test_chunk_loader_single_suffix_index_and_concurrent_builds(tmp_path: Path) -> None:
    """验证 chunk_loader 单次后缀 Range 读索引、不重复 read_index 且并发加载多构建。"""

    async def _run() -> None:
        storage = RustFSClient(enabled=False, local_dir=tmp_path / "storage")
        suffix_calls = 0
        head_calls = 0
        orig_suffix = storage.get_object_suffix
        orig_head = storage.head_object

        async def _spy_suffix(bucket: str, key: str, suffix_bytes: int = 4096) -> tuple[bytes, int]:
            nonlocal suffix_calls
            suffix_calls += 1
            return await orig_suffix(bucket, key, suffix_bytes)

        async def _spy_head(bucket: str, key: str) -> dict[str, Any]:
            nonlocal head_calls
            head_calls += 1
            return await orig_head(bucket, key)

        storage.get_object_suffix = _spy_suffix  # type: ignore[method-assign]
        storage.head_object = _spy_head  # type: ignore[method-assign]

        docpack_bytes = build_indexed_zip64_docpack(
            manifest={"build_uid": "b-1", "doc_sha256": "abc123"},
            dom_payload={"doc_uid": "d-1", "root_nodes": []},
            chunks_payload=[
                {
                    "chunk_uid": "c-1",
                    "chunk_index": 0,
                    "node_id": "n-1",
                    "chunk_text": "hello pr25",
                    "raw_text": "hello pr25",
                    "page_start": 1,
                },
            ],
        )
        await storage.put_object(storage.bucket_docpack, "dp/b1.zip", docpack_bytes)

        manifest, chunks = await load_chunks_from_docpack_key(
            storage,
            docpack_object_key="dp/b1.zip",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d-1",
            doc_version=1,
            build_uid="b-1",
            verify_manifest=True,
        )

        assert manifest is not None
        assert manifest["build_uid"] == "b-1"
        assert len(chunks) == 1
        assert chunks[0].chunk_text == "hello pr25"
        assert suffix_calls == 1
        assert head_calls == 0

    asyncio.run(_run())


def test_tables_concurrent_upload_and_batch_delete(tmp_path: Path) -> None:
    """验证结构化表格并发上传保持顺序且删除走 delete_objects 批量接口。"""

    async def _run() -> None:
        storage = RustFSClient(enabled=False, local_dir=tmp_path / "storage")
        nodes: list[DOMNode] = []
        for idx in range(4):
            cells: list[TableCellSpec] = [
                TableCellSpec(row=0, col=0, text="col_a", is_header=True),
                TableCellSpec(row=0, col=1, text="col_b", is_header=True),
            ]
            for r in range(1, 25):
                cells.append(TableCellSpec(row=r, col=0, text=f"t{idx}-r{r}"))
                cells.append(TableCellSpec(row=r, col=1, text=str(r)))
            grid = TableGrid(num_rows=25, num_cols=2, cells=tuple(cells), title=f"Table {idx}")
            nodes.append(
                DOMNode(
                    node_id=f"tbl-{idx}",
                    parent_id=None,
                    kind="table",
                    title=f"Table {idx}",
                    text="",
                    layer=ContentLayer.BODY,
                    page_no=1,
                    table_grid=grid,
                ),
            )
        dom = UnifiedDOM(
            doc_title="Table Doc",
            std_series_key=None,
            std_year=None,
            is_draft=False,
            root_nodes=nodes,
            source=SourceRef(
                filename="t.md",
                mime_type="text/markdown",
                sha256="a" * 64,
                size_bytes=1,
                object_key="aa/aa/" + ("a" * 64),
                raw_bytes=b"x",
            ),
            doc_format="markdown",
        )

        payloads, keys = await extract_and_upload_structured_tables(
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d1",
            build_uid="b1",
            dom=dom,
            storage=storage,
            min_rows=20,
        )
        assert len(payloads) == 4
        assert [p["table_title"] for p in payloads] == [f"Table {i}" for i in range(4)]
        assert len(keys) == 4
        for key in keys:
            assert await storage.exists(storage.bucket_parquet, key)

        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

        async with session_factory() as db:
            for p in payloads:
                db.add(
                    KbTableMeta(
                        table_uid=p["table_uid"],
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="d1",
                        doc_version=1,
                        build_uid="b1",
                        table_title=p["table_title"],
                        schema_json=p["schema_json"],
                        row_count=p["row_count"],
                        parquet_object_key=p["parquet_object_key"],
                    ),
                )
            await db.commit()

            deleted_rows = await delete_structured_tables_for_document(
                db,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="d1",
                storage=storage,
                auto_commit=True,
            )
        assert deleted_rows == 4
        for key in keys:
            assert not await storage.exists(storage.bucket_parquet, key)
        await engine.dispose()

    asyncio.run(_run())


def test_storage_batch_delete_benchmark_ratio() -> None:
    """微基准：模拟 0.5ms/RPC 下 200 键逐个 delete_object vs 单批 delete_objects 的加速比。"""

    class _LatencyS3:
        def __init__(self) -> None:
            self.rpc_count = 0

        def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
            del Bucket, Key
            self.rpc_count += 1
            time.sleep(0.0005)
            return {}

        def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
            del Bucket
            self.rpc_count += 1
            time.sleep(0.0005)
            return {"Deleted": [{"Key": item["Key"]} for item in Delete["Objects"]], "Errors": []}

    async def _run() -> None:
        keys = [f"obj-{i:04d}" for i in range(200)]

        s3_old = _LatencyS3()
        storage_old = RustFSClient(enabled=True, client=s3_old)
        t0 = time.perf_counter()
        for k in keys:
            await storage_old.delete_object("kb-docpack", k)
        old_elapsed = time.perf_counter() - t0

        s3_new = _LatencyS3()
        storage_new = RustFSClient(enabled=True, client=s3_new)
        t1 = time.perf_counter()
        deleted, failed = await storage_new.delete_objects("kb-docpack", keys)
        new_elapsed = time.perf_counter() - t1

        assert len(deleted) == 200
        assert not failed
        assert s3_old.rpc_count == 200
        assert s3_new.rpc_count == 1
        ratio = old_elapsed / max(new_elapsed, 1e-6)
        assert ratio >= 10.0

    asyncio.run(_run())


# --- Merged from test_pr25_ingest_publish_perf_qos.py ---

# ---------------------------------------------------------------------------
# Reference uncached sparse_encoder implementation (before PR25)
# ---------------------------------------------------------------------------

_REF_ASCII_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]*")
_REF_PURE_ALPHA_RE = re.compile(r"^[a-z]{2,48}$")
_REF_CJK_RE = re.compile(r"[\u4e00-\u9fff]+")


def _ref_tokenize_bilingual(text: str) -> list[str]:
    if not text:
        return []
    tokens: list[str] = []
    tokens.extend(m.group(0).lower() for m in _REF_ASCII_RE.finditer(text))
    for m in _REF_CJK_RE.finditer(text):
        run = m.group(0)
        tokens.extend(run)
        if len(run) >= 2:
            tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
    return tokens


def _ref_extract_title_pinyin(doc_title: str, heading_path: str = "") -> list[str]:
    source = f"{doc_title or ''} {heading_path or ''}".strip()
    if not source:
        return []
    terms: list[str] = []
    for match in _REF_CJK_RE.finditer(source):
        run = match.group(0)
        syllables = [re.sub(r"[^a-z]", "", item.lower()) for item in lazy_pinyin(run, style=Style.NORMAL, errors="ignore")]
        clean = [syl for syl in syllables if syl]
        if not clean:
            continue
        terms.extend(f"py:{syl}" for syl in clean)
        if len(clean) >= 2:
            for span in (2, 3, 4):
                if len(clean) < span:
                    continue
                for idx in range(len(clean) - span + 1):
                    ngram = "".join(clean[idx : idx + span])
                    if len(ngram) <= 48:
                        terms.append(f"py:{ngram}")
            joined = "".join(clean)
            if len(joined) <= 48:
                terms.append(f"py:{joined}")
            else:
                for start in range(0, len(clean), 4):
                    window = "".join(clean[start : start + 6])
                    if 2 <= len(window) <= 48:
                        terms.append(f"py:{window}")
    return terms


def _ref_token_to_sparse_id(token: str) -> int:
    return zlib.crc32(token.encode("utf-8")) & 0xFFFFFFFF


def _ref_encode_document_sparse(
    chunk_text: str,
    *,
    doc_title: str = "",
    heading_path: str = "",
    enable_title_pinyin: bool = True,
) -> dict[int, float]:
    weighted_counts: dict[str, float] = {}

    def _acc(tokens: Sequence[str], weight: float) -> None:
        for tok in tokens:
            weighted_counts[tok] = weighted_counts.get(tok, 0.0) + weight

    _acc(_ref_tokenize_bilingual(doc_title), 3.0)
    _acc(_ref_tokenize_bilingual(heading_path), 2.0)
    _acc(_ref_tokenize_bilingual(chunk_text), 1.0)
    if enable_title_pinyin:
        _acc(_ref_extract_title_pinyin(doc_title, heading_path), 2.0)
    if not weighted_counts:
        return {}
    doc_len = max(sum(weighted_counts.values()), 1.0)
    length_norm = 1.2 * (1.0 - 0.75 + 0.75 * (doc_len / 500.0))
    sparse: dict[int, float] = {}
    for token, tf in weighted_counts.items():
        score = round(((1.2 + 1.0) * tf) / (tf + length_norm), 6)
        if score <= 0.0:
            continue
        dim_id = _ref_token_to_sparse_id(token)
        prev = sparse.get(dim_id)
        if prev is None or score > prev:
            sparse[dim_id] = score
    return sparse


# ---------------------------------------------------------------------------
# Minimal fake async Redis supporting script_load / evalsha / eval / NOSCRIPT
# ---------------------------------------------------------------------------


class FakeLuaRedis:
    """支持 script_load、evalsha、eval 与 NOSCRIPT 模拟的轻量级内存异步 Redis 替身。"""

    def __init__(self, *, now_ts: float = 1_700_000_000.0) -> None:
        """初始化内存 Redis 替身。"""
        self.now_ts = float(now_ts)
        self.kv: dict[str, str] = {}
        self.kv_expire_ms: dict[str, float] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.scripts: dict[str, str] = {}
        self.calls: list[tuple[str, Any]] = []

    def advance(self, seconds: float) -> None:
        """推进模拟时钟。"""
        self.now_ts += float(seconds)

    def flush_scripts(self) -> None:
        """清空已缓存脚本以模拟 NOSCRIPT。"""
        self.scripts.clear()

    def _get_kv(self, key: str) -> str | None:
        exp = self.kv_expire_ms.get(key)
        if exp is not None and self.now_ts * 1000.0 >= exp:
            self.kv.pop(key, None)
            self.kv_expire_ms.pop(key, None)
            return None
        return self.kv.get(key)

    def _pttl(self, key: str) -> int:
        if self._get_kv(key) is None:
            return -2
        exp = self.kv_expire_ms.get(key)
        if exp is None:
            return -1
        rem = math.ceil(exp - self.now_ts * 1000.0)
        return max(0, rem)

    async def script_load(self, script: str) -> str:
        """加载脚本并返回 SHA1。"""
        self.calls.append(("script_load", len(script)))
        sha = hashlib.sha1(script.encode("utf-8"), usedforsecurity=False).hexdigest()
        self.scripts[sha] = script
        return sha

    async def evalsha(self, sha: str, numkeys: int, *keys_and_args: Any) -> Any:
        """按 SHA 执行脚本，缺失时抛出 NOSCRIPT。"""
        self.calls.append(("evalsha", sha[:8]))
        script = self.scripts.get(sha)
        if script is None:
            raise ResponseError("NOSCRIPT No matching script. Please use EVAL.")
        return self._exec_script(script, int(numkeys), keys_and_args)

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        """直接执行脚本并缓存其 SHA。"""
        self.calls.append(("eval", len(script)))
        sha = hashlib.sha1(script.encode("utf-8"), usedforsecurity=False).hexdigest()
        self.scripts[sha] = script
        return self._exec_script(script, int(numkeys), keys_and_args)

    async def time(self) -> tuple[int, int]:
        """返回当前模拟时间戳 (secs, micros)。"""
        self.calls.append(("time", None))
        secs = int(self.now_ts)
        micros = int((self.now_ts - secs) * 1_000_000)
        return (secs, micros)

    async def pttl(self, key: str) -> int:
        """返回键剩余毫秒 TTL。"""
        self.calls.append(("pttl", key))
        return self._pttl(key)

    async def get(self, key: str) -> str | None:
        """读取键值。"""
        self.calls.append(("get", key))
        return self._get_kv(key)

    def _exec_script(self, script: str, numkeys: int, keys_and_args: tuple[Any, ...]) -> Any:
        keys = [str(k) for k in keys_and_args[:numkeys]]
        argv = list(keys_and_args[numkeys:])
        now_ts = self.now_ts

        if script == LUA_POOL_WAIT:
            recovery = float(argv[0])
            ready_at = self._get_kv(keys[1])
            if ready_at is None:
                ready_at = str(now_ts + recovery)
                self.kv[keys[1]] = ready_at
            return max(0, math.ceil(float(ready_at) - now_ts))

        if script == LUA_ACQUIRE_BULK_ATOMIC:
            leases_key, ready_key, cooldown_key, window_key = keys[0], keys[1], keys[2], keys[3]
            recovery = float(argv[0])
            ttl_seconds = float(argv[1])
            lease_id = str(argv[2])
            weight = int(argv[3])
            total_capacity = int(argv[4])
            reserved_p0 = int(argv[5])
            reserved_p1 = int(argv[6])
            max_window = int(argv[7])
            day_quota = int(argv[8])
            night_quota = int(argv[9])
            day_start = int(argv[10])
            day_end = int(argv[11])
            tz_offset = int(argv[12])

            ready_at = self._get_kv(ready_key)
            if ready_at is None:
                ready_at = str(now_ts + recovery)
                self.kv[ready_key] = ready_at
            if float(ready_at) > now_ts:
                return ["DEFER", "pool_recovery", str(max(1, math.ceil(float(ready_at) - now_ts)))]

            pttl = self._pttl(cooldown_key)
            if pttl > 0:
                return ["DEFER", "pool_cooldown", str(max(1, math.ceil(pttl / 1000.0)))]

            local_secs = math.floor(now_ts) + tz_offset
            secs_in_day = local_secs % 86400
            hour = secs_in_day // 3600
            is_day = day_start <= hour < day_end
            quota = day_quota if is_day else night_quota
            if quota <= 0:
                boundary = day_end if is_day else day_start
                wait_secs = max(1, (boundary * 3600 - secs_in_day) % 86400)
                return ["DEFER", "bulk_schedule", str(min(30, wait_secs))]

            raw_win = self._get_kv(window_key)
            shared_win = min(max_window, int(float(raw_win))) if raw_win is not None else max_window
            bulk_limit = min(shared_win, quota)

            zset = self.zsets.setdefault(leases_key, {})
            for m in [k for k, sc in zset.items() if sc <= now_ts]:
                zset.pop(m, None)

            total_used = p1_used = p2_used = 0
            for m in zset:
                p, w, _ = m.split("|", 2)
                mw = int(w)
                total_used += mw
                if p == "p1_fasttrack":
                    p1_used += mw
                elif p != "p0_online":
                    p2_used += mw

            if total_used + weight > total_capacity:
                return ["CAPACITY", "0", "0"]
            non_p0_cap = max(0, total_capacity - reserved_p0)
            idle_quota = max(0, total_capacity - reserved_p0 - reserved_p1)
            effective_cap = idle_quota
            if 0 <= bulk_limit < effective_cap:
                effective_cap = bulk_limit
            if (p2_used + weight) > effective_cap or (p1_used + p2_used + weight) > non_p0_cap:
                return ["CAPACITY", "0", "0"]

            expires_at = now_ts + ttl_seconds
            member = f"p2_bulk|{weight}|{lease_id}"
            zset[member] = expires_at
            return ["OK", str(expires_at), member]

        if script == LUA_ACQUIRE_LEASE:
            leases_key, ready_key = keys[0], keys[1]
            cooldown_key = keys[2] if len(keys) > 2 else None
            recovery = float(argv[0])
            ready_at = self._get_kv(ready_key)
            if ready_at is None:
                ready_at = str(now_ts + recovery)
                self.kv[ready_key] = ready_at
            if float(ready_at) > now_ts:
                return -math.ceil(float(ready_at) - now_ts)

            ttl_seconds = float(argv[1])
            lease_id = str(argv[2])
            priority = str(argv[3])
            weight = int(argv[4])
            total_capacity = int(argv[5])
            reserved_p0 = int(argv[6])
            reserved_p1 = int(argv[7])
            bulk_limit = int(argv[8])

            zset = self.zsets.setdefault(leases_key, {})
            for m in [k for k, sc in zset.items() if sc <= now_ts]:
                zset.pop(m, None)
            total_used = p1_used = p2_used = 0
            for m in zset:
                p, w, _ = m.split("|", 2)
                mw = int(w)
                total_used += mw
                if p == "p1_fasttrack":
                    p1_used += mw
                elif p != "p0_online":
                    p2_used += mw

            if total_used + weight > total_capacity:
                return 0
            if priority == "p1_fasttrack":
                if (p1_used + p2_used + weight) > max(0, total_capacity - reserved_p0):
                    return 0
            elif priority == "p2_bulk":
                if cooldown_key and self._get_kv(cooldown_key) is not None:
                    return 0
                non_p0_cap = max(0, total_capacity - reserved_p0)
                idle_quota = max(0, total_capacity - reserved_p0 - reserved_p1)
                effective_cap = idle_quota if bulk_limit < 0 else min(idle_quota, bulk_limit)
                if (p2_used + weight) > effective_cap or (p1_used + p2_used + weight) > non_p0_cap:
                    return 0
            expires_at = now_ts + ttl_seconds
            zset[f"{priority}|{weight}|{lease_id}"] = expires_at
            return str(expires_at)

        if script == LUA_RELEASE_AND_RECORD_WINDOW:
            leases_key, window_key, cooldown_key = keys[0], keys[1], keys[2]
            member = str(argv[0])
            max_window = int(argv[1])
            inflated = str(argv[2]) == "1"
            min_window = int(argv[3])
            mult_dec = float(argv[4])
            add_inc = int(argv[5])
            zset = self.zsets.setdefault(leases_key, {})
            removed = 1 if zset.pop(member, None) is not None else 0
            cur_raw = self._get_kv(window_key)
            window = int(float(cur_raw)) if cur_raw is not None else max_window
            if self._get_kv(cooldown_key) is None:
                window = max(min_window, math.floor(window * mult_dec)) if inflated else min(max_window, window + add_inc)
                self.kv[window_key] = str(window)
            return [removed, window]

        if script == LUA_RELEASE_LEASE:
            zset = self.zsets.setdefault(keys[0], {})
            return 1 if zset.pop(str(argv[0]), None) is not None else 0

        if script == LUA_RECORD_WINDOW:
            window_key, cooldown_key = keys[0], keys[1]
            max_window = int(argv[0])
            inflated = str(argv[1]) == "1"
            min_window = int(argv[2])
            mult_dec = float(argv[3])
            add_inc = int(argv[4])
            cur_raw = self._get_kv(window_key)
            window = int(float(cur_raw)) if cur_raw is not None else max_window
            if self._get_kv(cooldown_key) is None:
                window = max(min_window, math.floor(window * mult_dec)) if inflated else min(max_window, window + add_inc)
                self.kv[window_key] = str(window)
            return window

        if script == LUA_THROTTLE:
            lock_key, cooldown_key, backoff_key, window_key = keys[0], keys[1], keys[2], keys[3]
            lock_ms = int(argv[0])
            max_cd_ms = int(argv[1])
            max_win = int(argv[2])
            min_win = int(argv[3])
            mult_dec = float(argv[4])
            if self._get_kv(lock_key) is not None:
                return 0
            self.kv[lock_key] = "1"
            self.kv_expire_ms[lock_key] = now_ts * 1000.0 + lock_ms
            cur_level = int(self._get_kv(backoff_key) or "0") + 1
            level = min(16, cur_level)
            self.kv[backoff_key] = str(level)
            cooldown = min(max_cd_ms, lock_ms * (2 ** (level - 1)))
            self.kv[cooldown_key] = "1"
            self.kv_expire_ms[cooldown_key] = now_ts * 1000.0 + cooldown
            self.kv_expire_ms[backoff_key] = now_ts * 1000.0 + max(120000, cooldown * 2)
            cur_win = int(float(self._get_kv(window_key) or str(max_win)))
            self.kv[window_key] = str(max(min_win, math.floor(cur_win * mult_dec)))
            return cooldown

        if script == LUA_RENEW_LEASE:
            zset = self.zsets.setdefault(keys[0], {})
            member = str(argv[0])
            ttl = float(argv[1])
            sc = zset.get(member)
            if sc is None or sc <= now_ts:
                return 0
            zset[member] = now_ts + ttl
            return 1

        if script == LUA_LIST_LEASES:
            zset = self.zsets.setdefault(keys[0], {})
            for m in [k for k, sc in zset.items() if sc <= now_ts]:
                zset.pop(m, None)
            return list(zset.keys())

        raise AssertionError(f"Unsupported Lua script in FakeLuaRedis: {script[:60]}")


# ---------------------------------------------------------------------------
# (a) sparse_encoder tests & micro-benchmark
# ---------------------------------------------------------------------------


def test_sparse_encoder_equivalence_and_lru_cache_benchmark(capsys: pytest.CaptureFixture[str]) -> None:
    """稀疏编码缓存版本与旧版参考实现逐项完全一致，并输出前后加速比。"""
    sparse_mod.token_to_sparse_id.cache_clear()
    sparse_mod._extract_cjk_run_pinyin_terms.cache_clear()

    samples = [
        ("主变压器绕组温升试验规程", "第3章 > 3.2 试验方法", "SF6-252kV-LW30 断路器在 110kV 变电站运行维护规范。"),
        ("国家电网特高压交流输电工程安全质量管理体系实施细则总则与附则全本", "第一章 > 总体要求与监督检查", "按照 DL/T 5161.1-2018 执行验收。"),
        ("Mixed ASCII 2026-v2.1", "", "Hello world 12345 model-X9"),
        ("", "", ""),
        ("全封闭组合电器", "设备台账 > GIS", "主变油色谱在线监测装置告警阈值"),
    ]
    for title, heading, body in samples:
        expected = _ref_encode_document_sparse(body, doc_title=title, heading_path=heading, enable_title_pinyin=True)
        actual = sparse_mod.encode_document_sparse_terms(body, doc_title=title, heading_path=heading, enable_title_pinyin=True)
        assert actual == expected

        expected_no_py = _ref_encode_document_sparse(body, doc_title=title, heading_path=heading, enable_title_pinyin=False)
        actual_no_py = sparse_mod.encode_document_sparse_terms(body, doc_title=title, heading_path=heading, enable_title_pinyin=False)
        assert actual_no_py == expected_no_py

    # Repeated chunks sharing title/heading hit both LRU caches
    t0 = time.perf_counter()
    for _ in range(200):
        _ref_encode_document_sparse(
            samples[0][2],
            doc_title=samples[0][0],
            heading_path=samples[0][1],
            enable_title_pinyin=True,
        )
    ref_doc_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(200):
        sparse_mod.encode_document_sparse_terms(
            samples[0][2],
            doc_title=samples[0][0],
            heading_path=samples[0][1],
            enable_title_pinyin=True,
        )
    opt_doc_s = time.perf_counter() - t0

    tokens = sparse_mod.tokenize_bilingual_terms(samples[0][0] + samples[0][2])
    t0 = time.perf_counter()
    for _ in range(500):
        for tok in tokens:
            _ref_token_to_sparse_id(tok)
    ref_tok_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(500):
        for tok in tokens:
            sparse_mod.token_to_sparse_id(tok)
    opt_tok_s = time.perf_counter() - t0

    assert sparse_mod.token_to_sparse_id.cache_info().hits > 0
    assert sparse_mod._extract_cjk_run_pinyin_terms.cache_info().hits > 0

    doc_ratio = ref_doc_s / max(opt_doc_s, 1e-9)
    tok_ratio = ref_tok_s / max(opt_tok_s, 1e-9)
    line1 = f"[BENCH] sparse_encode: before={ref_doc_s * 1000:.2f}ms after={opt_doc_s * 1000:.2f}ms speedup={doc_ratio:.2f}x"
    line2 = f"[BENCH] token_to_sparse_id: before={ref_tok_s * 1000:.2f}ms after={opt_tok_s * 1000:.2f}ms speedup={tok_ratio:.2f}x"
    sys.stdout.write(line1 + "\n" + line2 + "\n")
    captured = capsys.readouterr()
    assert "[BENCH] sparse_encode:" in captured.out
    sys.stdout.write(line1 + "\n" + line2 + "\n")


# ---------------------------------------------------------------------------
# (b) indexer tests: single-pass sparse encode + to_thread + batched semaphore embedding
# ---------------------------------------------------------------------------


def _make_chunk(idx: int, *, build_uid: str = "build-1", text_prefix: str = "变电运检安全规程内容") -> ChunkRecord:
    return ChunkRecord(
        chunk_uid=f"chk-{idx}",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-1",
        doc_version=1,
        build_uid=build_uid,
        chunk_index=idx,
        node_id=f"n-{idx}",
        parent_node_id=None,
        doc_title="主变压器运维规程",
        heading_path=f"第1章 > 第{idx + 1}条",
        chunk_text=f"{text_prefix}-{idx}",
        raw_text=f"{text_prefix}-{idx}",
        page_start=1,
        std_code=None,
        doc_year=None,
        tag_facets=("doc_type:安全规程",),
        prov_boxes=(),
        token_count=20,
    )


def test_indexer_resolve_chunk_dense_vectors_batch_budget_semaphore_and_order() -> None:
    """resolve_chunk_dense_vectors 按 128 条 + 字符预算分批，滑动 Semaphore(8) 并发且严格保序。"""

    async def _run() -> None:
        assert indexer_mod._EMBEDDING_BATCH_SIZE == 128
        assert indexer_mod._EMBEDDING_MAX_CONCURRENCY == 8

        # 10 batches by char budget (each chunk ~1000 chars, budget forces splitting)
        chunks = [_make_chunk(i, text_prefix="A" * 1000) for i in range(700)]
        in_flight = 0
        max_in_flight = 0
        batch_sizes: list[int] = []

        class FakeGateway:
            base_url = "http://fake-embed"

            async def embeddings(self, *, payload: dict[str, Any], priority: QoSPriority) -> dict[str, Any]:
                nonlocal in_flight, max_in_flight
                inputs: list[str] = payload["input"]
                batch_sizes.append(len(inputs))
                in_flight += 1
                max_in_flight = max(max_in_flight, in_flight)
                try:
                    # Reverse latency so later batches finish earlier -> tests input ordering
                    first_id = int(inputs[0].rsplit("-", 1)[-1])
                    await asyncio.sleep(0.015 if first_id < 300 else 0.002)
                    return {"data": [{"index": pos, "embedding": [float(int(text.rsplit("-", 1)[-1])), 1.0, 0.0, 0.0]} for pos, text in enumerate(inputs)]}
                finally:
                    in_flight -= 1

        vectors = await indexer_mod.resolve_chunk_dense_vectors(
            chunks,
            model_gateway=FakeGateway(),  # type: ignore[arg-type]
            embedding_model="bge-m3",
            priority=QoSPriority.P2_BULK,
            dimensions=4,
        )
        assert len(vectors) == len(chunks)
        assert [int(v[0]) for v in vectors] == list(range(len(chunks)))
        assert all(sz <= 128 for sz in batch_sizes)
        assert len(batch_sizes) >= 8
        assert 4 < max_in_flight <= 8

    asyncio.run(_run())


def test_indexer_computes_sparse_once_and_offloads_to_thread_for_64_plus() -> None:
    """index_and_verify_build 对每个 chunk 只计算一次稀疏向量，且 >=64 块走 asyncio.to_thread。"""

    async def _run() -> None:
        chunks = [_make_chunk(i, build_uid="b-64") for i in range(64)]

        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        class FakeVectorStore:
            def __init__(self) -> None:
                self.upserted: list[Any] = []

            async def ensure_target(self, target: Any) -> None:
                return None

            async def upsert_points(self, target: Any, points: Sequence[Any]) -> None:
                self.upserted.extend(points)

            async def verify_build(self, target: Any, **kwargs: Any) -> bool:
                return len(self.upserted) == len(kwargs["expected_chunks"])

        class FakeGateway:
            base_url = "http://fake-embed"

            async def embeddings(self, *, payload: dict[str, Any], priority: QoSPriority) -> dict[str, Any]:
                return {"data": [{"index": i, "embedding": [1.0, 0.0, 0.0, 0.0]} for i in range(len(payload["input"]))]}

        encode_calls = 0
        real_encode = indexer_mod.encode_document_sparse_terms

        def _counting_encode(*args: Any, **kwargs: Any) -> dict[int, float]:
            nonlocal encode_calls
            encode_calls += 1
            return real_encode(*args, **kwargs)

        to_thread_calls = 0
        real_to_thread = asyncio.to_thread

        async def _counting_to_thread(fn: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal to_thread_calls
            to_thread_calls += 1
            return await real_to_thread(fn, *args, **kwargs)

        try:
            with (
                patch.object(indexer_mod, "encode_document_sparse_terms", side_effect=_counting_encode),
                patch.object(indexer_mod.asyncio, "to_thread", side_effect=_counting_to_thread),
            ):
                result = await indexer_mod.index_and_verify_build(
                    FakeVectorStore(),  # type: ignore[arg-type]
                    tenant_id="t1",
                    kb_id="kb1",
                    doc_uid="doc-1",
                    doc_version=1,
                    generation=1,
                    build_uid="b-64",
                    chunks=chunks,
                    session_factory=session_factory,
                    model_gateway=FakeGateway(),  # type: ignore[arg-type]
                    embedding_model="bge-m3",
                    embedding_dim=4,
                )
            assert result.verified is True
            assert encode_calls == 64
            assert to_thread_calls == 1
        finally:
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# (c) publication/mutations + admin.py edit_canonical_tag tests
# ---------------------------------------------------------------------------


def test_evidence_insert_1000_row_batch_on_sqlite() -> None:
    """_EVIDENCE_INSERT_BATCH_SIZE=1000 在 SQLite 真实落库 1050 行切块证据。"""

    async def _run() -> None:
        assert mutations_mod._EVIDENCE_INSERT_BATCH_SIZE == 1000

        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        chunks = [_make_chunk(i, build_uid="b-1050") for i in range(1050)]
        try:
            async with session_factory() as db:
                inserted = await mutations_mod.upsert_build_chunk_evidences_in_tx(
                    db,
                    tenant_id="t1",
                    kb_id="kb1",
                    doc_uid="doc-1",
                    doc_version=1,
                    generation=1,
                    build_uid="b-1050",
                    chunks=chunks,
                )
                await db.commit()
                count = await mutations_mod.count_build_chunk_evidences(db, tenant_id="t1", kb_id="kb1", build_uid="b-1050")
            assert inserted == 1050
            assert count == 1050
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_replace_tag_facets_across_active_builds_sqlite_and_pg_branch() -> None:
    """批量标签分面替换在 SQLite 等价落库，且 PG 方言分支执行集合式 JSONB UPDATE。"""

    async def _run() -> None:
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        try:
            async with session_factory() as db:
                db.add_all(
                    [
                        KbDocBuild(
                            build_uid="b1",
                            tenant_id="t1",
                            kb_id="kb1",
                            doc_uid="d1",
                            doc_version=1,
                            generation=1,
                            run_uid="run-b1",
                            release_code="rel-1",
                            build_status="PUBLISHED",
                            raw_object_key="raw/d1",
                            manifest_json={
                                "normalized_facets": ["org_domain:变电", "org_domain:老变电", "doc_type:规程"],
                                "caller_tags": ["org_domain:变电"],
                            },
                        ),
                        KbDocBuild(
                            build_uid="b2",
                            tenant_id="t1",
                            kb_id="kb1",
                            doc_uid="d2",
                            doc_version=1,
                            generation=1,
                            run_uid="run-b2",
                            release_code="rel-1",
                            build_status="PUBLISHED",
                            raw_object_key="raw/d2",
                            manifest_json={"normalized_facets": ["doc_type:规程"]},
                        ),
                        KbActivePointer(
                            tenant_id="t1",
                            kb_id="kb1",
                            doc_uid="d1",
                            generation=1,
                            active_doc_version=1,
                            expected_doc_version=1,
                            release_code="rel-1",
                            active_build_uid="b1",
                        ),
                        KbActivePointer(
                            tenant_id="t1",
                            kb_id="kb1",
                            doc_uid="d2",
                            generation=1,
                            active_doc_version=1,
                            expected_doc_version=1,
                            release_code="rel-1",
                            active_build_uid="b2",
                        ),
                        KbChunkEvidence(
                            tenant_id="t1",
                            kb_id="kb1",
                            doc_uid="d1",
                            doc_version=1,
                            generation=1,
                            build_uid="b1",
                            point_id="p1",
                            chunk_uid="c1",
                            chunk_index=0,
                            node_id="n1",
                            doc_title="T1",
                            heading_path="H1",
                            chunk_text="body1",
                            raw_text="body1",
                            tag_facets_json=["ORG_DOMAIN:变电", "org_domain:老变电", "doc_type:规程"],
                        ),
                        KbChunkEvidence(
                            tenant_id="t1",
                            kb_id="kb1",
                            doc_uid="d2",
                            doc_version=1,
                            generation=1,
                            build_uid="b2",
                            point_id="p2",
                            chunk_uid="c2",
                            chunk_index=0,
                            node_id="n2",
                            doc_title="T2",
                            heading_path="H2",
                            chunk_text="body2",
                            raw_text="body2",
                            tag_facets_json=["doc_type:规程"],
                        ),
                    ]
                )
                await db.commit()

            async with session_factory() as db:
                events = await mutations_mod.replace_tag_facets_across_active_builds_in_tx(
                    db,
                    tenant_id="t1",
                    kb_id="kb1",
                    replacements=[
                        ("org_domain:变电", "org_domain:变电运检"),
                        ("org_domain:老变电", "org_domain:变电运检"),
                    ],
                    auto_commit=True,
                )
                assert len(events) == 1
                assert events[0].build_uid == "b1"
                assert events[0].event_type == OutboxEventType.UPDATE_TAGS.value

                ev1 = (await db.execute(select(KbChunkEvidence).where(KbChunkEvidence.point_id == "p1"))).scalar_one()
                ev2 = (await db.execute(select(KbChunkEvidence).where(KbChunkEvidence.point_id == "p2"))).scalar_one()
                b1 = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == "b1"))).scalar_one()
                assert ev1.tag_facets_json == ["org_domain:变电运检", "doc_type:规程"]
                assert ev2.tag_facets_json == ["doc_type:规程"]
                assert b1.manifest_json["normalized_facets"] == ["org_domain:变电运检", "doc_type:规程"]
                assert b1.manifest_json["caller_tags"] == ["org_domain:变电运检"]

            # Verify PostgreSQL dialect branch emits set-based JSONB UPDATE SQL
            executed_sql: list[str] = []
            fake_pg_db = MagicMock(spec=AsyncSession)
            fake_bind = MagicMock()
            fake_bind.dialect.name = "postgresql"
            fake_pg_db.get_bind.return_value = fake_bind

            ptr_mock = MagicMock()
            ptr_mock.active_build_uid = "b1"
            build_mock = MagicMock()
            build_mock.build_uid = "b1"
            build_mock.doc_uid = "d1"
            build_mock.doc_version = 1
            build_mock.generation = 1
            build_mock.manifest_json = {"normalized_facets": ["org_domain:变电"]}

            call_idx = 0

            async def _fake_execute(stmt: Any, params: Any = None) -> Any:
                nonlocal call_idx
                call_idx += 1
                sql_text = str(stmt)
                executed_sql.append(sql_text)
                res = MagicMock()
                if call_idx == 1:
                    res.scalars.return_value.all.return_value = [ptr_mock]
                elif call_idx == 2:
                    # Set-based PG JSONB UPDATE RETURNING build_uid
                    res.scalars.return_value.all.return_value = ["b1"]
                elif call_idx == 3:
                    # Fetch KbDocBuild rows
                    res.scalars.return_value.all.return_value = [build_mock]
                elif call_idx == 4:
                    # Fetch distinct merged facets for affected builds
                    res.all.return_value = [("b1", "org_domain:变电运检")]
                else:
                    res.scalars.return_value.all.return_value = []
                return res

            fake_pg_db.execute = AsyncMock(side_effect=_fake_execute)
            fake_pg_db.flush = AsyncMock()
            fake_pg_db.commit = AsyncMock()

            with patch.object(
                mutations_mod,
                "enqueue_outbox_event_in_tx",
                new=AsyncMock(return_value=(MagicMock(spec=KbOutboxEvent, id=1, build_uid="b1"), True)),
            ):
                pg_events = await mutations_mod.replace_tag_facets_across_active_builds_in_tx(
                    fake_pg_db,
                    tenant_id="t1",
                    kb_id="kb1",
                    replacements=[("org_domain:变电", "org_domain:变电运检")],
                )

            assert len(pg_events) == 1
            assert any("UPDATE kb_chunk_evidences" in s and "jsonb_array_elements_text" in s for s in executed_sql)
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_admin_edit_canonical_tag_batches_and_uses_async_outbox() -> None:
    """admin.py edit_canonical_tag 仅执行一次批量标签替换并通过 BackgroundTasks 异步投递 Outbox。"""

    async def _run() -> None:
        from app.api.v1.routes import admin as admin_mod
        from app.schemas.pipeline import CanonicalTagUpdateIn

        req = MagicMock()
        req.state.trace_id = "trace-1"
        req.app.state.settings = MagicMock(QDRANT_ENABLED=True, QDRANT_URL="http://qdrant")
        req.app.state.vector_store = MagicMock()

        scope = MagicMock(tenant_id="t1", kb_id="kb1", principal_id="admin-1")
        bg = BackgroundTasks()
        fake_db = MagicMock(spec=AsyncSession)
        fake_event = MagicMock(id=42)

        with (
            patch.object(admin_mod, "ensure_kb_authorized", new=AsyncMock()),
            patch.object(
                admin_mod,
                "update_canonical_tag_row",
                new=AsyncMock(
                    return_value={
                        "id": 7,
                        "dimension": "org_domain",
                        "canonical_name": "变电运检",
                        "old_facet": "org_domain:变电",
                        "new_facet": "org_domain:变电运检",
                    }
                ),
            ),
            patch.object(
                admin_mod,
                "replace_tag_facets_across_active_builds_in_tx",
                new=AsyncMock(return_value=[fake_event]),
            ) as mock_batch_replace,
        ):
            resp = await admin_mod.edit_canonical_tag(
                request=req,
                background_tasks=bg,
                tag_id=7,
                payload=CanonicalTagUpdateIn(
                    canonical_name="变电运检",
                    dimension="org_domain",
                    aliases=["变电", "老变电"],
                ),
                scope=scope,
                db=fake_db,
            )

        assert resp.status_code == 200
        assert mock_batch_replace.await_count == 1
        replacements = mock_batch_replace.await_args.kwargs["replacements"]
        assert ("org_domain:变电", "org_domain:变电运检") in replacements
        assert ("org_domain:老变电", "org_domain:变电运检") in replacements
        assert len(bg.tasks) == 1

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# (d) QoSGovernor atomic Lua, EVALSHA + NOSCRIPT, in-memory parity, 5s policy cache
# ---------------------------------------------------------------------------


def _build_pair_governors(now_ts: float) -> tuple[QoSGovernor, QoSGovernor, FakeLuaRedis, list[float]]:
    clock_box = [now_ts]
    fake_redis = FakeLuaRedis(now_ts=now_ts)

    def _clock() -> float:
        return clock_box[0]

    sem_mem = WeightedLeaseSemaphore(total_capacity=12, reserved_p0=4, reserved_p1=4, lease_ttl_seconds=30.0, clock=_clock)
    aimd_mem = WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4, clock=_clock)
    cb_mem = CompartmentCircuitBreaker(failure_threshold=3, recovery_timeout_seconds=10.0, clock=_clock)
    gov_mem = QoSGovernor(sem_mem, aimd_mem, cb_mem, redis_client=None)
    gov_mem._wall_clock = _clock
    gov_mem._short_wait_seconds = 0.0

    sem_redis = WeightedLeaseSemaphore(
        total_capacity=12,
        reserved_p0=4,
        reserved_p1=4,
        lease_ttl_seconds=30.0,
        redis_client=fake_redis,
        redis_key="test:qos:leases",
        clock=_clock,
        recovery_seconds=0.0,
    )
    aimd_redis = WindowedMinRttAimd(
        initial_window=4,
        min_window=1,
        max_window=4,
        clock=_clock,
        redis_client=fake_redis,
        redis_prefix="test:qos",
    )
    cb_redis = CompartmentCircuitBreaker(failure_threshold=3, recovery_timeout_seconds=10.0, clock=_clock)
    gov_redis = QoSGovernor(sem_redis, aimd_redis, cb_redis, redis_client=fake_redis, redis_prefix="test:qos")
    gov_redis._wall_clock = _clock
    gov_redis._short_wait_seconds = 0.0
    return gov_mem, gov_redis, fake_redis, clock_box


def test_qos_bulk_atomic_lua_evalsha_noscript_and_round_trip_benchmark(capsys: pytest.CaptureFixture[str]) -> None:
    """P2_BULK 获取 = 1 次 EVALSHA，释放+窗口记录 = 1 次 EVALSHA，NOSCRIPT 自动回退 EVAL 并重缓存。"""

    async def _run() -> None:
        # Daytime in Asia/Shanghai (10:00 UTC+8 = 02:00 UTC)
        day_ts = datetime(2026, 6, 1, 2, 0, 0, tzinfo=UTC).timestamp()
        gov_mem, gov_redis, fake_redis, clock_box = _build_pair_governors(day_ts)

        # 1st acquire: script_load + evalsha (warms cache)
        tok1 = await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 2)
        assert tok1 is not None

        # 2nd acquire: strictly ONE evalsha round trip!
        fake_redis.calls.clear()
        tok2 = await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 2)
        assert tok2 is not None
        acquire_rts = len(fake_redis.calls)
        assert acquire_rts == 1
        assert fake_redis.calls[0][0] == "evalsha"

        # Capacity exhausted -> identical rejection in both memory and Redis
        t_mem1 = await gov_mem.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 2)
        t_mem2 = await gov_mem.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 2)
        with pytest.raises(QoSDeferred, match="pool_capacity"):
            await gov_mem.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)
        with pytest.raises(QoSDeferred, match="pool_capacity"):
            await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)

        # Release + record-window: 1st call warms script, 2nd call is strictly ONE evalsha!
        assert await gov_redis.release_and_record_success(tok1, CircuitCompartment.EMBEDDING, 0.1) is True
        fake_redis.calls.clear()
        assert await gov_redis.release_and_record_success(tok2, CircuitCompartment.EMBEDDING, 0.1) is True
        release_record_rts = len(fake_redis.calls)
        assert release_record_rts == 1
        assert fake_redis.calls[0][0] == "evalsha"

        await gov_mem.release_and_record_success(t_mem1, CircuitCompartment.EMBEDDING, 0.1)
        await gov_mem.release_and_record_success(t_mem2, CircuitCompartment.EMBEDDING, 0.1)

        # active_request + record_success_async also coalesces into ONE evalsha on exit
        tok3 = await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)
        fake_redis.calls.clear()
        async with gov_redis.active_request(tok3):
            await gov_redis.record_success_async(CircuitCompartment.EMBEDDING, 0.1)
        assert len(fake_redis.calls) == 1
        assert fake_redis.calls[0][0] == "evalsha"

        # NOSCRIPT fallback: flush Redis script cache -> evalsha fails -> falls back to eval -> re-caches -> next call uses evalsha
        fake_redis.flush_scripts()
        fake_redis.calls.clear()
        tok4 = await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)
        assert tok4 is not None
        call_ops = [op for op, _ in fake_redis.calls]
        assert call_ops[:2] == ["evalsha", "eval"]

        fake_redis.calls.clear()
        tok5 = await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)
        assert tok5 is not None
        assert [op for op, _ in fake_redis.calls] == ["evalsha"]

        await gov_redis.release(tok4)
        await gov_redis.release(tok5)

        # Parity check: cooldown, day/night schedule, recovery, pause_bulk
        await gov_mem.record_failure_async(CircuitCompartment.EMBEDDING, status_code=429)
        await gov_redis.record_failure_async(CircuitCompartment.EMBEDDING, status_code=429)
        with pytest.raises(QoSDeferred, match="pool_cooldown"):
            await gov_mem.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)
        with pytest.raises(QoSDeferred, match="pool_cooldown"):
            await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)

        # Advance past cooldown
        clock_box[0] += 5.0
        fake_redis.advance(5.0)

        # Day quota = 0 -> bulk_schedule
        gov_mem.update_runtime_policy(day_bulk_quota=0, night_bulk_quota=4)
        gov_redis.update_runtime_policy(day_bulk_quota=0, night_bulk_quota=4)
        with pytest.raises(QoSDeferred, match="bulk_schedule"):
            await gov_mem.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)
        with pytest.raises(QoSDeferred, match="bulk_schedule"):
            await gov_redis.acquire_for_request(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, 1)

        # Bench printout: before=9 acquire + 2 release/record = 11 RTs, after=1 + 1 = 2 RTs
        before_total = 11
        after_total = acquire_rts + release_record_rts
        qos_line = f"[BENCH] qos_p2_bulk_round_trips: before={before_total} after={after_total} reduction={before_total / after_total:.2f}x"
        sys.stdout.write(qos_line + "\n")
        captured = capsys.readouterr()
        assert "[BENCH] qos_p2_bulk_round_trips:" in captured.out
        sys.stdout.write(qos_line + "\n")

    asyncio.run(_run())


def test_qos_governor_tenant_policy_5s_ttl_cache() -> None:
    """QoSGovernor 租户策略读缓存遵循 5 秒 TTL，变更时失效。"""

    async def _run() -> None:
        day_ts = datetime(2026, 6, 1, 2, 0, 0, tzinfo=UTC).timestamp()
        gov_mem, _, _, clock_box = _build_pair_governors(day_ts)

        load_calls = 0

        async def _loader() -> dict[str, Any]:
            nonlocal load_calls
            load_calls += 1
            return {"day_bulk_quota": 3, "night_bulk_quota": 4, "pause_bulk": False}

        p1 = await gov_mem.get_or_load_tenant_policy("tenant-1", _loader)
        assert p1 is not None
        assert p1["day_bulk_quota"] == 3
        assert load_calls == 1
        assert gov_mem.runtime_policy_snapshot()["day_bulk_quota"] == 3

        # Within 5s TTL -> cache hit, loader not called again
        clock_box[0] += 4.5
        p2 = await gov_mem.get_or_load_tenant_policy("tenant-1", _loader)
        assert p2 == p1
        assert load_calls == 1

        # Past 5s TTL -> cache miss, loader called again
        clock_box[0] += 1.0
        p3 = await gov_mem.get_or_load_tenant_policy("tenant-1", _loader)
        assert p3 == p1
        assert load_calls == 2

        # update_runtime_policy invalidates cache
        gov_mem.update_runtime_policy(day_bulk_quota=2)
        assert gov_mem.get_cached_tenant_policy("tenant-1") is None

    asyncio.run(_run())


def test_enqueue_dispatch_ingest_emits_pg_notify_on_pg_only() -> None:
    """enqueue_outbox_event_in_tx 仅在 PG 方言插入 DISPATCH_INGEST 时触发 pg_notify。"""

    async def _run() -> None:
        executed_sql: list[str] = []
        fake_pg_db = MagicMock(spec=AsyncSession)
        fake_bind = MagicMock()
        fake_bind.dialect.name = "postgresql"
        fake_pg_db.get_bind.return_value = fake_bind
        fake_pg_db.add = MagicMock()
        fake_pg_db.flush = AsyncMock()
        fake_pg_db.commit = AsyncMock()

        class _Nested:
            async def __aenter__(self) -> None:
                return None

            async def __aexit__(self, *args: Any) -> None:
                return None

        fake_pg_db.begin_nested = MagicMock(return_value=_Nested())

        async def _fake_exec(stmt: Any, params: Any = None) -> Any:
            executed_sql.append(str(stmt))
            res = MagicMock()
            res.scalar_one_or_none.return_value = None
            return res

        fake_pg_db.execute = AsyncMock(side_effect=_fake_exec)

        _, created = await mutations_mod.enqueue_outbox_event_in_tx(
            fake_pg_db,
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d1",
            doc_version=1,
            event_type=OutboxEventType.DISPATCH_INGEST,
            dedup_key="dedup-pg-notify-1",
            payload_json={"run_uid": "run-123"},
        )
        assert created is True
        assert any("pg_notify('loom_ingest_outbox'" in s for s in executed_sql)

    asyncio.run(_run())


def test_ack_outbox_target_single_statement_cas() -> None:
    """ack_outbox_target 走单条 UPDATE CAS 推进至 DELIVERED。"""

    async def _run() -> None:
        from app.core.enums import OutboxTargetStatus
        from app.services.publication import delivery as delivery_mod

        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        try:
            async with session_factory() as db:
                ev, _ = await mutations_mod.enqueue_outbox_event_in_tx(
                    db,
                    tenant_id="t1",
                    kb_id="kb1",
                    doc_uid="d1",
                    doc_version=1,
                    event_type=OutboxEventType.UPDATE_TAGS,
                    dedup_key="dedup-ack-cas-1",
                    payload_json={"status": "RETRYING", "retryable_chunk_ids": ["c1"]},
                    auto_commit=True,
                )
                ev_id = int(ev.id)

            async with session_factory() as db:
                mask = await delivery_mod.ack_outbox_target(db, event_id=ev_id, completed_bit=1)
                assert mask == 1
                reloaded = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == ev_id))).scalar_one()
                assert reloaded.target_status == OutboxTargetStatus.DELIVERED.value
                assert reloaded.done_mask == 1
                assert "retryable_chunk_ids" not in (reloaded.payload_json or {})
                assert (reloaded.payload_json or {}).get("status") == "COMPLETED"
        finally:
            await engine.dispose()

    asyncio.run(_run())


# --- Merged from test_pr25_ingest_publish_perf_dispatch.py ---


async def _create_sqlite_session_factory(tmp_path: Path) -> tuple[Any, async_sessionmaker[AsyncSession]]:
    db_path = tmp_path / "pr25_dispatch.sqlite3"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    return engine, factory


async def _seed_run_and_outbox(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    count: int = 1,
    tenant_id: str = "tenant-pr25",
    kb_id: str = "kb-pr25",
    priority: QoSPriority = QoSPriority.P1_FASTTRACK,
    now: Any = None,
) -> list[tuple[str, str]]:
    """Seed KbDocument + KbIngestRun(QUEUED) + KbOutboxEvent(DISPATCH_INGEST, PENDING)."""
    ts = normalize_clock_time(now or shanghai_now(naive=True))
    now_epoch = int(ts.timestamp())
    seeded: list[tuple[str, str]] = []
    async with session_factory() as db, db.begin():
        for idx in range(count):
            doc_uid = f"doc-{uuid4().hex[:12]}-{idx}"
            run_uid = f"run-{uuid4().hex[:12]}-{idx}"
            doc = KbDocument(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                title=f"doc-{idx}.md",
                mime_type="text/markdown",
                raw_object_key=f"raw/{doc_uid}",
                doc_sha256="a" * 64,
                lifecycle_status=DocumentLifecycleStatus.DRAFT.value,
                ingest_status=DocumentIngestStatus.QUEUED.value,
                active_version=0,
                latest_version=1,
                create_time=ts,
                update_time=ts,
                create_timestamp=now_epoch,
                update_timestamp=now_epoch,
            )
            run = KbIngestRun(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                generation=1,
                release_code="rel-pr25",
                run_uid=run_uid,
                run_status=IngestRunStatus.QUEUED.value,
                priority=priority.value,
                run_epoch=0,
                current_stage="queued",
                checkpoint_json={"existing_key": "keep_me"},
                create_time=ts,
                update_time=ts,
                create_timestamp=now_epoch,
                update_timestamp=now_epoch,
            )
            db.add(doc)
            db.add(run)
            await db.flush()
            await enqueue_outbox_event_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                event_type=OutboxEventType.DISPATCH_INGEST,
                dedup_key=f"dispatch:{run_uid}",
                payload_json={"run_uid": run_uid, "generation": 1, "priority": priority.value},
                clock=lambda: ts,
            )
            seeded.append((doc_uid, run_uid))
    return seeded


class _FakeRedisPubSub:
    def __init__(self, *, fail_publish: bool = False) -> None:
        self.published: list[tuple[str, str]] = []
        self.fail_publish = fail_publish

    async def publish(self, channel: str, message: str) -> int:
        if self.fail_publish:
            raise ConnectionError("redis down")
        self.published.append((channel, message))
        return 1


class _MemoryCheckpointStorage:
    """In-memory storage fake supporting delete_objects and call counting."""

    def __init__(self) -> None:
        self.bucket_docpack = "docpack"
        self.bucket_parquet = "parquet"
        self.objects: dict[tuple[str, str], bytes] = {}
        self.get_calls: list[str] = []
        self.delete_object_calls: list[str] = []
        self.delete_objects_calls: list[list[str]] = []

    async def put_object(self, bucket: str, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        del content_type
        self.objects[(bucket, key)] = bytes(data)

    async def get_object(self, bucket: str, key: str) -> bytes:
        self.get_calls.append(key)
        return self.objects[(bucket, key)]

    async def list_objects(self, bucket: str, prefix: str = "") -> list[dict[str, Any]]:
        return [{"key": k} for (b, k) in sorted(self.objects.keys()) if b == bucket and k.startswith(prefix)]

    async def exists(self, bucket: str, key: str) -> bool:
        return (bucket, key) in self.objects

    async def delete_object(self, bucket: str, key: str) -> None:
        self.delete_object_calls.append(key)
        self.objects.pop((bucket, key), None)

    async def delete_objects(self, bucket: str, keys: list[str]) -> tuple[list[str], list[tuple[str, str]]]:
        key_list = list(keys)
        self.delete_objects_calls.append(key_list)
        deleted: list[str] = []
        for k in key_list:
            self.objects.pop((bucket, k), None)
            deleted.append(k)
        return deleted, []


def test_fencing_stale_holder_cannot_renew_and_single_statement_no_post_select(tmp_path: Path) -> None:
    """Stale owner/epoch/expired lease cannot renew; valid renew executes single UPDATE with no post-commit SELECT *."""
    asyncio.run(_test_fencing_stale_holder_cannot_renew_and_single_statement_no_post_select(tmp_path))


async def _test_fencing_stale_holder_cannot_renew_and_single_statement_no_post_select(tmp_path: Path) -> None:
    engine, session_factory = await _create_sqlite_session_factory(tmp_path)
    t0 = normalize_clock_time(shanghai_now(naive=True))
    try:
        seeded = await _seed_run_and_outbox(session_factory, count=1, now=t0)
        doc_uid, run_uid = seeded[0]

        async with session_factory() as db:
            claim_res = await transitions_mod.claim_run(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                worker_owner="worker-1",
                expected_doc_uid=doc_uid,
                lease_ttl_seconds=60,
                clock=lambda: t0,
            )
            assert claim_res.applied is True
            assert claim_res.data is not None
            assert claim_res.data.run_epoch == 1

        # Negative: wrong owner
        async with session_factory() as db:
            res_owner = await transitions_mod.renew_lease_and_progress(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                worker_owner="worker-stale",
                expected_epoch=1,
                progress_pct=40,
                clock=lambda: t0 + timedelta(seconds=10),
            )
            assert res_owner.applied is False
            assert res_owner.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

        # Negative: stale epoch
        async with session_factory() as db:
            res_epoch = await transitions_mod.renew_lease_and_progress(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                worker_owner="worker-1",
                expected_epoch=0,
                progress_pct=40,
                clock=lambda: t0 + timedelta(seconds=10),
            )
            assert res_epoch.applied is False
            assert res_epoch.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

        # Positive: count SQL statements executed for renew_lease_and_progress with progress_pct only
        executed_sql: list[str] = []

        def _capture_sql(_conn: Any, _cursor: Any, statement: str, _params: Any, _ctx: Any, _many: bool) -> None:
            executed_sql.append(statement.strip().upper())

        event.listen(engine.sync_engine, "before_cursor_execute", _capture_sql)
        try:
            async with session_factory() as db:
                res_ok = await transitions_mod.renew_lease_and_progress(
                    db,
                    tenant_id="tenant-pr25",
                    kb_id="kb-pr25",
                    run_uid=run_uid,
                    worker_owner="worker-1",
                    expected_epoch=1,
                    current_stage="parsing",
                    progress_pct=55,
                    clock=lambda: t0 + timedelta(seconds=10),
                )
                assert res_ok.applied is True
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", _capture_sql)

        select_stmts = [s for s in executed_sql if s.startswith("SELECT")]
        update_stmts = [s for s in executed_sql if s.startswith("UPDATE")]
        assert len(update_stmts) == 1, f"Expected 1 UPDATE, got {executed_sql}"
        assert len(select_stmts) == 0, f"Expected 0 SELECT statements (no pre-read or post-commit SELECT *), got {executed_sql}"

        # Verify existing checkpoint_json key was preserved and progress_pct was merged
        async with session_factory() as db:
            run_row = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
            assert run_row.current_stage == "parsing"
            assert run_row.checkpoint_json.get("progress_pct") == 55
            assert run_row.checkpoint_json.get("existing_key") == "keep_me"

        # Negative: expired lease
        async with session_factory() as db:
            res_exp = await transitions_mod.renew_lease_and_progress(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                worker_owner="worker-1",
                expected_epoch=1,
                progress_pct=90,
                clock=lambda: t0 + timedelta(seconds=120),
            )
            assert res_exp.applied is False
            assert res_exp.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED
    finally:
        await engine.dispose()


def test_batched_dispatch_equivalence_stale_token_and_replay_idempotency(tmp_path: Path) -> None:
    """Concurrent broker publish + single-tx batched token-fenced settle; stale token cannot overwrite; replay is idempotent."""
    asyncio.run(_test_batched_dispatch_equivalence_stale_token_and_replay_idempotency(tmp_path))


async def _test_batched_dispatch_equivalence_stale_token_and_replay_idempotency(tmp_path: Path) -> None:
    engine, session_factory = await _create_sqlite_session_factory(tmp_path)
    t0 = normalize_clock_time(shanghai_now(naive=True))
    try:
        seeded = await _seed_run_and_outbox(session_factory, count=6, now=t0)
        fail_run_uid = seeded[2][1]
        stale_run_uid = seeded[4][1]

        in_flight_now = 0
        max_concurrent = 0

        async def _dispatch_fn(msg: dispatcher_mod.IngestDispatchMessage) -> str:
            nonlocal in_flight_now, max_concurrent
            in_flight_now += 1
            max_concurrent = max(max_concurrent, in_flight_now)
            await asyncio.sleep(0.03)
            # Simulate a stale holder taking over stale_run_uid's dispatch_token mid-flight
            if msg.run_uid == stale_run_uid:
                async with session_factory() as thief_db, thief_db.begin():
                    ev = (await thief_db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dispatch_run_uid == stale_run_uid))).scalar_one()
                    ev.dispatch_token = "stolen-new-token"
            in_flight_now -= 1
            if msg.run_uid == fail_run_uid:
                raise ConnectionError("broker transient failure")
            return f"task-{msg.run_uid}"

        summary = await dispatcher_mod.dispatch_pending_ingest_outbox(
            session_factory,
            dispatch_fn=_dispatch_fn,
            batch_size=20,
            total_slots=20,
            reserved_p1_slots=1,
            lease_seconds=30,
            max_retries=5,
            clock=lambda: t0,
        )

        assert max_concurrent >= 2, f"Expected concurrent broker publish, got max_concurrent={max_concurrent}"
        assert summary["claimed"] == 6
        assert summary["dispatched"] == 4
        assert summary["failed"] == 1
        assert summary["stale_receipts"] == 1

        # Verify DB states
        async with session_factory() as db:
            rows = list((await db.execute(select(KbOutboxEvent))).scalars().all())
            by_run = {str(r.dispatch_run_uid): r for r in rows}
            assert by_run[fail_run_uid].target_status == OutboxTargetStatus.RETRY_WAIT.value
            assert by_run[fail_run_uid].retry_count == 1
            # Stale receipt must NOT have overwritten the stolen token row
            assert by_run[stale_run_uid].target_status == OutboxTargetStatus.IN_FLIGHT.value
            assert by_run[stale_run_uid].dispatch_token == "stolen-new-token"
            for _, run_uid in seeded:
                if run_uid not in {fail_run_uid, stale_run_uid}:
                    assert by_run[run_uid].target_status == OutboxTargetStatus.DELIVERED.value
                    assert by_run[run_uid].done_mask == by_run[run_uid].target_mask

        # Replayed dispatch immediately after: DELIVERED rows must not be re-claimed or overwritten
        replay_calls: list[str] = []

        async def _replay_fn(msg: dispatcher_mod.IngestDispatchMessage) -> str:
            replay_calls.append(msg.run_uid)
            return f"replay-{msg.run_uid}"

        replay_summary = await dispatcher_mod.dispatch_pending_ingest_outbox(
            session_factory,
            dispatch_fn=_replay_fn,
            batch_size=20,
            lease_seconds=30,
            clock=lambda: t0 + timedelta(seconds=1),
        )
        assert replay_summary["claimed"] == 0
        assert replay_calls == []
    finally:
        await engine.dispose()


def test_cancel_cache_ttl_behaviour(tmp_path: Path) -> None:
    """1.5s cached cancel check avoids redundant DB queries within TTL and detects cancel after TTL expires."""
    asyncio.run(_test_cancel_cache_ttl_behaviour(tmp_path))


async def _test_cancel_cache_ttl_behaviour(tmp_path: Path) -> None:
    engine, session_factory = await _create_sqlite_session_factory(tmp_path)
    t0 = normalize_clock_time(shanghai_now(naive=True))
    try:
        seeded = await _seed_run_and_outbox(session_factory, count=1, now=t0)
        doc_uid, run_uid = seeded[0]
        async with session_factory() as db:
            claim_res = await transitions_mod.claim_run(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                worker_owner="worker-c",
                expected_doc_uid=doc_uid,
                clock=lambda: t0,
            )
            assert claim_res.applied
            assert claim_res.data is not None

        fake_now = [100.0]
        fenced_event = asyncio.Event()
        db_queries = [0]

        def _count_queries(_conn: Any, _cursor: Any, statement: str, _params: Any, _ctx: Any, _many: bool) -> None:
            if statement.strip().upper().startswith("SELECT"):
                db_queries[0] += 1

        event.listen(engine.sync_engine, "before_cursor_execute", _count_queries)
        try:
            checker = worker_runner_mod._CachedCancelChecker(
                session_factory=session_factory,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                expected_epoch=1,
                worker_owner="worker-c",
                fenced_event=fenced_event,
                ttl_seconds=1.5,
                monotonic_fn=lambda: fake_now[0],
            )
            assert await checker.is_cancelled_or_fenced() is False
            assert db_queries[0] == 1

            # 10 more calls within 1.5s TTL -> 0 additional DB queries
            for step in range(10):
                fake_now[0] = 100.0 + step * 0.1
                assert await checker.is_cancelled_or_fenced() is False
            assert db_queries[0] == 1

            # Cancel the run in DB; still cached until TTL expires
            async with session_factory() as db:
                await transitions_mod.cancel_or_supersede_run(
                    db,
                    tenant_id="tenant-pr25",
                    kb_id="kb-pr25",
                    run_uid=run_uid,
                    clock=lambda: t0 + timedelta(seconds=1),
                )
            queries_before_expiry = db_queries[0]
            fake_now[0] = 101.4
            assert await checker.is_cancelled_or_fenced() is False
            assert db_queries[0] == queries_before_expiry

            # After TTL (1.5s) expires, DB is re-queried and CANCELLED is observed
            fake_now[0] = 101.6
            assert await checker.is_cancelled_or_fenced() is True
            assert db_queries[0] == queries_before_expiry + 1

            # Once fenced_event is set, immediately returns True with 0 DB queries
            fenced_event2 = asyncio.Event()
            checker2 = worker_runner_mod._CachedCancelChecker(
                session_factory=session_factory,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                expected_epoch=1,
                worker_owner="worker-c",
                fenced_event=fenced_event2,
                ttl_seconds=1.5,
                monotonic_fn=lambda: fake_now[0],
            )
            fenced_event2.set()
            q_before = db_queries[0]
            assert await checker2.is_cancelled_or_fenced() is True
            assert db_queries[0] == q_before
        finally:
            event.remove(engine.sync_engine, "before_cursor_execute", _count_queries)
    finally:
        await engine.dispose()


def test_ingest_done_redis_publish_on_terminal_transitions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Terminal transitions (FAILED, CANCELLED, POISONED) publish to ingest:done:{run_uid} after commit; Redis errors are best-effort."""
    asyncio.run(_test_ingest_done_redis_publish_on_terminal_transitions(tmp_path, monkeypatch))


async def _test_ingest_done_redis_publish_on_terminal_transitions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    engine, session_factory = await _create_sqlite_session_factory(tmp_path)
    t0 = normalize_clock_time(shanghai_now(naive=True))
    fake_redis = _FakeRedisPubSub()
    cfg = BaseConfig(ENV_NAME="test", REDIS_ENABLED=True)
    monkeypatch.setattr(transitions_mod, "get_config", lambda: cfg)
    monkeypatch.setattr(transitions_mod.db_redis, "redis_pool", fake_redis)
    try:
        seeded = await _seed_run_and_outbox(session_factory, count=3, now=t0)

        # 1. fail_run_permanently -> FAILED publishes ingest:done:{run_uid}
        doc0, run0 = seeded[0]
        async with session_factory() as db:
            c0 = await transitions_mod.claim_run(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run0,
                worker_owner="w0",
                expected_doc_uid=doc0,
                clock=lambda: t0,
            )
            assert c0.applied
            assert c0.data is not None
            assert c0.data.build_uid
            f0 = await transitions_mod.fail_run_permanently(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run0,
                worker_owner="w0",
                expected_epoch=1,
                expected_build_uid=c0.data.build_uid,
                stage="parsing",
                error_code="BAD_DOC",
                error_detail="corrupt",
                clock=lambda: t0 + timedelta(seconds=5),
            )
            assert f0.applied is True
        assert (f"ingest:done:{run0}", IngestRunStatus.FAILED.value) in fake_redis.published

        # 2. cancel_or_supersede_run -> CANCELLED publishes ingest:done:{run_uid}
        _, run1 = seeded[1]
        async with session_factory() as db:
            c1 = await transitions_mod.cancel_or_supersede_run(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run1,
                clock=lambda: t0 + timedelta(seconds=6),
            )
            assert c1.applied is True
        assert (f"ingest:done:{run1}", IngestRunStatus.CANCELLED.value) in fake_redis.published

        # 3. Best-effort when Redis publish raises
        failing_redis = _FakeRedisPubSub(fail_publish=True)
        monkeypatch.setattr(transitions_mod.db_redis, "redis_pool", failing_redis)
        _, run2 = seeded[2]
        async with session_factory() as db:
            c2 = await transitions_mod.cancel_or_supersede_run(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run2,
                clock=lambda: t0 + timedelta(seconds=7),
            )
            assert c2.applied is True
    finally:
        await engine.dispose()


def test_checkpoint_single_pass_newest_first_recovery_and_batch_delete() -> None:
    """Checkpoint save uses single-pass serialization; recovery scans newest-first; cleanup/prune use delete_objects."""
    asyncio.run(_test_checkpoint_single_pass_newest_first_recovery_and_batch_delete())


async def _test_checkpoint_single_pass_newest_first_recovery_and_batch_delete() -> None:
    storage = _MemoryCheckpointStorage()
    binding = worker_runner_mod.CheckpointBinding(
        raw_sha256="b" * 64,
        release_code="rel-1",
        generation=1,
        schema_version="v1",
        build_uid="build-cp-1",
    )
    store = worker_runner_mod.BuildCheckpointStore(
        storage=storage,  # type: ignore[arg-type]
        binding=binding,
        is_fenced=lambda: False,
        max_retained_snapshots=6,
    )

    for idx in range(5):
        await store.save_window_checkpoint(idx, {"window": idx, "chunks": [f"c-{idx}-{j}" for j in range(20)]})

    # Newest-first recovery: should read ONLY window 4 (1 GET instead of 5!)
    storage.get_calls.clear()
    latest = await store.load_latest_valid_checkpoint()
    assert latest is not None
    assert latest["window"] == 4
    assert len(storage.get_calls) == 1
    assert store.reused_window_indices == [0, 1, 2, 3, 4]
    assert store.corrupted_window_indices == []
    assert store.recomputed_from_window is None

    # Corrupt window 4 -> falls back to window 3 (2 GETs total)
    key4 = worker_runner_mod.build_isolated_checkpoint_key(binding.build_uid, 4)
    storage.objects[(storage.bucket_docpack, key4)] = b"{corrupt-json"
    storage.get_calls.clear()
    recovered = await store.load_latest_valid_checkpoint()
    assert recovered is not None
    assert recovered["window"] == 3
    assert len(storage.get_calls) == 2
    assert store.reused_window_indices == [0, 1, 2, 3]
    assert store.corrupted_window_indices == [4]
    assert store.recomputed_from_window == 4

    # Cleanup uses delete_objects (batch), NOT per-key delete_object
    await store.cleanup_all()
    assert len(storage.delete_object_calls) == 0
    assert len(storage.delete_objects_calls) >= 1
    assert len(storage.objects) == 0


def test_pg_dispatcher_listen_notify_wakeup_and_decoupled_slow_webhook() -> None:
    """LISTEN/NOTIFY wakes ingest_dispatch_loop immediately; slow outbox_delivery_loop never blocks ingest dispatch."""
    asyncio.run(_test_pg_dispatcher_listen_notify_wakeup_and_decoupled_slow_webhook())


async def _test_pg_dispatcher_listen_notify_wakeup_and_decoupled_slow_webhook() -> None:
    stop_event = asyncio.Event()
    wakeup_event = asyncio.Event()
    ingest_timestamps: list[float] = []
    webhook_started = asyncio.Event()

    async def _fast_ingest(**_kwargs: Any) -> dict[str, Any]:
        ingest_timestamps.append(time.monotonic())
        return {"claimed": 0, "dispatched": 0, "failed": 0, "stale_receipts": 0, "saturated_batch": False}

    async def _slow_outbox(**_kwargs: Any) -> dict[str, Any]:
        webhook_started.set()
        await asyncio.sleep(0.35)
        return {"claimed": 1, "acked": 1, "failed": 0}

    ingest_task = asyncio.create_task(
        pg_dispatcher_mod.ingest_dispatch_loop(
            stop_event,
            wakeup_event,
            poll_interval=10.0,
            batch_size=50,
            lease_seconds=15,
            dispatch_fn=_fast_ingest,
        ),
    )
    outbox_task = asyncio.create_task(
        pg_dispatcher_mod.outbox_delivery_loop(
            stop_event,
            poll_interval=10.0,
            batch_size=50,
            lease_seconds=30,
            deliver_fn=_slow_outbox,
        ),
    )

    try:
        await asyncio.wait_for(webhook_started.wait(), timeout=2.0)
        await asyncio.sleep(0.03)
        # While webhook is sleeping for 0.35s, trigger 2 LISTEN/NOTIFY wakeups on ingest_dispatch_loop
        t_notify = time.monotonic()
        wakeup_event.set()
        await asyncio.sleep(0.04)
        wakeup_event.set()
        await asyncio.sleep(0.04)
        assert len(ingest_timestamps) >= 3, f"Expected immediate wakeups while webhook slow, got {len(ingest_timestamps)}"
        assert ingest_timestamps[1] - t_notify < 0.15
    finally:
        stop_event.set()
        await asyncio.gather(ingest_task, outbox_task)


def test_reserve_bulk_admission_sqlite_and_pg_cte_sql(tmp_path: Path) -> None:
    """reserve_bulk_admission enforces tenant capacity on SQLite, cleans up on error, and builds PG single CTE."""
    asyncio.run(_test_reserve_bulk_admission_sqlite_and_pg_cte_sql(tmp_path))


async def _test_reserve_bulk_admission_sqlite_and_pg_cte_sql(tmp_path: Path) -> None:
    engine, session_factory = await _create_sqlite_session_factory(tmp_path)
    cfg = BaseConfig(
        ENV_NAME="test",
        KB_BULK_MAX_PENDING_PER_TENANT=2,
        KB_MAX_CONCURRENT_UPLOADS=1,
        KB_TEMP_DISK_BUDGET_BYTES=1024,
        KB_BULK_ADMISSION_LEASE_SECONDS=60,
        KB_BULK_ADMISSION_RETRY_SECONDS=2,
    )
    try:
        async with (
            session_factory() as db1,
            admission_mod.reserve_bulk_admission(
                db1,
                tenant_id="tenant-adm",
                batch_uid=uuid4(),
                byte_size=512,
                settings=cfg,
            ) as uid1,
        ):
            assert uid1 is not None
            # Second concurrent upload exceeds KB_MAX_CONCURRENT_UPLOADS=1 -> 429
            with pytest.raises(CustomException) as exc_info:
                async with (
                    session_factory() as db2,
                    admission_mod.reserve_bulk_admission(
                        db2,
                        tenant_id="tenant-adm",
                        batch_uid=uuid4(),
                        byte_size=256,
                        settings=cfg,
                    ),
                ):
                    pass
            assert exc_info.value.status_code == 429
            async with db1.begin():
                await admission_mod.consume_bulk_admission_in_tx(db1, uid1)

        # Exception inside context releases the reservation
        with pytest.raises(RuntimeError, match="boom"):
            async with (
                session_factory() as db3,
                admission_mod.reserve_bulk_admission(
                    db3,
                    tenant_id="tenant-adm",
                    batch_uid=uuid4(),
                    byte_size=512,
                    settings=cfg,
                ),
            ):
                raise RuntimeError("boom")

        async with session_factory() as check_db:
            remaining = list((await check_db.execute(select(KbBulkAdmission))).scalars().all())
            assert remaining == []

        # Verify PG single-CTE Core statement compiles with advisory lock, prune, check, and insert
        from sqlalchemy.dialects import postgresql

        now = shanghai_now(naive=True)
        stmt = admission_mod._build_pg_reserve_bulk_admission_stmt(
            admission_uid="adm-pg-1",
            tenant_id="tenant-adm",
            byte_size=256,
            now=now,
            expires_at=now + timedelta(seconds=60),
            settings=cfg,
        )
        pg_sql = str(stmt.compile(dialect=postgresql.dialect()))
        assert "pg_advisory_xact_lock" in pg_sql
        assert "DELETE FROM kb_bulk_admissions" in pg_sql
        assert "INSERT INTO kb_bulk_admissions" in pg_sql
        assert "RETURNING kb_bulk_admissions.admission_uid" in pg_sql
    finally:
        await engine.dispose()


def test_upload_streaming_to_thread_write_hash_and_limits(tmp_path: Path) -> None:
    """stream_reader_to_bounded_temp_file computes exact sha256/byte_size in thread and enforces limits."""
    asyncio.run(_test_upload_streaming_to_thread_write_hash_and_limits(tmp_path))


async def _test_upload_streaming_to_thread_write_hash_and_limits(tmp_path: Path) -> None:
    chunks = [b"hello world " * 1024, b"pr25 streaming " * 1024, b""]
    idx = 0

    async def _read_chunk(_size: int) -> bytes:
        nonlocal idx
        val = chunks[idx]
        idx += 1
        return val

    expected_bytes = chunks[0] + chunks[1]
    expected_sha = hashlib.sha256(expected_bytes).hexdigest()
    tracker = upload_streaming_mod.TempDiskBudgetTracker()

    async with upload_streaming_mod.stream_reader_to_bounded_temp_file(
        _read_chunk,
        max_upload_bytes=len(expected_bytes),
        temp_dir=tmp_path,
        temp_disk_budget_bytes=len(expected_bytes) * 2,
        budget_tracker=tracker,
    ) as streamed:
        assert streamed.byte_size == len(expected_bytes)
        assert streamed.sha256 == expected_sha
        assert streamed.path.exists()
        assert streamed.path.read_bytes() == expected_bytes
        saved_path = streamed.path

    assert not saved_path.exists()
    assert tracker.used_bytes == 0


def test_worker_client_pool_reuse_and_shutdown() -> None:
    """Process-scoped WorkerClientPool reuses clients across calls and closes them cleanly on shutdown."""
    asyncio.run(_test_worker_client_pool_reuse_and_shutdown())


async def _test_worker_client_pool_reuse_and_shutdown() -> None:
    from app.services import runtime_clients as runtime_clients_mod

    cfg = get_config()
    await runtime_clients_mod.close_worker_client_pool()
    try:
        pool1 = runtime_clients_mod.get_worker_client_pool(cfg)
        pool2 = runtime_clients_mod.get_worker_client_pool(cfg)
        assert pool1 is pool2
        storage1 = pool1.get_storage_client()
        storage2 = pool2.get_storage_client()
        assert storage1 is storage2
        http1 = pool1.get_webhook_http_client()
        http2 = pool2.get_webhook_http_client()
        assert http1 is http2
    finally:
        await runtime_clients_mod.close_worker_client_pool()

    pool3 = runtime_clients_mod.get_worker_client_pool(cfg)
    assert pool3 is not pool1
    await runtime_clients_mod.close_worker_client_pool()


def test_pr25_dispatch_micro_benchmarks(tmp_path: Path) -> None:
    """Micro-benchmarks printing before/after ratios for dispatch, checkpoint recovery, cancel cache, and serialization."""
    asyncio.run(_test_pr25_dispatch_micro_benchmarks(tmp_path))


async def _test_pr25_dispatch_micro_benchmarks(tmp_path: Path) -> None:
    # 1. Checkpoint recovery: oldest-first (20 windows) vs newest-first (1 GET)
    storage = _MemoryCheckpointStorage()
    binding = worker_runner_mod.CheckpointBinding(
        raw_sha256="c" * 64,
        release_code="rel-b",
        generation=1,
        schema_version="v1",
        build_uid="build-bench",
    )
    store = worker_runner_mod.BuildCheckpointStore(
        storage=storage,  # type: ignore[arg-type]
        binding=binding,
        is_fenced=lambda: False,
        max_retained_snapshots=25,
    )
    sample_state = {"items": [{"idx": i, "text": "x" * 120} for i in range(100)]}
    for w in range(20):
        await store.save_window_checkpoint(w, {"window": w, **sample_state})

    # Reference oldest-first scan
    t0 = time.perf_counter()
    for w in range(20):
        key = worker_runner_mod.build_isolated_checkpoint_key(binding.build_uid, w)
        raw = await storage.get_object(storage.bucket_docpack, key)
        env = json.loads(raw.decode("utf-8"))
        worker_runner_mod._canonical_json_sha256(env["state"])
    t_old_cp = time.perf_counter() - t0

    storage.get_calls.clear()
    t1 = time.perf_counter()
    recovered = await store.load_latest_valid_checkpoint()
    t_new_cp = time.perf_counter() - t1
    assert recovered is not None
    assert recovered["window"] == 19
    assert len(storage.get_calls) == 1
    cp_ratio = t_old_cp / max(t_new_cp, 1e-9)

    # 2. Single-pass vs double-pass checkpoint serialization
    t2 = time.perf_counter()
    for _ in range(20):
        env_old = {
            "checkpoint_schema_version": worker_runner_mod.CHECKPOINT_SCHEMA_VERSION,
            "binding": binding.to_dict(),
            "window_index": 0,
            "payload_sha256": worker_runner_mod._canonical_json_sha256(sample_state),
            "state": sample_state,
        }
        json.dumps(env_old, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    t_old_ser = time.perf_counter() - t2

    t3 = time.perf_counter()
    for _ in range(20):
        worker_runner_mod._serialize_checkpoint_envelope(binding.to_dict(), 0, sample_state)
    t_new_ser = time.perf_counter() - t3
    ser_ratio = t_old_ser / max(t_new_ser, 1e-9)

    # 3. Cancel-check: 50 uncached DB queries vs 50 1.5s-cached checks
    engine, session_factory = await _create_sqlite_session_factory(tmp_path)
    now = normalize_clock_time(shanghai_now(naive=True))
    try:
        seeded = await _seed_run_and_outbox(session_factory, count=1, now=now)
        doc_uid, run_uid = seeded[0]
        async with session_factory() as db:
            await transitions_mod.claim_run(
                db,
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                run_uid=run_uid,
                worker_owner="wb",
                expected_doc_uid=doc_uid,
                clock=lambda: now,
            )

        t4 = time.perf_counter()
        for _ in range(50):
            async with session_factory() as check_db:
                (
                    await check_db.execute(
                        select(KbIngestRun.run_status, KbIngestRun.run_epoch, KbIngestRun.worker_owner).where(
                            KbIngestRun.tenant_id == "tenant-pr25",
                            KbIngestRun.kb_id == "kb-pr25",
                            KbIngestRun.run_uid == run_uid,
                        ),
                    )
                ).one_or_none()
        t_old_cancel = time.perf_counter() - t4

        checker = worker_runner_mod._CachedCancelChecker(
            session_factory=session_factory,
            tenant_id="tenant-pr25",
            kb_id="kb-pr25",
            run_uid=run_uid,
            expected_epoch=1,
            worker_owner="wb",
            fenced_event=asyncio.Event(),
            ttl_seconds=1.5,
        )
        t5 = time.perf_counter()
        for _ in range(50):
            await checker.is_cancelled_or_fenced()
        t_new_cancel = time.perf_counter() - t5
        cancel_ratio = t_old_cancel / max(t_new_cancel, 1e-9)
    finally:
        await engine.dispose()

    print(  # noqa: T201
        f"\n[PR25-DISPATCH-BENCH] checkpoint_recovery_20w={cp_ratio:.2f}x "
        f"(old={t_old_cp * 1000:.2f}ms new={t_new_cp * 1000:.2f}ms) | "
        f"checkpoint_serialize={ser_ratio:.2f}x (old={t_old_ser * 1000:.2f}ms new={t_new_ser * 1000:.2f}ms) | "
        f"cancel_cache_50x={cancel_ratio:.2f}x (old={t_old_cancel * 1000:.2f}ms new={t_new_cancel * 1000:.2f}ms)",
    )
    assert cp_ratio > 1.0
    assert cancel_ratio > 1.0


def test_index_and_verify_build_debounces_lease_renewal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 index_and_verify_build 对子秒级分批写入防抖续租（>=5.0s 单调间隔），超窗后正常续租与围栏中止。"""

    async def _run() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'lease_debounce.db'}")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

        chunks = [
            ChunkRecord(
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                doc_uid="doc-debounce",
                doc_version=1,
                build_uid="bld-debounce",
                chunk_uid=f"chk-{i:04d}",
                chunk_index=i,
                node_id=f"n-{i:04d}",
                parent_node_id=None,
                doc_title="防抖测试文档",
                heading_path="第1章",
                chunk_text=f"第 {i} 条测试内容",
                raw_text=f"第 {i} 条测试内容",
                page_start=1,
                std_code=None,
                doc_year=2026,
                tag_facets=[],
                prov_boxes=[],
                token_count=8,
            )
            for i in range(300)
        ]

        class _FakeGateway:
            base_url = "http://fake-gateway"

            async def embeddings(self, *, payload: dict[str, Any], priority: QoSPriority) -> dict[str, Any]:
                del priority
                inputs = payload["input"]
                return {"data": [{"index": idx, "embedding": [1.0, 0.0, 0.0, 0.0]} for idx in range(len(inputs))]}

        class _FakeVectorStore:
            def __init__(self, advance_clock: Any) -> None:
                self._advance = advance_clock
                self.upsert_calls = 0

            async def ensure_target(self, target: Any) -> None:
                del target

            async def upsert_points(self, target: Any, points: Sequence[Any]) -> None:
                del target, points
                self.upsert_calls += 1
                self._advance()

            async def verify_build(self, *args: Any, **kwargs: Any) -> bool:
                del args, kwargs
                return True

        # 场景 1：多批写入总耗时 < 5.0s -> 仅入口续租 1 次
        clock_val = 100.0
        monkeypatch.setattr(indexer_mod.time, "monotonic", lambda: clock_val)

        def _tick_fast() -> None:
            nonlocal clock_val
            clock_val += 0.2

        renew_calls_fast: list[tuple[str, int]] = []

        async def _renew_ok(stage: str, pct: int) -> bool:
            renew_calls_fast.append((stage, pct))
            return True

        vs_fast = _FakeVectorStore(_tick_fast)
        res = await indexer_mod.index_and_verify_build(
            vs_fast,  # type: ignore[arg-type]
            tenant_id="tenant-pr25",
            kb_id="kb-pr25",
            doc_uid="doc-debounce",
            doc_version=1,
            generation=1,
            build_uid="bld-debounce",
            chunks=chunks,
            session_factory=session_factory,
            model_gateway=_FakeGateway(),  # type: ignore[arg-type]
            embedding_model="emb-test",
            embedding_dim=4,
            lease_renew_callback=_renew_ok,
        )
        assert res.verified is True
        assert vs_fast.upsert_calls == 3  # 300 / 128 -> 3 batches
        assert len(renew_calls_fast) == 1

        # 场景 2：批间超过 5.0s -> 再次续租，返回 False 时立即触发 IndexLeaseFencedError
        clock_val = 200.0

        def _tick_slow() -> None:
            nonlocal clock_val
            clock_val += 6.0

        renew_calls_slow: list[tuple[str, int]] = []

        async def _renew_fence_second(stage: str, pct: int) -> bool:
            renew_calls_slow.append((stage, pct))
            return len(renew_calls_slow) == 1

        vs_slow = _FakeVectorStore(_tick_slow)
        with pytest.raises(indexer_mod.IndexLeaseFencedError):
            await indexer_mod.index_and_verify_build(
                vs_slow,  # type: ignore[arg-type]
                tenant_id="tenant-pr25",
                kb_id="kb-pr25",
                doc_uid="doc-debounce",
                doc_version=1,
                generation=1,
                build_uid="bld-debounce-2",
                chunks=chunks,
                session_factory=session_factory,
                model_gateway=_FakeGateway(),  # type: ignore[arg-type]
                embedding_model="emb-test",
                embedding_dim=4,
                lease_renew_callback=_renew_fence_second,
            )
        assert len(renew_calls_slow) == 2
        await engine.dispose()

    asyncio.run(_run())


def test_qwen_vlm_disables_thinking_and_element_chain_prefers_mineru_over_vlm() -> None:
    """验证 Qwen-VL 默认关闭思考模式、OCR 元素链优先 MinerU 轻引擎、MinerU ocr_only 走单步抽取。"""
    from app.integrations.vision_spi import QwenVlmFallbackProvider
    from tests.fakes.vision_fake import FakeMineruClient

    captured_payloads: list[dict[str, Any]] = []

    def _qwen_transport(payload: dict[str, Any]) -> dict[str, Any]:
        captured_payloads.append(dict(payload))
        return {"choices": [{"message": {"content": "vlm diagram ok"}}]}

    mineru_client = FakeMineruClient(
        lambda _idx, _img: [{"type": "text", "bbox": [0.0, 0.0, 1.0, 1.0], "angle": 0, "content": "two-step"}],
        content_extract_factory=lambda kind, _img: f"one-step-{kind}",
    )
    qwen = QwenVlmFallbackProvider(transport=_qwen_transport)
    mineru = MinerUProvider(mineru_client=mineru_client)
    reg = VisionProviderRegistry(providers=[mineru, qwen])
    img_bytes = _make_png_bytes()

    async def _run() -> None:
        # 1. ocr_only (preferred_provider="paddleocr") 无 PaddleOCR 时优先走 MinerU 1.2B 单步抽取，绝不先走 35B Qwen-VL
        ocr_res = await reg.parse_element_with_fallback(
            img_bytes,
            tier="ocr_only",
            preferred_provider="paddleocr",
            use_cache=False,
        )
        assert ocr_res.provider_kind == VisionProviderKind.MINERU
        assert ocr_res.plain_text() == "one-step-text"
        assert len(mineru_client.content_extract_calls) == 1
        assert mineru_client.content_extract_calls[0][0] == "text"
        assert len(mineru_client.calls) == 0
        assert len(captured_payloads) == 0

        # 2. vlm_diagram 走 Qwen-VL 且显式携带 chat_template_kwargs.enable_thinking = False
        vlm_res = await reg.parse_element_with_fallback(
            img_bytes,
            tier="vlm_diagram",
            preferred_provider="qwen_vlm",
            use_cache=False,
        )
        assert vlm_res.provider_kind == VisionProviderKind.QWEN_VLM
        assert vlm_res.plain_text() == "vlm diagram ok"
        assert len(captured_payloads) == 1
        assert captured_payloads[0]["chat_template_kwargs"] == {"enable_thinking": False}

    asyncio.run(_run())


def test_vision_dynamic_aimd_backpressure_replaces_hardcoded_semaphore() -> None:
    """验证元素级批扇出完全由 QoSGovernor + AIMD 动态背压驱动，无硬编码 4 路瓶颈且不自我触发 QoSDeferred。"""
    from app.integrations.vision_spi import QwenVlmFallbackProvider

    inflight = 0
    peak_inflight = 0

    async def _slow_transport(_payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal inflight, peak_inflight
        inflight += 1
        peak_inflight = max(peak_inflight, inflight)
        await asyncio.sleep(0.03)
        inflight -= 1
        return {"choices": [{"message": {"content": "ok"}}]}

    cfg = BaseConfig(
        ENV="test",
        REDIS_ENABLED=False,
        QOS_TOTAL_WEIGHT_CAPACITY=24,
        QOS_RESERVED_P0_WEIGHT=4,
        QOS_RESERVED_P1_WEIGHT=4,
        QOS_SHORT_WAIT_SECONDS=0.02,
    )
    gov = QoSGovernor.from_settings(cfg)
    # 初始 AIMD 窗口 16，单元素 VLM 权重 2 -> P1 上限 (24-4)//2 = 10，应高于原硬编码 4 且不越界
    reg = VisionProviderRegistry(
        providers=[QwenVlmFallbackProvider(transport=_slow_transport)],
        qos_governor=gov,
        default_qos_priority=QoSPriority.P1_FASTTRACK,
    )
    img_bytes = _make_png_bytes()

    async def _run() -> None:
        nonlocal peak_inflight
        results = await asyncio.gather(
            *(
                reg.parse_element_with_fallback(
                    img_bytes,
                    page_no=idx + 1,
                    tier="vlm_diagram",
                    preferred_provider="qwen_vlm",
                    use_cache=False,
                    batch_backpressure=True,
                )
                for idx in range(20)
            ),
        )
        assert len(results) == 20
        assert all(r.plain_text() == "ok" for r in results)
        # 突破旧硬编码 4 且严格不超过动态上限 10
        assert 5 <= peak_inflight <= 10

        # 模拟 RTT 膨胀（基准 1ms -> 当前 30ms）触发 AIMD 收缩窗口至 2，动态闸门立即收敛到 <= 2
        gov.aimd._samples.append(0.001)
        gov.aimd.base_rtt = 0.001
        gov.aimd.ewma_rtt = 0.05
        gov.aimd.current_window = 2
        peak_inflight = 0
        results2 = await asyncio.gather(
            *(
                reg.parse_element_with_fallback(
                    img_bytes,
                    page_no=idx + 1,
                    tier="vlm_diagram",
                    preferred_provider="qwen_vlm",
                    use_cache=False,
                    batch_backpressure=True,
                )
                for idx in range(6)
            ),
        )
        assert len(results2) == 6
        assert peak_inflight <= 2

    asyncio.run(_run())


def test_settle_ingest_dispatch_claims_batch_pg_casts_null_next_retry_at() -> None:
    """验证 PG 批量结算 SQL 对 next_retry_at 与 last_error 显式 CAST，防止全 NULL VALUES 触发 text 类型不匹配。"""
    from sqlalchemy.dialects import postgresql

    from app.services.publication.mutations import ClaimedDispatchEvent, settle_ingest_dispatch_claims_batch

    captured_sql: list[str] = []

    class _FakeScalarResult:
        def all(self) -> list[int]:
            return [1]

    class _FakeExecResult:
        def scalars(self) -> _FakeScalarResult:
            return _FakeScalarResult()

    class _FakePgBind:
        dialect = postgresql.dialect()

    class _FakePgSession:
        def get_bind(self) -> _FakePgBind:
            return _FakePgBind()

        async def scalar(self, stmt: Any) -> Any:
            del stmt
            return shanghai_now(naive=True)

        async def execute(self, stmt: Any) -> _FakeExecResult:
            compiled = str(stmt.compile(dialect=postgresql.dialect()))
            captured_sql.append(compiled)
            return _FakeExecResult()

        async def commit(self) -> None:
            return None

    async def _run() -> None:
        ev = ClaimedDispatchEvent(
            event_id=1,
            dispatch_token="tok-1",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="doc1",
            doc_version=1,
            run_uid="run1",
            dedup_key="dedup-1",
            generation=1,
            priority=QoSPriority.P1_FASTTRACK,
            retry_count=0,
        )
        settled = await settle_ingest_dispatch_claims_batch(
            _FakePgSession(),  # type: ignore[arg-type]
            settlements=[(ev, None)],
        )
        assert settled == {1}
        assert len(captured_sql) == 3
        assert "pg_advisory_xact_lock(1802, 1)" in captured_sql[0]
        assert "FOR UPDATE" in captured_sql[1]
        sql_text = captured_sql[-1]
        assert "CAST(v.next_retry_at AS TIMESTAMP WITH TIME ZONE)" in sql_text
        assert "CAST(v.last_error AS TEXT)" in sql_text

    asyncio.run(_run())
