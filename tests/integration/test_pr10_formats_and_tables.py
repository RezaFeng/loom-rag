# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:55:00
# @Author  : yangyuexiong
# @File    : test_pr10_formats_and_tables.py
"""PR10 真实 PG + RustFS + Qdrant 复杂文档格式、视觉降级、跨页表与双轨 Parquet/DuckDB 集成验收（PR10-AC01..AC09）。"""

from __future__ import annotations

import asyncio
import contextlib
import io
import os
import subprocess
import sys
import zipfile
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pikepdf
import pytest
from PIL import Image
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.api.deps import get_db_session
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode, IngestOutcome, IngestRunStatus
from app.documents.table_store import MAX_QUERY_FILTERS, PARQUET_MAGIC
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import VectorCollectionTarget
from app.integrations.vision_spi import (
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionProviderRegistry,
)
from app.main import create_app
from app.models.document import KbActivePointer, KbIngestRun
from app.services.catalog import create_knowledge_base
from app.services.evidence.reader import list_document_chunks
from app.services.evidence.tables import list_structured_tables, query_structured_table
from app.services.ingestion.worker_runner import run_ingest_worker_job
from tests.fakes import DeterministicEmbeddingGateway
from tests.fakes.vision_fake import decode_paddle_payload_page_count, paddle_block, paddle_layout_response

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS + Qdrant 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR10_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR10_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR10_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR10_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR10_PG_DB", "loom_rag_pr10_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR10_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"


def _pg_env(db_name: str) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "ENV": "test",
            "DB_BACKEND": "postgresql",
            "POSTGRESQL_HOSTNAME": PG_HOST,
            "POSTGRESQL_PORT": str(PG_PORT),
            "POSTGRESQL_USERNAME": PG_USER,
            "POSTGRESQL_PASSWORD": PG_PASSWORD,
            "POSTGRESQL_DATABASE": db_name,
        },
    )
    return env


def _pg_async_url(db_name: str) -> str:
    return f"postgresql+asyncpg://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{db_name}"


async def _recreate_pg_database(db_name: str) -> None:
    conn = await asyncpg.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, database="postgres")
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await conn.execute(f'CREATE DATABASE "{db_name}"')
    finally:
        await conn.close()


async def _drop_pg_database(db_name: str) -> None:
    conn = await asyncpg.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, database="postgres")
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
    finally:
        await conn.close()


def _make_settings(*, vision_providers: list[str] | None = None, max_vision_pages: int = 500) -> BaseConfig:
    return BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=PG_TEST_DB,
        AUTH_MODE=AuthMode.DEV_PASSTHROUGH.value,
        KB_AUTO_PROVISION_CATALOG=False,
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=QDRANT_URL,
        REDIS_ENABLED=False,
        KB_VISION_PROVIDERS=list(vision_providers or []),
        VISION_LOCAL_OCR_ENABLED=False,
        MODEL_VISION_MAX_PAGES_PER_DOC=max_vision_pages,
        MODEL_GATEWAY_BASE_URL="",
        KB_LLM_TAGGING_ENABLED=False,
    )


def _headers(tenant_id: str, kb_id: str) -> dict[str, str]:
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": kb_id,
        "X-Actor-ID": "pr10-tester",
    }


def _make_pdf_bytes(page_texts: list[str | None], *, encrypt_password: str | None = None) -> bytes:
    pdf = pikepdf.new()
    for text in page_texts:
        page = pdf.add_blank_page(page_size=(595, 842))
        if text is not None:
            font = pikepdf.Dictionary(Type=pikepdf.Name("/Font"), Subtype=pikepdf.Name("/Type1"), BaseFont=pikepdf.Name("/Helvetica"))
            page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=pdf.make_indirect(font)))
            safe = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            stream = f"BT /F1 12 Tf 72 720 Td ({safe}) Tj ET".encode("latin-1", errors="ignore")
            page.Contents = pdf.make_stream(stream)
    buf = io.BytesIO()
    if encrypt_password:
        pdf.save(buf, encryption=pikepdf.Encryption(owner=encrypt_password, user=encrypt_password, R=4))
    else:
        pdf.save(buf)
    return buf.getvalue()


def _make_docx_bytes() -> bytes:
    from tests.fixtures.office_builders import build_minimal_docx

    return build_minimal_docx(
        "核心装置差动保护动作时间不得超过 25ms。",
        heading_text="1 核心系统保护运行规程",
    )


def _make_xlsx_bytes() -> bytes:
    from tests.fixtures.office_builders import build_xlsx_bytes

    rows: list[list[object]] = [["设备编号", "电压等级", "延迟"]]
    rows.extend([f"XL-{idx:02d}", f"{110 + (idx % 2) * 110}kV", f"{10.5 + idx}ms"] for idx in range(20))
    return build_xlsx_bytes(rows, sheet_name="设备清单")


def _make_pptx_bytes() -> bytes:
    from tests.fixtures.office_builders import build_pptx_bytes

    return build_pptx_bytes([("PR10 幻灯片验收", ["核心设备缺陷闭环率 100%。"])])


def _make_ofd_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "OFD.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:OFD xmlns:ofd="http://www.ofdspec.org/2016" Version="1.1">'
            "<ofd:DocBody><ofd:DocRoot>Doc_0/Document.xml</ofd:DocRoot>"
            "<ofd:Signatures>Doc_0/Signs/Signatures.xml</ofd:Signatures>"
            "</ofd:DocBody></ofd:OFD>",
        )
        zf.writestr(
            "Doc_0/Document.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Document xmlns:ofd="http://www.ofdspec.org/2016">'
            '<ofd:Pages><ofd:Page ID="1" BaseLoc="Pages/Page_0/Content.xml"/></ofd:Pages>'
            "</ofd:Document>",
        )
        zf.writestr(
            "Doc_0/Pages/Page_0/Content.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Page xmlns:ofd="http://www.ofdspec.org/2016">'
            "<ofd:Content><ofd:Layer><ofd:TextObject>"
            "<ofd:TextCode>OFD公文：年度工业设备检修计划审批单</ofd:TextCode>"
            "</ofd:TextObject></ofd:Layer></ofd:Content></ofd:Page>",
        )
        zf.writestr(
            "Doc_0/Signs/Signatures.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Signatures xmlns:ofd="http://www.ofdspec.org/2016">'
            '<ofd:Signature ID="sig-ofd-1" Type="Seal" BaseLoc="Sign_0/Signature.xml"/>'
            "</ofd:Signatures>",
        )
        zf.writestr(
            "Doc_0/Signs/Sign_0/Signature.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Signature xmlns:ofd="http://www.ofdspec.org/2016">'
            "<ofd:SignedInfo>"
            '<ofd:Provider ProviderName="GridSealCA" Version="3.0.0"/>'
            '<ofd:StampAnnot ID="st1" PageRef="1" Boundary="80 120 40 40"/>'
            "</ofd:SignedInfo></ofd:Signature>",
        )
    return buf.getvalue()


def _make_tiff_2page_bytes() -> bytes:
    frames = [Image.new("RGB", (32, 24), (30, 80, 120)), Image.new("RGB", (32, 24), (120, 80, 30))]
    buf = io.BytesIO()
    frames[0].save(buf, format="TIFF", save_all=True, append_images=frames[1:])
    return buf.getvalue()


def _make_dual_track_markdown(version_tag: str) -> bytes:
    """构造含 19 行规则小表、20 行规则大表（含单位）与 22 行异构表的真实 Markdown 文档。"""
    lines = [f"# 设备监控与台账规范 {version_tag}", ""]
    lines.append("## 1 小型规则表（19行，应保留检索轨）")
    lines.append("| 编号 | 指标 | 阈值 |")
    lines.append("| --- | --- | --- |")
    lines.extend(f"| SM-{i:02d} | 温升{i} | {40 + i}℃ |" for i in range(19))
    lines.append("")

    lines.append("## 2 规则台账大表（20行，应导出 build_uid 隔离 Parquet）")
    lines.append("| 设备编号 | 额定电压 | 响应延迟 | 维护费用 | 运算符 |")
    lines.append("| --- | --- | --- | --- | --- |")
    lines.extend(f"| EQ-{version_tag}-{i:02d} | {110 + (i % 2) * 110}kV | {10.5 + i}ms | ￥{500 + i * 20}.00 | ^ |" for i in range(20))
    lines.append("")

    lines.append("## 3 异构合并表（22行，应保留检索轨不导 Parquet）")
    lines.append("| 分类 | 编码 | 数值 | 说明 |")
    lines.append("| --- | --- | --- | --- |")
    for i in range(22):
        if i in {0, 10}:
            lines.append("| 分区标题行 | 分区标题行 | 分区标题行 | 分区标题行 |")
        else:
            lines.append(f"| 分组A | HT-{i:02d} | {i}ms | 异构明细 |")
    return "\n".join(lines).encode("utf-8")


def test_pr10_real_infrastructure_formats_vision_and_dual_track_tables() -> None:
    """PR10-AC01..AC09 真实 PG + RustFS + Qdrant 端到端闭环验收。"""

    async def _run() -> None:
        await _recreate_pg_database(PG_TEST_DB)
        mig = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=str(REPO_ROOT),
            env=_pg_env(PG_TEST_DB),
            capture_output=True,
            text=True,
            check=False,
        )
        assert mig.returncode == 0, f"alembic upgrade head failed: {mig.stderr}"

        engine = create_async_engine(_pg_async_url(PG_TEST_DB), poolclass=NullPool)
        session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        settings = _make_settings(vision_providers=["paddleocr", "mineru", "qwen_vlm"])
        storage = RustFSClient.from_settings(settings)
        vector_store = QdrantHybridVectorStore.from_settings(settings)

        tenant_id = "tenant-pr10"
        kb_id = "kb-pr10-main"
        kb_other = "kb-pr10-restricted"

        async with session_factory() as db:
            await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_id, name="PR10 主验收库")
            await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_other, name="PR10 隔离受限库")

        app = create_app(settings=settings)

        async def _override_db() -> AsyncGenerator[AsyncSession, None]:
            async with session_factory() as s:
                yield s

        app.dependency_overrides[get_db_session] = _override_db
        transport = httpx.ASGITransport(app=app)

        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # ------------------------------------------------------------------
                # 1. PR10-AC06 / AC07 / AC09: 双轨 Parquet 导出、单位列查询、越权/非法列/超预算拦截、换版旧表拒绝
                # ------------------------------------------------------------------
                v1_md = _make_dual_track_markdown("V1")
                up_v1 = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("dual_track.md", v1_md, "text/markdown")},
                    data={"client_doc_id": "dual-track-doc-1", "title": "双轨台账文档V1"},
                )
                assert up_v1.status_code == 202, up_v1.text
                v1_body = up_v1.json()["data"]
                doc_uid = v1_body["doc_uid"]
                run_v1 = v1_body["run_uid"]

                res_v1 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    run_uid=run_v1,
                    storage_client=storage,
                    vector_store=vector_store,
                    settings=settings,
                )
                assert res_v1["status"] == "completed"
                assert res_v1["outcome"] == IngestOutcome.NORMAL.value
                # 仅 20 行规则大表导出至 Parquet（19 行小表与 22 行异构表留检索轨）
                assert res_v1["table_count"] == 1
                v1_build_uid = res_v1["build_uid"]
                v1_parquet_key = res_v1["parquet_object_keys"][0]
                assert f"/{v1_build_uid}/" in v1_parquet_key
                raw_parquet = await storage.get_object(storage.bucket_parquet, v1_parquet_key)
                assert raw_parquet[:4] == PARQUET_MAGIC

                async with session_factory() as db:
                    tables_v1 = await list_structured_tables(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_uid,
                        authorized_kb_ids=frozenset({kb_id}),
                    )
                    assert len(tables_v1) == 1
                    v1_table_uid = tables_v1[0]["table_uid"]

                    # 查询含单位列（220kV）与普通字符 ^ 保留
                    q_res = await query_structured_table(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        table_uid=v1_table_uid,
                        query_spec={
                            "filters": [{"column": "额定电压", "op": "eq", "value": "220kV"}],
                            "order_by": "-响应延迟",
                            "limit": 5,
                        },
                        storage_client=storage,
                        settings=settings,
                        authorized_kb_ids=frozenset({kb_id}),
                    )
                    assert q_res["total_matched_rows"] == 10
                    assert q_res["column_units"]["额定电压"] == "kV"
                    assert q_res["column_units"]["响应延迟"] == "ms"
                    assert all(row["运算符"] == "^" for row in q_res["rows"])

                    # PR10-AC07: 受限库越权拒绝、非法列拒绝、超预算 DSL 拒绝
                    with pytest.raises(CustomException) as exc_unauth:
                        await query_structured_table(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            table_uid=v1_table_uid,
                            query_spec={"limit": 5},
                            storage_client=storage,
                            settings=settings,
                            authorized_kb_ids=frozenset({kb_other}),
                        )
                    assert exc_unauth.value.status_code == 403

                    with pytest.raises(CustomException) as exc_col:
                        await query_structured_table(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            table_uid=v1_table_uid,
                            query_spec={"select": ["illegal_column_xyz"]},
                            storage_client=storage,
                            settings=settings,
                            authorized_kb_ids=frozenset({kb_id}),
                        )
                    assert exc_col.value.status_code == 400
                    assert exc_col.value.custom_code == 40041

                    with pytest.raises(CustomException) as exc_budget:
                        await query_structured_table(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            table_uid=v1_table_uid,
                            query_spec={"filters": [{"column": "设备编号", "op": "ne", "value": f"x{i}"} for i in range(MAX_QUERY_FILTERS + 1)]},
                            storage_client=storage,
                            settings=settings,
                            authorized_kb_ids=frozenset({kb_id}),
                        )
                    assert exc_budget.value.status_code == 400
                    assert exc_budget.value.custom_code == 40049

                # 换版 V2 -> active_build_uid 切换 -> 以 V1 旧构建 table_uid 查询必须被拒绝（PR10-AC09）
                v2_md = _make_dual_track_markdown("V2")
                up_v2 = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("dual_track.md", v2_md, "text/markdown")},
                    data={"client_doc_id": "dual-track-doc-1", "title": "双轨台账文档V2"},
                )
                assert up_v2.status_code == 202
                run_v2 = up_v2.json()["data"]["run_uid"]
                res_v2 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    run_uid=run_v2,
                    storage_client=storage,
                    vector_store=vector_store,
                    settings=settings,
                )
                assert res_v2["status"] == "completed"
                assert res_v2["build_uid"] != v1_build_uid

                async with session_factory() as db:
                    with pytest.raises(CustomException) as exc_stale:
                        await query_structured_table(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            table_uid=v1_table_uid,
                            query_spec={"limit": 5},
                            storage_client=storage,
                            settings=settings,
                            authorized_kb_ids=frozenset({kb_id}),
                        )
                    assert exc_stale.value.status_code == 404
                    assert exc_stale.value.custom_code == 40440

                # ------------------------------------------------------------------
                # 2. PR10-AC04: 视觉预算=0（零调用）严格模式阻断保留旧版 vs allow_partial 降级发布
                # ------------------------------------------------------------------
                mixed_pdf = _make_pdf_bytes(["Digital page 1 native baseline text.", None])
                up_m1 = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("mixed_budget.pdf", mixed_pdf, "application/pdf")},
                    data={"client_doc_id": "mixed-budget-doc", "title": "混合PDF预算测试"},
                )
                assert up_m1.status_code == 202
                m_doc_uid = up_m1.json()["data"]["doc_uid"]
                m_run1 = up_m1.json()["data"]["run_uid"]

                # 先正常发布 V1（带 PaddleOCR）
                paddle_calls = 0

                def _ok_paddle(payload: dict[str, Any]) -> dict[str, Any]:
                    nonlocal paddle_calls
                    paddle_calls += 1
                    assert decode_paddle_payload_page_count(payload) == 1
                    return paddle_layout_response([[paddle_block("text", "OCR 第2页")]])

                ok_vision = VisionProviderRegistry(providers=[PaddleOCRProvider(transport=_ok_paddle)])
                res_m1 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=m_doc_uid,
                    run_uid=m_run1,
                    storage_client=storage,
                    vector_store=vector_store,
                    vision_registry=ok_vision,
                    settings=settings,
                )
                assert res_m1["status"] == "completed", res_m1.get("error_code")
                assert paddle_calls == 1  # 仅扫描页第 2 页触发 1 次视觉调用
                m_v1_build = res_m1["build_uid"]

                # 换版 V2 + 视觉预算=0 + 严格模式 -> 0 次调用、失败阻断发布且保留 V1 生效版本！
                mixed_pdf_v2 = _make_pdf_bytes(["Digital page 1 v2 updated content.", None])
                up_m2 = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("mixed_budget.pdf", mixed_pdf_v2, "application/pdf")},
                    data={"client_doc_id": "mixed-budget-doc", "title": "混合PDF预算测试V2", "vision_policy": "strict"},
                )
                assert up_m2.status_code == 202
                m_run2 = up_m2.json()["data"]["run_uid"]
                paddle_calls_before = paddle_calls
                zero_budget_settings = _make_settings(vision_providers=["paddleocr"], max_vision_pages=0)
                res_m2 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=m_doc_uid,
                    run_uid=m_run2,
                    storage_client=storage,
                    vector_store=vector_store,
                    vision_registry=ok_vision,
                    settings=zero_budget_settings,
                )
                assert res_m2["status"] == "failed"
                assert res_m2["run_status"] == IngestRunStatus.FAILED.value
                assert paddle_calls == paddle_calls_before, "视觉预算=0 必须保证 0 次提供方调用"

                # 确认 V1 生效指针纹丝不动
                async with session_factory() as db:
                    ptr = (
                        await db.execute(
                            select(KbActivePointer).where(
                                KbActivePointer.tenant_id == tenant_id,
                                KbActivePointer.kb_id == kb_id,
                                KbActivePointer.doc_uid == m_doc_uid,
                            ),
                        )
                    ).scalar_one()
                    assert ptr.active_build_uid == m_v1_build

                # 换版 V3 + 视觉预算=0 + allow_partial -> 0 次调用、发布可处理数字页且 outcome=DEGRADED
                mixed_pdf_v3 = _make_pdf_bytes(["Digital page 1 v3 partial content.", None])
                up_m3 = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("mixed_budget.pdf", mixed_pdf_v3, "application/pdf")},
                    data={"client_doc_id": "mixed-budget-doc", "title": "混合PDF预算测试V3", "vision_policy": "allow_partial"},
                )
                assert up_m3.status_code == 202
                m_run3 = up_m3.json()["data"]["run_uid"]
                res_m3 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=m_doc_uid,
                    run_uid=m_run3,
                    storage_client=storage,
                    vector_store=vector_store,
                    vision_registry=ok_vision,
                    settings=zero_budget_settings,
                )
                assert res_m3["status"] == "completed"
                assert res_m3["outcome"] == IngestOutcome.DEGRADED.value
                assert paddle_calls == paddle_calls_before
                assert any(w.get("code") == "VISION_SKIP_PAGE" and w.get("page_no") == 2 for w in res_m3["warnings"])

                # ------------------------------------------------------------------
                # 3. PR10-AC01 / AC02 / AC03: 多格式真实入库（DOCX/XLSX/PPTX/OFD/TIFF/HTML/CSV）与精读验证
                # ------------------------------------------------------------------
                vlm_calls = 0

                def _vlm_transport(_payload: dict[str, Any]) -> dict[str, Any]:
                    nonlocal vlm_calls
                    vlm_calls += 1
                    return {
                        "choices": [
                            {
                                "message": {
                                    "content": f"VLM TIFF 第{vlm_calls}页正文",
                                },
                            },
                        ],
                    }

                vlm_vision = VisionProviderRegistry(
                    providers=[
                        QwenVlmFallbackProvider(transport=_vlm_transport),
                    ],
                )
                format_samples = [
                    ("spec.docx", _make_docx_bytes(), "application/vnd.openxmlformats-officedocument.wordprocessingml.document", None, "25ms"),
                    ("ledger.xlsx", _make_xlsx_bytes(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", None, "XL-00"),
                    ("deck.pptx", _make_pptx_bytes(), "application/vnd.openxmlformats-officedocument.presentationml.presentation", None, "缺陷闭环率"),
                    ("official.ofd", _make_ofd_bytes(), "application/ofd", None, "年度工业设备检修计划"),
                    ("scan.tif", _make_tiff_2page_bytes(), "image/tiff", vlm_vision, "VLM TIFF 第2页正文"),
                    (
                        "gb.html",
                        "<html><body><h1>GB18030标题</h1><table><tr><th>键</th><th>符</th></tr><tr><td>异或</td><td>^</td></tr></table></body></html>".encode(
                            "gb18030",
                        ),
                        "text/html",
                        None,
                        "| 异或 | ^ |",
                    ),
                ]
                for idx, (fname, payload_bytes, mime, vis_reg, expected_substr) in enumerate(format_samples, start=1):
                    up = await client.post(
                        "/v1/documents/upload",
                        headers=_headers(tenant_id, kb_id),
                        files={"file": (fname, payload_bytes, mime)},
                        data={"client_doc_id": f"fmt-doc-{idx}", "title": fname},
                    )
                    assert up.status_code == 202, f"{fname} upload failed: {up.text}"
                    f_doc_uid = up.json()["data"]["doc_uid"]
                    f_run_uid = up.json()["data"]["run_uid"]
                    f_res = await run_ingest_worker_job(
                        session_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=f_doc_uid,
                        run_uid=f_run_uid,
                        storage_client=storage,
                        vector_store=vector_store,
                        vision_registry=vis_reg,
                        settings=settings,
                    )
                    assert f_res["status"] == "completed", f"{fname} worker failed: {f_res}"
                    assert f_res["manifest"]["decoder"]["tool"]
                    if fname == "official.ofd":
                        assert len(f_res["manifest"]["signatures"]) == 1
                        assert f_res["manifest"]["signatures"][0]["provider_name"] == "GridSealCA"

                    async with session_factory() as db:
                        ev = await list_document_chunks(
                            db,
                            storage_client=storage,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            doc_uid=f_doc_uid,
                            authorized_kb_ids=frozenset({kb_id}),
                        )
                        combined = "\n".join(str(item.get("raw_text") or item.get("chunk_text") or "") for item in ev["records"])
                        assert expected_substr in combined, f"{fname} read evidence missing {expected_substr!r}: {combined}"

                # ------------------------------------------------------------------
                # 4. PR10-AC08 & AC04: 同步安全与无视觉纯扫描拦截（0 runs 创建）
                # ------------------------------------------------------------------
                async with session_factory() as db:
                    runs_before = int((await db.execute(select(func.count(KbIngestRun.run_uid)))).scalar_one())

                # 4a. Zip-Slip 拦截
                slip_buf = io.BytesIO()
                with zipfile.ZipFile(slip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                    zf.writestr("../../etc/passwd", b"x")
                r_slip = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("slip.docx", slip_buf.getvalue(), "application/vnd.openxmlformats-officedocument.wordprocessingml.document")},
                    data={"client_doc_id": "bad-slip", "title": "bad-slip"},
                )
                assert r_slip.status_code == 422

                # 4b. 加密 PDF 拦截
                enc_pdf = _make_pdf_bytes(["Secret"], encrypt_password="pw")
                r_enc = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("enc.pdf", enc_pdf, "application/pdf")},
                    data={"client_doc_id": "bad-enc", "title": "bad-enc"},
                )
                assert r_enc.status_code == 422

                # 4c. 像素炸弹 PNG（9000x9000）拦截 413
                px_buf = io.BytesIO()
                Image.new("1", (9000, 9000), 0).save(px_buf, format="PNG")
                r_px = await client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("pxbomb.png", px_buf.getvalue(), "image/png")},
                    data={"client_doc_id": "bad-px", "title": "bad-px"},
                )
                assert r_px.status_code == 413

                async with session_factory() as db:
                    runs_after = int((await db.execute(select(func.count(KbIngestRun.run_uid)))).scalar_one())
                    assert runs_after == runs_before, "预检拦截的恶意文档不得创建任何入库运行记录"

            # 4d. 无视觉服务配置下纯扫描 PDF 同步返回 422/42201 且 0 runs
            no_vision_app = create_app(settings=_make_settings(vision_providers=[]))
            no_vision_app.dependency_overrides[get_db_session] = _override_db
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=no_vision_app), base_url="http://testserver") as nv_client:
                pure_scan = _make_pdf_bytes([None, None])
                r_scan = await nv_client.post(
                    "/v1/documents/upload",
                    headers=_headers(tenant_id, kb_id),
                    files={"file": ("pure_scan.pdf", pure_scan, "application/pdf")},
                    data={"client_doc_id": "pure-scan-nv", "title": "pure-scan"},
                )
                assert r_scan.status_code == 422
                assert r_scan.json().get("code") == 42201

        finally:
            target = VectorCollectionTarget(
                tenant_id=tenant_id,
                kb_id=kb_id,
                generation=1,
                dimensions=1024,
                model="sparse_local_v1",
                allow_lexical_fallback=True,
            )
            with contextlib.suppress(Exception):
                client = vector_store._get_client()
                if await client.collection_exists(target.collection):
                    await client.delete_collection(collection_name=target.collection)
            await storage.close()
            await vector_store.close()
            await engine.dispose()
            with contextlib.suppress(Exception):
                await _drop_pg_database(PG_TEST_DB)

    asyncio.run(_run())
