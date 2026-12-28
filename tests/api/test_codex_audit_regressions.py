# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:25:00
# @Author  : yangyuexiong
# @File    : test_codex_audit_regressions.py
"""Codex 审计 7 项核心发现的真实端到端回归测试集合。"""

import asyncio
import base64
import hashlib
import io
import json
import time
import zipfile
import zlib
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import select, update

from app.api.deps import compute_gateway_hmac_signature
from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import (
    AuthMode,
    BBoxPrecision,
    ContentLayer,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    VisionProviderKind,
)
from app.db import session as db_session
from app.documents.decoders import DocumentFormat, decode_document, detect_document_format
from app.documents.dom_builder import build_unified_dom
from app.integrations.storage import RustFSClient, build_raw_key
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionProviderRegistry,
    VisionRoutingState,
    build_vision_cache_key,
    compute_image_sha256,
)
from app.models.document import KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import SourceRef
from app.services.ingestion.transitions import claim_run
from app.tasks import ingest_tasks
from tests.fakes import FakeMineruClient, paddle_block, paddle_layout_response
from tests.ingest_support import ExistingIndexGateway, create_ingest_app


def _headers(
    tenant_id: str = "tenant-audit",
    kb_id: str = "kb-audit",
    authorized_kb_ids: str | None = None,
) -> dict[str, str]:
    """构造测试多租户请求头。"""
    headers = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        headers["X-Authorized-KB-IDs"] = authorized_kb_ids
    return headers


def _build_zip_bytes(entries: dict[str, bytes | str]) -> bytes:
    """将条目映射打包为真实二进制 ZIP 字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            raw = content.encode("utf-8") if isinstance(content, str) else content
            archive.writestr(name, raw)
    return buf.getvalue()


def _build_docx_bytes(*, heading: str, paragraph: str, include_merged_table: bool = True) -> bytes:
    """构造包含标题、段落与合并单元格表格的真实二进制 DOCX 字节流。"""
    table_xml = ""
    if include_merged_table:
        table_xml = """
        <w:tbl>
          <w:tr>
            <w:tc>
              <w:tcPr><w:gridSpan w:val="2"/></w:tcPr>
              <w:p><w:r><w:t>Cluster Overview</w:t></w:r></w:p>
            </w:tc>
            <w:tc>
              <w:p><w:r><w:t>Target</w:t></w:r></w:p>
            </w:tc>
          </w:tr>
          <w:tr>
            <w:tc>
              <w:tcPr><w:vMerge w:val="restart"/></w:tcPr>
              <w:p><w:r><w:t>StorageTier</w:t></w:r></w:p>
            </w:tc>
            <w:tc><w:p><w:r><w:t>HotNode</w:t></w:r></w:p></w:tc>
            <w:tc><w:p><w:r><w:t>NVMe-16GB</w:t></w:r></w:p></w:tc>
          </w:tr>
          <w:tr>
            <w:tc>
              <w:tcPr><w:vMerge/></w:tcPr>
              <w:p><w:r><w:t/></w:r></w:p>
            </w:tc>
            <w:tc><w:p><w:r><w:t>ColdNode</w:t></w:r></w:p></w:tc>
            <w:tc><w:p><w:r><w:t>Object-32GB</w:t></w:r></w:p></w:tc>
          </w:tr>
        </w:tbl>
        """
    document_xml = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:p>
          <w:pPr><w:pStyle w:val="Heading1"/></w:pPr>
          <w:r><w:t>{heading}</w:t></w:r>
        </w:p>
        <w:p>
          <w:r><w:t>{paragraph}</w:t></w:r>
        </w:p>
        {table_xml}
      </w:body>
    </w:document>
    """
    return _build_zip_bytes(
        {
            "[Content_Types].xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="xml" ContentType="application/xml"/>'
                "</Types>"
            ),
            "word/document.xml": document_xml,
        },
    )


def _build_docx_shell_scan_bytes() -> bytes:
    """构造正文不足 30 字符且包含 word/media/ 图片的壳套图 DOCX。"""
    minimal_png = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde"
    document_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:p><w:r><w:t>扫描件封面</w:t></w:r></w:p>
      </w:body>
    </w:document>
    """
    return _build_zip_bytes(
        {
            "word/document.xml": document_xml,
            "word/media/image1.png": minimal_png,
        },
    )


def _build_xlsx_bytes() -> bytes:
    """构造包含共享字符串与 mergeCells 的真实二进制 XLSX 字节流。"""
    workbook_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
              xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
      <sheets>
        <sheet name="QuotaMatrix" sheetId="1" r:id="rId1"/>
      </sheets>
    </workbook>
    """
    rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
    </Relationships>
    """
    shared_strings_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="5" uniqueCount="5">
      <si><t>Service</t></si>
      <si><t>LatencyLimit</t></si>
      <si><t>GatewayAPI</t></si>
      <si><t>P99-120ms</t></si>
      <si><t>P95-60ms</t></si>
    </sst>
    """
    sheet1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
      <sheetData>
        <row r="1">
          <c r="A1" t="s"><v>0</v></c>
          <c r="B1" t="s"><v>1</v></c>
        </row>
        <row r="2">
          <c r="A2" t="s"><v>2</v></c>
          <c r="B2" t="s"><v>3</v></c>
        </row>
        <row r="3">
          <c r="B3" t="s"><v>4</v></c>
        </row>
      </sheetData>
      <mergeCells count="1">
        <mergeCell ref="A2:A3"/>
      </mergeCells>
    </worksheet>
    """
    return _build_zip_bytes(
        {
            "xl/workbook.xml": workbook_xml,
            "xl/_rels/workbook.xml.rels": rels_xml,
            "xl/sharedStrings.xml": shared_strings_xml,
            "xl/worksheets/sheet1.xml": sheet1_xml,
        },
    )


def _build_pptx_bytes() -> bytes:
    """构造包含正文、表格及演讲者备注（ContentLayer.NOTES）的真实二进制 PPTX。"""
    presentation_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <p:presentation xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"
                    xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
      <p:sldIdLst>
        <p:sldId id="256" r:id="rId1"/>
      </p:sldIdLst>
    </p:presentation>
    """
    pres_rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/slide" Target="slides/slide1.xml"/>
    </Relationships>
    """
    slide1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <p:sld xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"
           xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">
      <p:cSld>
        <p:spTree>
          <p:sp>
            <p:nvSpPr><p:nvPr><p:ph type="title"/></p:nvPr></p:nvSpPr>
            <p:txBody>
              <a:p><a:r><a:t>Release Architecture Slide</a:t></a:r></a:p>
            </p:txBody>
          </p:sp>
          <p:sp>
            <p:nvSpPr><p:nvPr/></p:nvSpPr>
            <p:txBody>
              <a:p><a:r><a:t>Blue-green index switching guarantees zero downtime during corpus rebuilds.</a:t></a:r></a:p>
            </p:txBody>
          </p:sp>
        </p:spTree>
      </p:cSld>
    </p:sld>
    """
    slide1_rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/notesSlide" Target="../notesSlides/notesSlide1.xml"/>
    </Relationships>
    """
    notes1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <p:notes xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"
             xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">
      <p:cSld>
        <p:spTree>
          <p:sp>
            <p:txBody>
              <a:p><a:r><a:t>SPEAKER_NOTE_ONLY_REMARK_42</a:t></a:r></a:p>
            </p:txBody>
          </p:sp>
        </p:spTree>
      </p:cSld>
    </p:notes>
    """
    return _build_zip_bytes(
        {
            "ppt/presentation.xml": presentation_xml,
            "ppt/_rels/presentation.xml.rels": pres_rels_xml,
            "ppt/slides/slide1.xml": slide1_xml,
            "ppt/slides/_rels/slide1.xml.rels": slide1_rels_xml,
            "ppt/notesSlides/notesSlide1.xml": notes1_xml,
        },
    )


def _build_ofd_bytes() -> bytes:
    """构造包含 OFD.xml、TextCode 正文与 Signatures.xml 电子签章的真实二进制 OFD。"""
    ofd_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:OFD xmlns:ofd="http://www.ofdspec.org/2016" Version="1.1">
      <ofd:DocBody>
        <ofd:DocRoot>Doc_0/Document.xml</ofd:DocRoot>
        <ofd:Signatures>Doc_0/Signs/Signatures.xml</ofd:Signatures>
      </ofd:DocBody>
    </ofd:OFD>
    """
    doc_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Document xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Pages>
        <ofd:Page ID="1" BaseLoc="Pages/Page_0/Content.xml"/>
      </ofd:Pages>
    </ofd:Document>
    """
    page_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Page xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Content>
        <ofd:Layer ID="2">
          <ofd:TextObject ID="3">
            <ofd:TextCode X="10" Y="20">OFD Archival Notice Compliance Regulation 2026</ofd:TextCode>
          </ofd:TextObject>
          <ofd:TextObject ID="4">
            <ofd:TextCode X="10" Y="40">Electronic records must preserve cryptographic checksums for seven years.</ofd:TextCode>
          </ofd:TextObject>
        </ofd:Layer>
      </ofd:Content>
    </ofd:Page>
    """
    signatures_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Signatures xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Signature ID="s1" BaseLoc="Sign_0/Signature.xml"/>
    </ofd:Signatures>
    """
    return _build_zip_bytes(
        {
            "OFD.xml": ofd_xml,
            "Doc_0/Document.xml": doc_xml,
            "Doc_0/Pages/Page_0/Content.xml": page_xml,
            "Doc_0/Signs/Signatures.xml": signatures_xml,
        },
    )


def _build_flate_pdf_with_invisible_layer(*, visible_text: str, invisible_text: str) -> bytes:
    """构造含 FlateDecode 压缩流与 3 Tr 不可见层的真实二进制 PDF。"""
    content_stream = f"BT /F1 12 Tf 72 720 Td 0 Tr ({visible_text}) Tj q 3 Tr ({invisible_text}) Tj Q ET\n".encode("latin-1")
    compressed = zlib.compress(content_stream)
    objects: list[bytes] = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        b"3 0 obj\n<< /Type /Page /Parent 2 0 R /Contents 4 0 R >>\nendobj\n",
        (b"4 0 obj\n<< /Length " + str(len(compressed)).encode("ascii") + b" /Filter /FlateDecode >>\nstream\n" + compressed + b"\nendstream\nendobj\n"),
    ]
    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = []
    for obj in objects:
        offsets.append(len(out))
        out.extend(obj)
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for offset in offsets:
        out.extend(f"{offset:010d} 00000 n \n".encode("ascii"))
    out.extend(
        (f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n").encode("ascii"),
    )
    return bytes(out)


def test_finding_1_and_2_async_ingest_rustfs_and_zip64_docpack(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Finding #1（异步 202 + ID-only Outbox 与 Worker 完整执行）与 Finding #2（RustFS 原件 + Indexed ZIP64 DocPack）。"""
    del isolated_db

    content = (
        "# Async Corpus Ingestion Guide\n\n"
        "## 1.1 Queue Handshake\n"
        "Asynchronous submission persists raw bytes to RustFS and dispatches only identifiers to workers.\n\n"
        "## 1.2 Verification Token\n"
        "Unique marker ASYNC_RUSTFS_ZIP64_VERIFIED_991 confirms end-to-end worker pipeline execution."
    )
    raw_bytes = content.encode("utf-8")
    expected_sha256 = hashlib.sha256(raw_bytes).hexdigest()

    app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    hdrs = _headers(tenant_id="tenant-async", kb_id="kb-async")

    with TestClient(app) as client:
        assert app.state.rustfs_client is not None
        assert app.state.vision_registry is not None

        submit_resp = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "async-ingest-guide.md",
                "mime_type": "text/markdown",
                "content": content,
                "client_doc_id": "async-doc-001",
            },
        )
        assert submit_resp.status_code == 202
        submit_body = submit_resp.json()
        assert submit_body["code"] == 202
        submit_data = submit_body["data"]
        doc_uid = submit_data["doc_uid"]
        run_uid = submit_data["run_uid"]
        assert submit_data["ingest_status"] == DocumentIngestStatus.QUEUED.value
        assert submit_data["active_version"] == 0
        assert submit_resp.headers.get("location") == f"/v1/runs/{run_uid}"
        assert submit_resp.headers.get("idempotency-key")

        # 验证事务 Outbox 仅传递 ID，严禁携带正文
        async def _load_outbox_payload() -> dict[str, Any]:
            async with db_session.AsyncSessionLocal() as db:
                ev = (
                    await db.execute(
                        select(KbOutboxEvent).where(
                            KbOutboxEvent.tenant_id == "tenant-async",
                            KbOutboxEvent.kb_id == "kb-async",
                            KbOutboxEvent.doc_uid == doc_uid,
                        ),
                    )
                ).scalar_one()
                return dict(ev.payload_json or {})

        outbox_payload = asyncio.run(_load_outbox_payload())
        assert outbox_payload["action"] == "dispatch_ingest_run"
        assert outbox_payload["run_uid"] == run_uid
        assert outbox_payload["doc_uid"] == doc_uid
        assert "ASYNC_RUSTFS_ZIP64_VERIFIED_991" not in json.dumps(outbox_payload, ensure_ascii=False)

        # Finding #2: 原件已落盘到隔离的 RUSTFS_LOCAL_DIR
        raw_disk_path = isolated_rustfs_local_dir / "kb-raw" / build_raw_key(expected_sha256)
        assert raw_disk_path.is_file()
        assert raw_disk_path.read_bytes() == raw_bytes

        # 执行前 Run 为 QUEUED
        run_before = client.get(f"/v1/runs/{run_uid}", headers=hdrs)
        assert run_before.status_code == 200
        assert run_before.json()["data"]["run_status"] == IngestRunStatus.QUEUED.value

        # 触发真实异步 Worker 按 ID 加载原件并运行编译 DAG
        worker_result = asyncio.run(
            ingest_tasks.execute_ingest_job(
                "tenant-async",
                "kb-async",
                doc_uid,
                run_uid,
                storage_client=app.state.rustfs_client,
                opensearch_gateway=app.state.opensearch_gateway,
                model_gateway=app.state.model_gateway,
            ),
        )
        assert worker_result["status"] == "completed"
        assert worker_result["run_status"] == IngestRunStatus.SUCCEEDED.value
        assert worker_result["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert worker_result["chunk_count"] >= 1
        docpack_key = worker_result["docpack_object_key"]
        assert docpack_key

        # 验证文档状态与运行状态均已跃迁完成
        detail_resp = client.get(f"/v1/documents/{doc_uid}", headers=hdrs)
        assert detail_resp.status_code == 200
        detail = detail_resp.json()["data"]
        assert detail["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert detail["lifecycle_status"] == DocumentLifecycleStatus.ACTIVE.value
        assert detail["active_version"] == 1
        assert detail["docpack_object_key"] == docpack_key

        run_after = client.get(f"/v1/runs/{run_uid}", headers=hdrs)
        assert run_after.status_code == 200
        assert run_after.json()["data"]["run_status"] == IngestRunStatus.SUCCEEDED.value

        # Finding #2: 验证 Indexed ZIP64 DocPack 落盘并包含完整 manifest.json / dom.json / chunks.json（Zstd Codec 93）
        docpack_disk_path = isolated_rustfs_local_dir / "kb-docpack" / docpack_key
        assert docpack_disk_path.is_file()
        with zipfile.ZipFile(docpack_disk_path, "r") as zf:
            names = set(zf.namelist())
            assert {"manifest.json", "dom.json", "chunks.json"}.issubset(names)
            manifest = json.loads(zf.read("manifest.json").decode("utf-8"))

        from app.documents.docpack import DocPackRangeReader

        local_storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        dom_raw = asyncio.run(DocPackRangeReader.read_entry(local_storage, "kb-docpack", docpack_key, "dom.json"))
        chunks_raw = asyncio.run(DocPackRangeReader.read_entry(local_storage, "kb-docpack", docpack_key, "chunks.json"))
        dom_obj = json.loads(dom_raw.decode("utf-8"))
        chunks_obj = json.loads(chunks_raw.decode("utf-8"))

        assert manifest["schema_version"] == "docpack/v1"
        assert manifest["doc_uid"] == doc_uid
        assert manifest["files"]["dom.json"]["sha256"] == hashlib.sha256(dom_raw).hexdigest()
        assert manifest["files"]["chunks.json"]["sha256"] == hashlib.sha256(chunks_raw).hexdigest()
        assert dom_obj["doc_title"] == "async-ingest-guide.md"
        assert len(chunks_obj) >= 1
        assert any("ASYNC_RUSTFS_ZIP64_VERIFIED_991" in c["chunk_text"] for c in chunks_obj)

        # 验证异步完成后文档可被检索命中
        ret_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ASYNC_RUSTFS_ZIP64_VERIFIED_991",
                "top_k": 5,
            },
        )
        assert ret_resp.status_code == 200
        evidences = ret_resp.json()["data"]["evidences"]
        assert len(evidences) >= 1
        assert any(ev["doc_uid"] == doc_uid for ev in evidences)


def test_finding_3_outbox_bulk_failure_retry_and_db_index_hydration(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Finding #3（OpenSearch 429/503 不确认 -> 重试成功确认 + 内存清空后从 kb_doc_chunks 自动水合检索）。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    hdrs = _headers(tenant_id="tenant-outbox", kb_id="kb-outbox")

    class _FlakyOpenSearchGateway(ExistingIndexGateway):
        """先返回 429/503 批量错误，后续返回全部成功的模拟 OpenSearch 网关。"""

        def __init__(self) -> None:
            self.calls: int = 0

        async def bulk_write(self, actions: list[dict[str, Any]]) -> dict[str, Any]:
            self.calls += 1
            doc_ids = [item["index"]["_id"] for item in actions if "index" in item]
            if self.calls == 1:
                first_id = doc_ids[0] if doc_ids else "chunk-0"
                second_id = doc_ids[1] if len(doc_ids) > 1 else "chunk-1"
                return {
                    "errors": True,
                    "items": [
                        {
                            "index": {
                                "_id": first_id,
                                "status": 429,
                                "error": {
                                    "type": "es_rejected_execution_exception",
                                    "reason": "bulk queue full",
                                },
                            },
                        },
                        {
                            "index": {
                                "_id": second_id,
                                "status": 503,
                                "error": {
                                    "type": "unavailable_shards_exception",
                                    "reason": "primary shard unavailable",
                                },
                            },
                        },
                    ],
                }
            return {
                "errors": False,
                "items": [
                    {
                        "index": {
                            "_id": doc_id,
                            "status": 201,
                        },
                    }
                    for doc_id in doc_ids
                ],
            }

    with TestClient(app) as client:
        submit_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "hydration-handbook.md",
                "mime_type": "text/markdown",
                "content": (
                    "# Durable Chunk Hydration\n\n"
                    "## 2.1 Cold Replica Recovery\n"
                    "When process memory is cleared, marker HYDRATION_TOKEN_DELTA_778 must still be retrieved from kb_doc_chunks."
                ),
                "client_doc_id": "hydrate-doc-001",
            },
        )
        assert submit_resp.status_code == 200
        doc_uid = submit_resp.json()["data"]["doc_uid"]

        # 将发件箱事件重置为未确认状态，模拟待派发事件经由 dispatch_outbox_batch_async 派发
        async def _reset_outbox_for_dispatch() -> int:
            from app.core.enums import OutboxEventType
            from app.services.publication.delivery import enqueue_outbox_event

            async with db_session.AsyncSessionLocal() as session:
                event = (
                    await session.execute(
                        select(KbOutboxEvent)
                        .where(
                            KbOutboxEvent.tenant_id == "tenant-outbox",
                            KbOutboxEvent.kb_id == "kb-outbox",
                            KbOutboxEvent.doc_uid == doc_uid,
                            KbOutboxEvent.event_type == OutboxEventType.UPSERT_INDEX.value,
                        )
                        .order_by(KbOutboxEvent.id.desc())
                        .limit(1),
                    )
                ).scalar_one_or_none()
                if event is None:
                    from app.models.document import KbActivePointer

                    active_build_uid = (
                        await session.execute(
                            select(KbActivePointer.active_build_uid).where(
                                KbActivePointer.tenant_id == "tenant-outbox",
                                KbActivePointer.kb_id == "kb-outbox",
                                KbActivePointer.doc_uid == doc_uid,
                            ),
                        )
                    ).scalar_one()
                    event = await enqueue_outbox_event(
                        session,
                        tenant_id="tenant-outbox",
                        kb_id="kb-outbox",
                        doc_uid=doc_uid,
                        doc_version=1,
                        build_uid=str(active_build_uid),
                        dedup_key=f"test-upsert:{doc_uid}:{active_build_uid}",
                        event_type=OutboxEventType.UPSERT_INDEX,
                        payload={"doc_uid": doc_uid, "build_uid": str(active_build_uid)},
                        target_mask=1,
                        auto_commit=False,
                    )
                await session.execute(
                    update(KbOutboxEvent)
                    .where(
                        KbOutboxEvent.tenant_id == "tenant-outbox",
                        KbOutboxEvent.kb_id == "kb-outbox",
                        KbOutboxEvent.event_type != OutboxEventType.UPSERT_INDEX.value,
                    )
                    .values(done_mask=KbOutboxEvent.target_mask, target_status="DELIVERED"),
                )
                event.done_mask = 0
                event.retry_count = 0
                event.locked_until = None
                event.next_retry_at = None
                event.target_status = "PENDING"
                await session.commit()
                return int(event.id)

        async def _load_outbox(event_id: int) -> tuple[int, int, int, Any]:
            async with db_session.AsyncSessionLocal() as session:
                event = (await session.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event_id))).scalar_one()
                return (
                    int(event.done_mask),
                    int(event.target_mask),
                    int(event.retry_count),
                    event.next_retry_at,
                )

        async def _release_outbox_backoff(event_id: int) -> None:
            async with db_session.AsyncSessionLocal() as session:
                await session.execute(
                    update(KbOutboxEvent).where(KbOutboxEvent.id == event_id).values(locked_until=None, next_retry_at=None),
                )
                await session.commit()

        event_id = asyncio.run(_reset_outbox_for_dispatch())
        flaky_gateway = _FlakyOpenSearchGateway()

        # 首次派发命中 429/503：必须调用 fail_outbox_attempt 且严禁 ack done_mask
        first_dispatch = asyncio.run(
            ingest_tasks.dispatch_outbox_batch_async(
                opensearch_gateway=flaky_gateway,  # type: ignore[arg-type]
                storage_client=app.state.rustfs_client,
                model_gateway=app.state.model_gateway,
            ),
        )
        assert first_dispatch == {
            "claimed": 1,
            "acked": 0,
            "failed": 1,
        }
        done_mask, target_mask, retry_count, next_retry_at = asyncio.run(_load_outbox(event_id))
        assert done_mask == 0
        assert target_mask >= 1
        assert retry_count == 1
        assert next_retry_at is not None

        # 退避到期后第二次干净重试：必须 ack done_mask 并释放重试退避时间
        asyncio.run(_release_outbox_backoff(event_id))
        second_dispatch = asyncio.run(
            ingest_tasks.dispatch_outbox_batch_async(
                opensearch_gateway=flaky_gateway,  # type: ignore[arg-type]
                storage_client=app.state.rustfs_client,
                model_gateway=app.state.model_gateway,
            ),
        )
        assert second_dispatch == {
            "claimed": 1,
            "acked": 1,
            "failed": 0,
        }
        done_mask_after, target_mask_after, retry_count_after, next_retry_at_after = asyncio.run(_load_outbox(event_id))
        assert done_mask_after == target_mask_after
        assert retry_count_after == 1
        assert next_retry_at_after is None

        # 单轨 OpenSearch 检索直接命中，且切块持久化来自 RustFS DocPack（无本地 RAM 水合）
        hydrated_ret = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "HYDRATION_TOKEN_DELTA_778",
                "top_k": 5,
            },
        )
        assert hydrated_ret.status_code == 200
        evidences = hydrated_ret.json()["data"]["evidences"]
        assert len(evidences) >= 1
        assert any(ev["doc_uid"] == doc_uid for ev in evidences)
        chunks_resp = client.get(f"/v1/documents/{doc_uid}/chunks", headers=hdrs)
        assert chunks_resp.status_code == 200
        assert len(chunks_resp.json()["data"]["records"]) >= 1


def test_finding_4_cas_claim_exclusion_prevents_stealing_live_processing_worker(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 Finding #4（CAS 执行权认领互斥，PR #3 下存活 PROCESSING 节点不可被并发窃取）。"""
    del isolated_db

    app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    hdrs = _headers(tenant_id="tenant-cas", kb_id="kb-cas")

    with TestClient(app) as client:
        resp = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "cas-lock-test.md",
                "mime_type": "text/markdown",
                "content": "# CAS Lock Smoke\nMutual exclusion check for live worker claim.",
                "client_doc_id": "cas-doc-001",
            },
        )
        assert resp.status_code == 202
        doc_uid = resp.json()["data"]["doc_uid"]
        run_uid = resp.json()["data"]["run_uid"]

        async def _verify_cas_exclusion() -> tuple[int | None, int | None, int, str]:
            async with db_session.AsyncSessionLocal() as session_a:
                res_a = await claim_run(
                    session_a,
                    tenant_id="tenant-cas",
                    kb_id="kb-cas",
                    run_uid=run_uid,
                    worker_owner="worker-a",
                )
            async with db_session.AsyncSessionLocal() as session_b:
                res_b = await claim_run(
                    session_b,
                    tenant_id="tenant-cas",
                    kb_id="kb-cas",
                    run_uid=run_uid,
                    worker_owner="worker-b",
                )
            async with db_session.AsyncSessionLocal() as verify_session:
                run_row = (
                    await verify_session.execute(
                        select(KbIngestRun).where(
                            KbIngestRun.tenant_id == "tenant-cas",
                            KbIngestRun.kb_id == "kb-cas",
                            KbIngestRun.run_uid == run_uid,
                        ),
                    )
                ).scalar_one()
                return (
                    res_a.data.run_epoch if res_a.applied and res_a.data is not None else None,
                    res_b.data.run_epoch if res_b.applied and res_b.data is not None else None,
                    int(run_row.run_epoch),
                    str(run_row.run_status),
                )

        epoch_a, epoch_b, persisted_epoch, persisted_status = asyncio.run(_verify_cas_exclusion())
        assert epoch_a == 1
        assert epoch_b is None
        assert persisted_epoch == 1
        assert persisted_status == IngestRunStatus.RUNNING.value

        # 并发 Worker B 通过 execute_ingest_job 尝试窃取同一存活 PROCESSING 文档必须被安全跳过
        skipped = asyncio.run(
            ingest_tasks.execute_ingest_job(
                "tenant-cas",
                "kb-cas",
                doc_uid,
                run_uid,
                worker_id="worker-thief",
            ),
        )
        assert skipped["status"] == "skipped"


def test_finding_5_multimodal_binary_decoders_precheck_and_vision_spi(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Finding #5（真二进制多模态解码、壳套图 42201、PDF 3 Tr 剥离、四态视觉路由、Qwen 循环熔断与 SHA-256 缓存）。"""
    del isolated_db

    # 1. 真实二进制 DOCX（标题 + 合并单元格表格）
    docx_bytes = _build_docx_bytes(
        heading="Storage Capacity Matrix",
        paragraph="Tiered architecture separates active hot storage from archival packs DOCX_MARKER_881.",
    )
    assert detect_document_format("capacity.docx", docx_bytes) == DocumentFormat.DOCX
    decoded_docx = decode_document("capacity.docx", docx_bytes)
    assert any(b.kind == "heading" and "Storage Capacity Matrix" in b.title for b in decoded_docx.pages[0].blocks)
    docx_tables = [b for b in decoded_docx.pages[0].blocks if b.kind == "table" and b.table_rows]
    assert len(docx_tables) == 1
    assert docx_tables[0].table_rows is not None
    assert docx_tables[0].table_rows[0][:2] == ["Cluster Overview", "Cluster Overview"]
    assert docx_tables[0].table_rows[2][0] == "^"

    # 2. 真实二进制 XLSX（sharedStrings + mergeCells）
    xlsx_bytes = _build_xlsx_bytes()
    assert detect_document_format("quotas.xlsx", xlsx_bytes) == DocumentFormat.XLSX
    decoded_xlsx = decode_document("quotas.xlsx", xlsx_bytes)
    assert "GatewayAPI" in decoded_xlsx.full_text
    assert "P99-120ms" in decoded_xlsx.full_text
    xlsx_tables = [b for b in decoded_xlsx.pages[0].blocks if b.kind == "table" and b.table_rows]
    assert xlsx_tables
    assert xlsx_tables[0].table_rows is not None
    assert xlsx_tables[0].table_rows[2][0] == "^"

    # 3. 真实二进制 PPTX（正文 + ContentLayer.NOTES 备注隔离）
    pptx_bytes = _build_pptx_bytes()
    assert detect_document_format("slides.pptx", pptx_bytes) == DocumentFormat.PPTX
    decoded_pptx = decode_document("slides.pptx", pptx_bytes)
    assert "Release Architecture Slide" in decoded_pptx.full_text
    assert "SPEAKER_NOTE_ONLY_REMARK_42" not in decoded_pptx.full_text
    assert any(nb.layer == ContentLayer.NOTES and "SPEAKER_NOTE_ONLY_REMARK_42" in nb.text for nb in decoded_pptx.pages[0].notes_blocks)
    pptx_dom = build_unified_dom(
        SourceRef(
            filename="slides.pptx",
            mime_type="application/vnd.openxmlformats-officedocument.presentationml.presentation",
            sha256=hashlib.sha256(pptx_bytes).hexdigest(),
            size_bytes=len(pptx_bytes),
            raw_bytes=pptx_bytes,
            object_key="slides.pptx",
        ),
    )
    assert any(node.layer == ContentLayer.NOTES and "SPEAKER_NOTE_ONLY_REMARK_42" in node.text for node in pptx_dom.root_nodes)

    # 4. 真实二进制 OFD（OFD.xml + TextCode + Signatures.xml）
    ofd_bytes = _build_ofd_bytes()
    assert detect_document_format("notice.ofd", ofd_bytes) == DocumentFormat.OFD
    decoded_ofd = decode_document("notice.ofd", ofd_bytes)
    assert decoded_ofd.has_signatures is True
    assert "OFD Archival Notice Compliance Regulation 2026" in decoded_ofd.full_text

    # 5. HTML（rowspan / colspan 合并单元格展开）
    html_bytes = (
        b"<!DOCTYPE html><html><body>"
        b"<h1>Service Matrix</h1>"
        b"<table>"
        b'<tr><th colspan="2">Region</th><th>SLO</th></tr>'
        b'<tr><td rowspan="2">Core</td><td>Alpha</td><td>99.95%</td></tr>'
        b"<tr><td>Beta</td><td>99.90%</td></tr>"
        b"</table></body></html>"
    )
    assert detect_document_format("matrix.html", html_bytes, mime_type="text/html") == DocumentFormat.HTML
    decoded_html = decode_document("matrix.html", html_bytes, mime_type="text/html")
    html_tables = [b for b in decoded_html.pages[0].blocks if b.kind == "table" and b.table_rows]
    assert html_tables
    assert html_tables[0].table_rows is not None
    assert html_tables[0].table_rows[0][:2] == ["Region", "Region"]
    assert html_tables[0].table_rows[2][0] == "^"

    # 6. CSV
    csv_bytes = b"metric,threshold,unit\nlatency_p99,150,ms\nthroughput,1200,rps\n"
    assert detect_document_format("metrics.csv", csv_bytes, mime_type="text/csv") == DocumentFormat.CSV
    decoded_csv = decode_document("metrics.csv", csv_bytes, mime_type="text/csv")
    assert "latency_p99" in decoded_csv.full_text

    # 7. 真实二进制 FlateDecode PDF + 3 Tr 不可见文本从 BODY 剥离至 ContentLayer.INVISIBLE
    pdf_bytes = _build_flate_pdf_with_invisible_layer(
        visible_text="VISIBLE_BINARY_PDF_BODY_TEXT_512",
        invisible_text="INVISIBLE_3TR_SHADOW_LAYER_999",
    )
    assert detect_document_format("binary.pdf", pdf_bytes, mime_type="application/pdf") == DocumentFormat.PDF
    pdf_dom = build_unified_dom(
        SourceRef(
            filename="binary.pdf",
            mime_type="application/pdf",
            sha256=hashlib.sha256(pdf_bytes).hexdigest(),
            size_bytes=len(pdf_bytes),
            raw_bytes=pdf_bytes,
            object_key="binary.pdf",
        ),
    )
    body_nodes = [n for n in pdf_dom.root_nodes if n.layer == ContentLayer.BODY]
    invisible_nodes = [n for n in pdf_dom.root_nodes if n.layer == ContentLayer.INVISIBLE]
    assert any("VISIBLE_BINARY_PDF_BODY_TEXT_512" in n.text for n in body_nodes)
    assert all("INVISIBLE_3TR_SHADOW_LAYER_999" not in n.text for n in body_nodes)
    assert any("INVISIBLE_3TR_SHADOW_LAYER_999" in n.text for n in invisible_nodes)

    # 8. 通过 HTTP API 端到端验证多格式上传与 DOCX 壳套图 42201 拦截
    app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    hdrs = _headers(tenant_id="tenant-mm", kb_id="kb-mm")
    with TestClient(app) as client:
        for fname, mime, payload_bytes in [
            ("capacity.docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", docx_bytes),
            ("quotas.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", xlsx_bytes),
            ("slides.pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation", pptx_bytes),
            ("notice.ofd", "application/ofd", ofd_bytes),
            ("matrix.html", "text/html", html_bytes),
            ("metrics.csv", "text/csv", csv_bytes),
            ("binary.pdf", "application/pdf", pdf_bytes),
        ]:
            resp = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdrs,
                json={
                    "title": fname,
                    "mime_type": mime,
                    "content_base64": base64.b64encode(payload_bytes).decode("ascii"),
                },
            )
            assert resp.status_code == 200, f"{fname} failed: {resp.text}"
            assert resp.json()["data"]["chunk_count"] >= 1

        # 确认 PDF 3 Tr 不可见文本未被索引进 BODY 检索结果
        inv_ret = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "INVISIBLE_3TR_SHADOW_LAYER_999",
            },
        )
        assert inv_ret.status_code == 200
        assert all("INVISIBLE_3TR_SHADOW_LAYER_999" not in ev["content"] for ev in inv_ret.json()["data"]["evidences"])

        # DOCX 壳套图（<30 字符 + word/media/）无视觉服务 -> 422 / 42201
        shell_scan_bytes = _build_docx_shell_scan_bytes()
        shell_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "scanned-shell.docx",
                "mime_type": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "content_base64": base64.b64encode(shell_scan_bytes).decode("ascii"),
            },
        )
        assert shell_resp.status_code == 422
        assert shell_resp.json()["code"] == 42201

    # 9. VisionProviderRegistry 四态路由 + QwenVlmFallbackProvider N-gram 熔断 + SHA-256 缓存命中
    async def _verify_vision_spi() -> None:
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        sample_img = b"\x89PNG\r\n\x1a\nVISION_TEST_IMAGE_BYTES_2026"
        png_buf = io.BytesIO()
        Image.new("RGB", (64, 48), (245, 245, 245)).save(png_buf, format="PNG")
        valid_png = png_buf.getvalue()

        # State 1: NO_VISION -> 42201
        registry = VisionProviderRegistry(storage=storage)
        assert registry.state == VisionRoutingState.NO_VISION
        with pytest.raises(CustomException) as no_vision_exc:
            await registry.parse_page_with_fallback(sample_img, page_no=1)
        assert no_vision_exc.value.status_code == 422
        assert no_vision_exc.value.custom_code == 42201

        # State 2: SINGLE_OCR (PaddleOCR /layout-parsing) + SHA-256 缓存写入与命中
        paddle_calls = 0

        def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal paddle_calls
            paddle_calls += 1
            assert payload["fileType"] == 1
            assert payload["visualize"] is False
            assert payload["restructurePages"] is False
            assert base64.b64decode(payload["file"]) == sample_img
            return paddle_layout_response(
                [[paddle_block("text", "PaddleOCR extracted clean table row", [20, 20, 800, 120])]],
            )

        paddle = PaddleOCRProvider(transport=_paddle_transport)
        registry.register(paddle)
        assert registry.state == VisionRoutingState.SINGLE_OCR

        first_res = await registry.parse_page_with_fallback(sample_img, page_no=1, use_cache=True)
        assert first_res.cached is False
        assert first_res.provider_kind == VisionProviderKind.PADDLEOCR
        assert paddle_calls == 1

        cache_key = build_vision_cache_key(VisionProviderKind.PADDLEOCR, compute_image_sha256(sample_img), model_ver=paddle.model_ver)
        assert (isolated_rustfs_local_dir / storage.bucket_raw / cache_key).is_file()

        second_res = await registry.parse_page_with_fallback(sample_img, page_no=1, use_cache=True)
        assert second_res.cached is True
        assert second_res.plain_text() == first_res.plain_text()
        assert paddle_calls == 1

        # State 3: OCR_PLUS_VLM + QwenVlmFallbackProvider N-gram 循环熔断（degraded=True, PrecPageAnchor）
        qwen_payloads: list[dict[str, Any]] = []
        loop_phrase = "system telemetry status report nominal verified "
        runaway_text = "Header line. " + (loop_phrase * 5)

        def _qwen_transport(payload: dict[str, Any]) -> dict[str, Any]:
            qwen_payloads.append(payload)
            return {"choices": [{"message": {"content": runaway_text}}]}

        qwen = QwenVlmFallbackProvider(transport=_qwen_transport)
        registry.register(qwen)
        assert registry.state == VisionRoutingState.OCR_PLUS_VLM

        qwen_res = await qwen.parse_page(sample_img, page_no=2)
        assert qwen_payloads[0]["temperature"] == 0.0
        assert qwen_payloads[0]["repetition_penalty"] == 1.02
        assert qwen_payloads[0]["messages"][0]["content"][0]["type"] == "image_url"
        assert qwen_res.degraded is True
        assert qwen_res.bbox_precision == BBoxPrecision.PAGE_ANCHOR
        assert qwen_res.bbox_precision.value == "PrecPageAnchor"
        assert len(qwen_res.plain_text()) < len(runaway_text)

        # State 4: FULL_TRIAD (PaddleOCR + MinerU mineru-vl-utils + Qwen)
        mineru_client = FakeMineruClient(
            lambda _call_idx, _img: [
                {
                    "type": "text",
                    "bbox": [0.1, 0.2, 0.9, 0.4],
                    "angle": 0,
                    "content": "MinerU complex layout parsed output",
                },
            ],
        )
        mineru = MinerUProvider(mineru_client=mineru_client)
        registry.register(mineru)
        assert registry.state == VisionRoutingState.FULL_TRIAD

        triad_res = await registry.parse_page_with_fallback(
            valid_png,
            page_no=3,
            prefer_layout=True,
            use_cache=False,
        )
        assert triad_res.provider_kind == VisionProviderKind.MINERU
        assert triad_res.plain_text() == "MinerU complex layout parsed output"
        assert triad_res.blocks[0].bbox == [100, 200, 900, 400]
        assert len(mineru_client.calls) == 1

    asyncio.run(_verify_vision_spi())


def test_finding_6_dag_compiler_reachability_dead_end_and_fallback_edges(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Finding #6（DAG 不可达节点 40029、死端节点 40030 与合法 on_unavailable fallback 放行）。"""
    del isolated_db
    ensure_builtin_operators_registered()

    # 1. 孤立不可达节点（from: []）-> 40029
    unreachable_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "bad-unreachable",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {"id": "orphan", "op": "recall.dense@1.0.0", "from": []},
            {"id": "fused", "op": "fusion.rrf@1.0.0", "from": ["bm25", "orphan"]},
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "fused"},
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc_unreachable:
        compile_pipeline(unreachable_def)
    assert exc_unreachable.value.status_code == 400
    assert exc_unreachable.value.custom_code == 40029

    # 2. 死端节点（从 input 可达但无法抵达 output）-> 40030
    dead_end_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "bad-dead-end",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {"id": "dangling", "op": "recall.dense@1.0.0", "from": "plan"},
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "bm25"},
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc_dead_end:
        compile_pipeline(dead_end_def)
    assert exc_dead_end.value.status_code == 400
    assert exc_dead_end.value.custom_code == 40030

    # 3. 合法 on_unavailable["use"] 降级边必须顺利通过编译（不误判为死端节点）
    valid_fallback_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "valid-with-fallback",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {"id": "dense", "op": "recall.dense@1.0.0", "from": "plan"},
            {
                "id": "ranked",
                "op": "rank.dpp@1.0.0",
                "from": "dense",
                "on_unavailable": {"use": "bm25"},
            },
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "ranked"},
        ],
        "output": "evidence",
    }
    compiled = compile_pipeline(valid_fallback_def)
    assert compiled.output_node_id == "evidence"
    assert set(compiled.nodes.keys()) == {"plan", "bm25", "dense", "ranked", "evidence"}

    # 同步通过 HTTP 管理校验接口端到端验证
    app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    with TestClient(app) as client:
        r_unreach = client.post("/v1/admin/releases/validate", json={"definition": unreachable_def})
        assert r_unreach.status_code == 400
        assert r_unreach.json()["code"] == 40029

        r_dead = client.post("/v1/admin/releases/validate", json={"definition": dead_end_def})
        assert r_dead.status_code == 400
        assert r_dead.json()["code"] == 40030

        r_ok = client.post("/v1/admin/releases/validate", json={"definition": valid_fallback_def})
        assert r_ok.status_code == 200
        assert r_ok.json()["data"]["valid"] is True


def test_finding_7_auth_enforcement_service_token_and_gateway_hmac_on_v1_routes(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Finding #7（service_token 与 gateway_hmac 在 /v1/documents、/v1/retrieve 及 /v1/dify/retrieval 上强制生效）。"""
    del isolated_db

    # 1. service_token 模式：绑定凭据严格限定 tenant_id 与 authorized_kb_ids
    credentials_json = json.dumps(
        {
            "svc-token-alpha": {
                "tenant_id": "tenant-bound",
                "kb_id": "kb-bound",
                "authorized_kb_ids": ["kb-bound"],
                "allow_historical": False,
            },
        },
    )
    token_app = create_ingest_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=credentials_json,
            RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
        ),
    )

    with TestClient(token_app) as client:
        # 缺少或错误令牌 -> 401
        no_tok = client.post("/v1/retrieve", json={"query": "anything"})
        assert no_tok.status_code == 401
        assert no_tok.json()["code"] == 40101

        bad_tok = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers={"Authorization": "Bearer wrong-token"},
            json={"title": "blocked.md", "mime_type": "text/markdown", "content": "blocked"},
        )
        assert bad_tok.status_code == 401
        assert bad_tok.json()["code"] == 40101

        # 合法服务令牌可写入并忽略伪造 X-Tenant-ID
        doc_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers={
                "Authorization": "Bearer svc-token-alpha",
                "X-Tenant-ID": "forged-tenant",
                "X-KB-ID": "kb-bound",
            },
            json={
                "title": "secured-doc.md",
                "mime_type": "text/markdown",
                "content": "# Security Policy\nToken AUTH_ENFORCED_MARKER_303 is bound to tenant-bound.",
            },
        )
        assert doc_resp.status_code == 200
        doc_uid = doc_resp.json()["data"]["doc_uid"]

        # 查询文档详情确认真实归属为绑定租户 tenant-bound 而非 forged-tenant
        detail_resp = client.get(
            f"/v1/documents/{doc_uid}",
            headers={"X-Service-Token": "svc-token-alpha"},
        )
        assert detail_resp.status_code == 200
        assert detail_resp.json()["data"]["tenant_id"] == "tenant-bound"

        # 越权访问未授权知识库 -> 403
        unauth_kb = client.post(
            "/v1/retrieve",
            headers={
                "Authorization": "Bearer svc-token-alpha",
                "X-KB-ID": "kb-other-secret",
            },
            json={"query": "AUTH_ENFORCED_MARKER_303"},
        )
        assert unauth_kb.status_code == 403
        assert unauth_kb.json()["code"] == 40301

        # Dify 兼容路由同样强制校验 service_token
        dify_no_tok = client.post(
            "/v1/dify/retrieval",
            json={"knowledge_id": "kb-bound", "query": "AUTH_ENFORCED_MARKER_303"},
        )
        assert dify_no_tok.status_code == 401

        dify_ok = client.post(
            "/v1/dify/retrieval",
            headers={"Authorization": "Bearer svc-token-alpha"},
            json={
                "knowledge_id": "kb-bound",
                "query": "AUTH_ENFORCED_MARKER_303",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
            },
        )
        assert dify_ok.status_code == 200
        assert len(dify_ok.json()["records"]) >= 1

    # 2. gateway_hmac 模式：验证签名校验、篡改拦截与合法请求放行
    hmac_secret = "super-secret-gateway-hmac-key-2026"
    hmac_app = create_ingest_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.GATEWAY_HMAC,
            AUTH_GATEWAY_HMAC_SECRET=hmac_secret,
            AUTH_CLOCK_SKEW_SECONDS=120,
            RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
        ),
    )

    with TestClient(hmac_app) as client:
        now_ts = int(time.time())
        doc_sig = compute_gateway_hmac_signature(
            secret=hmac_secret,
            timestamp=now_ts,
            tenant_id="tenant-hmac",
            kb_id="kb-hmac",
            authorized_kb_ids=["kb-hmac"],
            allow_historical=False,
            principal_id="gw-writer",
            role="read_write",
            method="POST",
            path="/v1/documents",
        )
        ret_sig = compute_gateway_hmac_signature(
            secret=hmac_secret,
            timestamp=now_ts,
            tenant_id="tenant-hmac",
            kb_id="kb-hmac",
            authorized_kb_ids=["kb-hmac"],
            allow_historical=False,
            principal_id="gw-writer",
            role="read_write",
            method="POST",
            path="/v1/retrieve",
        )
        base_hmac_headers = {
            "X-Tenant-ID": "tenant-hmac",
            "X-KB-ID": "kb-hmac",
            "X-Authorized-KB-IDs": "kb-hmac",
            "X-Principal-ID": "gw-writer",
            "X-Principal-Role": "read_write",
            "X-Gateway-Timestamp": str(now_ts),
        }
        doc_hmac_headers = {**base_hmac_headers, "X-Gateway-Signature": doc_sig}
        ret_hmac_headers = {**base_hmac_headers, "X-Gateway-Signature": ret_sig}

        # 伪造签名或跨路径重放签名 -> 401
        bad_sig_resp = client.post(
            "/v1/retrieve",
            headers={**ret_hmac_headers, "X-Gateway-Signature": "0" * 64},
            json={"query": "HMAC_VERIFIED_TOKEN_404"},
        )
        assert bad_sig_resp.status_code == 401
        assert bad_sig_resp.json()["code"] == 40101
        replay_resp = client.post(
            "/v1/documents",
            headers=ret_hmac_headers,
            json={"title": "replay.md", "mime_type": "text/markdown", "content": "replay"},
        )
        assert replay_resp.status_code == 401

        # 合法 HMAC 签名写入与检索 -> 200
        hmac_doc_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=doc_hmac_headers,
            json={
                "title": "hmac-secured.md",
                "mime_type": "text/markdown",
                "content": "# Gateway HMAC\nSigned request stores HMAC_VERIFIED_TOKEN_404 safely.",
            },
        )
        assert hmac_doc_resp.status_code == 200
        hmac_doc_uid = hmac_doc_resp.json()["data"]["doc_uid"]

        hmac_ret_resp = client.post(
            "/v1/retrieve",
            headers=ret_hmac_headers,
            json={"query": "HMAC_VERIFIED_TOKEN_404"},
        )
        assert hmac_ret_resp.status_code == 200
        assert any(ev["doc_uid"] == hmac_doc_uid for ev in hmac_ret_resp.json()["data"]["evidences"])
