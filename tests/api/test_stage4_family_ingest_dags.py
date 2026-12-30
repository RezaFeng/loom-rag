# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 21:38:00
# @Author  : yangyuexiong
# @File    : test_stage4_family_ingest_dags.py
"""PR #4 API 端到端测试：五大输入族全链路入库 DAG（POST /v1/documents -> GET /v1/runs -> GET /dom -> POST /v1/retrieve）。"""

import base64
import struct
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import ContentLayer, DocumentIngestStatus, IngestRunStatus
from app.integrations.vision_spi import PaddleOCRProvider
from tests.fakes import decode_paddle_payload_page_count, paddle_block, paddle_layout_response
from tests.fixtures.office_builders import (
    build_docx_shell_scan_bytes,
    build_legacy_ppt_bytes,
    build_xlsb_bytes,
    build_xlsx_bytes,
    build_zip_bytes,
    make_solid_png,
)
from tests.fixtures.pdf_builders import build_text_and_scan_pdf
from tests.ingest_support import create_ingest_app


def _headers(tenant_id: str, kb_id: str) -> dict[str, str]:
    """构造多租户测试请求头。"""
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }


def _make_png(tag: bytes) -> bytes:
    """构造带唯一注释块的有效 40x40 PNG 字节流，避免微图过滤与跨用例视觉缓存碰撞。"""
    base = make_solid_png(40, 40, (40, 140, 200))
    chunk_data = b"tag\x00" + tag
    text_chunk = struct.pack(">I", len(chunk_data)) + b"tEXt" + chunk_data + struct.pack(">I", 0)
    return base[:-12] + text_chunk + base[-12:]


def _build_ofd_bytes() -> bytes:
    """构造含电子签章与正文条款的真实二进制 OFD。"""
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
      <ofd:Pages><ofd:Page ID="1" BaseLoc="Pages/Page_0/Content.xml"/></ofd:Pages>
    </ofd:Document>
    """
    page_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Page xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Content>
        <ofd:Layer ID="2">
          <ofd:TextObject ID="3"><ofd:TextCode X="10" Y="20">OFD 电子凭证归档管理细则</ofd:TextCode></ofd:TextObject>
          <ofd:TextObject ID="4"><ofd:TextCode X="10" Y="40">归档版式文件必须保留数字签章与七年不可篡改摘要码 OFD-SEAL-7788。</ofd:TextCode></ofd:TextObject>
        </ofd:Layer>
      </ofd:Content>
    </ofd:Page>
    """
    signs_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Signatures xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Signature ID="s1" BaseLoc="Sign_0/Signature.xml"/>
    </ofd:Signatures>
    """
    return build_zip_bytes(
        {
            "OFD.xml": ofd_xml,
            "Doc_0/Document.xml": doc_xml,
            "Doc_0/Pages/Page_0/Content.xml": page_xml,
            "Doc_0/Signs/Signatures.xml": signs_xml,
        },
    )


def _build_multipage_tiff_bytes(page_count: int = 2) -> bytes:
    """构造含多 IFD 链表的标准 Little-Endian TIFF 二进制字节流。"""
    out = bytearray(b"II" + struct.pack("<HI", 42, 8))
    for idx in range(page_count):
        next_offset = 8 + (idx + 1) * 6 if idx + 1 < page_count else 0
        out.extend(struct.pack("<HI", 0, next_offset))
    return bytes(out)


def _walk_tree_nodes(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """深度优先展平 DOM 树字典列表。"""
    collected: list[dict[str, Any]] = []
    for node in nodes:
        collected.append(node)
        children = node.get("children")
        if isinstance(children, list) and children:
            collected.extend(_walk_tree_nodes(children))
    return collected


# ---------------------------------------------------------------------------
# Family 1: pdf_ofd (Mixed Binary PDF with running header + scan page, and OFD)
# ---------------------------------------------------------------------------


def test_e2e_pdf_ofd_family_dag_furniture_demotion_vision_and_retrieve(isolated_db: Path) -> None:
    """验证 pdf_ofd 族：3 页含重复页眉 + 1 扫描页二进制 PDF 与 OFD 完整走通 pdf-multimodal DAG 并双路召回。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    ocr_calls: list[dict[str, Any]] = []

    def _mock_paddle(payload: dict[str, Any]) -> dict[str, Any]:
        ocr_calls.append(payload)
        page_count = decode_paddle_payload_page_count(payload)
        return paddle_layout_response(
            [
                [
                    paddle_block("doc_title", "第4章 扫描附录审查", [40, 40, 900, 120]),
                    paddle_block(
                        "text",
                        "现场扫描件确认零信任隔离网关通过年度渗透测试，编号 OCR-PDF-SCAN-9921。",
                        [40, 140, 900, 260],
                    ),
                ]
                for _ in range(page_count)
            ],
        )

    with TestClient(app) as client:
        app.state.vision_registry.register(PaddleOCRProvider(transport=_mock_paddle))
        hdrs = _headers("tenant-stage4-pdf", "kb-stage4-pdf")

        # 1. 4 页混合二进制 PDF（前 3 页带跨页重复页眉，第 4 页为扫描页）
        mixed_pdf = build_text_and_scan_pdf(
            [
                [
                    "云平台架构白皮书 第1页",
                    "# 第1章 核心网关设计",
                    "无状态网关集群采用令牌桶限流算法保护核心交易链路 NATIVE-GW-1001。",
                ],
                [
                    "云平台架构白皮书 第2页",
                    "# 第2章 分布式存储容灾",
                    "多活存储集群通过异步日志复制与共识协议实现跨地域故障自动切换。",
                ],
                [
                    "云平台架构白皮书 第3页",
                    "# 第3章 密钥安全管理",
                    "所有跨服务通信强制启用双向 TLS 证书认证与周期密钥轮换。",
                ],
                None,
            ],
        )
        resp_pdf = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "cloud_arch_whitepaper.pdf",
                "content_base64": base64.b64encode(mixed_pdf).decode("ascii"),
                "mime_type": "application/pdf",
            },
        )
        assert resp_pdf.status_code == 200, resp_pdf.text
        pdf_doc = resp_pdf.json()["data"]
        assert pdf_doc["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert len(ocr_calls) == 1

        # 验证 GET /v1/runs/{run_uid} 记录完整算子轨迹、视觉指标与结构修复指标
        run_data = client.get(f"/v1/runs/{pdf_doc['run_uid']}", headers=hdrs).json()["data"]
        assert run_data["run_status"] == IngestRunStatus.SUCCEEDED.value
        checkpoint = run_data["checkpoint"]
        assert checkpoint["pipeline_name"] == "pdf-multimodal"
        assert len(checkpoint["compiled_digest"]) == 64
        trace_ops = [item["op"] for item in checkpoint["operator_traces"]]
        assert trace_ops == [
            "pdf.decode@1.0.0",
            "page.probe@1.0.0",
            "vision.page_parse@1.0.0",
            "dom.assemble@1.0.0",
            "structure.repair@1.0.0",
            "vision.figure_parse@1.0.0",
            "table.normalize@1.0.0",
            "chunk.hybrid@1.0.0",
            "tag.skeleton@1.0.0",
            "index.prepare@1.0.0",
        ]
        assert checkpoint["vision_metrics"]["vision_pages_total"] == 1
        assert checkpoint["vision_metrics"]["resolved_pages"] == 1
        assert checkpoint["vision_metrics"]["provider_calls"] == 1
        assert checkpoint["repair_metrics"]["furniture_demoted"] >= 3

        # 验证 DocPack 完整 DOM 中重复页眉已降级至 FURNITURE 层，且正文切块不包含页眉
        dom_archive = client.get(f"/v1/documents/{pdf_doc['doc_uid']}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        flat_nodes = _walk_tree_nodes(dom_archive["root_nodes"])
        furniture_nodes = [n for n in flat_nodes if n["layer"] == ContentLayer.FURNITURE.value]
        assert len(furniture_nodes) >= 3
        assert any("云平台架构白皮书 第1页" in n["text"] for n in furniture_nodes)

        chunks_data = client.get(f"/v1/documents/{pdf_doc['doc_uid']}/chunks", headers=hdrs).json()["data"]["records"]
        merged_chunks = "\n".join(c["chunk_text"] for c in chunks_data)
        assert "云平台架构白皮书 第1页" not in merged_chunks
        assert "NATIVE-GW-1001" in merged_chunks
        assert "OCR-PDF-SCAN-9921" in merged_chunks

        # 验证 /v1/retrieve 同时命中原生文本与 OCR 扫描页文本
        ret_native = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "NATIVE-GW-1001 令牌桶限流算法", "top_k": 5},
        )
        assert ret_native.status_code == 200
        assert any(ev["doc_uid"] == pdf_doc["doc_uid"] for ev in ret_native.json()["data"]["evidences"])

        ret_ocr = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "OCR-PDF-SCAN-9921 零信任隔离网关 渗透测试", "top_k": 5},
        )
        assert ret_ocr.status_code == 200
        assert any(ev["doc_uid"] == pdf_doc["doc_uid"] for ev in ret_ocr.json()["data"]["evidences"])

        # 2. OFD 文档走通 pdf-multimodal DAG 并成功召回
        ofd_bytes = _build_ofd_bytes()
        resp_ofd = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "electronic_archive.ofd",
                "content_base64": base64.b64encode(ofd_bytes).decode("ascii"),
                "mime_type": "application/ofd",
            },
        )
        assert resp_ofd.status_code == 200, resp_ofd.text
        ofd_doc = resp_ofd.json()["data"]
        ofd_run = client.get(f"/v1/runs/{ofd_doc['run_uid']}", headers=hdrs).json()["data"]
        assert ofd_run["checkpoint"]["pipeline_name"] == "pdf-multimodal"
        assert next(t["op"] for t in ofd_run["checkpoint"]["operator_traces"]) == "pdf.decode@1.0.0"

        ret_ofd = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "OFD-SEAL-7788 数字签章 不可篡改", "top_k": 5},
        )
        assert ret_ofd.status_code == 200
        assert any(ev["doc_uid"] == ofd_doc["doc_uid"] for ev in ret_ofd.json()["data"]["evidences"])


# ---------------------------------------------------------------------------
# Family 2: image (PNG & 2-page TIFF uploaded with application/octet-stream)
# ---------------------------------------------------------------------------


def test_e2e_image_family_octet_stream_auto_routing_png_and_multipage_tiff(isolated_db: Path) -> None:
    """验证 image 族：PNG 与 2 页 TIFF 以 application/octet-stream 上传后自动路由至 image-vision DAG 并全页召回。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    vision_requests: list[dict[str, Any]] = []

    def _mock_paddle(payload: dict[str, Any]) -> dict[str, Any]:
        vision_requests.append(payload)
        call_idx = len(vision_requests)
        # 第 1 次为独立 PNG（page 1）；第 2/3 次为 2 页 TIFF 的第 1/2 页（同字节不同 page_no 不得命中同一缓存）
        page_no = 1 if call_idx <= 2 else 2
        return paddle_layout_response(
            [
                [
                    paddle_block("doc_title", f"图像扫描第{page_no}页", [40, 40, 900, 120]),
                    paddle_block(
                        "text",
                        f"位图视觉识别条款 IMG-OCR-CALL{call_idx}-P{page_no}：数据中心须配置双路独立冷源与自动告警。",
                        [40, 140, 900, 280],
                    ),
                ],
            ],
        )

    with TestClient(app) as client:
        app.state.vision_registry.register(PaddleOCRProvider(transport=_mock_paddle))
        hdrs = _headers("tenant-stage4-img", "kb-stage4-img")

        # 1. PNG 以 application/octet-stream 上传 -> 魔数自动路由 image-vision
        png_bytes = _make_png(b"stage4-octet-png")
        resp_png = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "uploaded_blob_without_ext",
                "content_base64": base64.b64encode(png_bytes).decode("ascii"),
                "mime_type": "application/octet-stream",
            },
        )
        assert resp_png.status_code == 200, resp_png.text
        png_doc = resp_png.json()["data"]
        png_run = client.get(f"/v1/runs/{png_doc['run_uid']}", headers=hdrs).json()["data"]
        assert png_run["checkpoint"]["pipeline_name"] == "image-vision"
        assert [t["op"] for t in png_run["checkpoint"]["operator_traces"]] == [
            "image.decode@1.0.0",
            "page.probe@1.0.0",
            "vision.page_parse@1.0.0",
            "dom.assemble@1.0.0",
            "structure.repair@1.0.0",
            "vision.figure_parse@1.0.0",
            "table.normalize@1.0.0",
            "chunk.hybrid@1.0.0",
            "tag.skeleton@1.0.0",
            "index.prepare@1.0.0",
        ]
        assert png_run["checkpoint"]["vision_metrics"]["provider_calls"] == 1

        ret_png = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "IMG-OCR-CALL1-P1 双路独立冷源", "top_k": 5},
        )
        assert ret_png.status_code == 200
        assert any(ev["doc_uid"] == png_doc["doc_uid"] for ev in ret_png.json()["data"]["evidences"])

        # 2. 2 页 TIFF 以 application/octet-stream 上传 -> 自动路由 image-vision 且两页独立解析无缓存碰撞
        tiff_bytes = _build_multipage_tiff_bytes(page_count=2)
        resp_tiff = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "multipage_scan_blob",
                "content_base64": base64.b64encode(tiff_bytes).decode("ascii"),
                "mime_type": "application/octet-stream",
            },
        )
        assert resp_tiff.status_code == 200, resp_tiff.text
        tiff_doc = resp_tiff.json()["data"]
        tiff_run = client.get(f"/v1/runs/{tiff_doc['run_uid']}", headers=hdrs).json()["data"]
        assert tiff_run["checkpoint"]["pipeline_name"] == "image-vision"
        assert tiff_run["checkpoint"]["vision_metrics"]["vision_pages_total"] == 2
        assert tiff_run["checkpoint"]["vision_metrics"]["resolved_pages"] == 2
        assert tiff_run["checkpoint"]["vision_metrics"]["provider_calls"] == 2
        assert tiff_run["checkpoint"]["vision_metrics"]["cache_hits"] == 0

        tiff_dom = client.get(f"/v1/documents/{tiff_doc['doc_uid']}/dom", headers=hdrs).json()["data"]
        assert len(tiff_dom["tree"]["page_probes"]) == 2

        ret_tiff = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "IMG-OCR-CALL3-P2 位图视觉识别条款", "top_k": 5},
        )
        assert ret_tiff.status_code == 200
        assert any(ev["doc_uid"] == tiff_doc["doc_uid"] for ev in ret_tiff.json()["data"]["evidences"])


# ---------------------------------------------------------------------------
# Family 3: office_doc (.docx shell-scan image & .ppt with speaker NOTES)
# ---------------------------------------------------------------------------


def test_e2e_office_doc_family_docx_shell_scan_and_ppt_notes(isolated_db: Path) -> None:
    """验证 office_doc 族：壳套图 DOCX 触发视觉解析与传统 PPT 隔离演讲备注层 NOTES。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    ocr_calls: list[dict[str, Any]] = []

    def _mock_paddle(payload: dict[str, Any]) -> dict[str, Any]:
        ocr_calls.append(payload)
        return paddle_layout_response(
            [
                [
                    paddle_block("doc_title", "壳套图合同正文", [40, 40, 900, 120]),
                    paddle_block(
                        "text",
                        "所有外部供应商接口必须启用 HMAC 签名校验 DOCX-SHELL-OCR-5566。",
                        [40, 140, 900, 280],
                    ),
                ],
            ],
        )

    with TestClient(app) as client:
        app.state.vision_registry.register(PaddleOCRProvider(transport=_mock_paddle))
        hdrs = _headers("tenant-stage4-office", "kb-stage4-office")

        # 1. 壳套图 .docx -> office-document DAG -> vision.page_parse
        docx_bytes = build_docx_shell_scan_bytes(_make_png(b"stage4-docx-shell"))
        resp_docx = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "scanned_contract.docx",
                "content_base64": base64.b64encode(docx_bytes).decode("ascii"),
                "mime_type": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            },
        )
        assert resp_docx.status_code == 200, resp_docx.text
        docx_doc = resp_docx.json()["data"]
        docx_run = client.get(f"/v1/runs/{docx_doc['run_uid']}", headers=hdrs).json()["data"]
        assert docx_run["checkpoint"]["pipeline_name"] == "office-document"
        assert [t["op"] for t in docx_run["checkpoint"]["operator_traces"]] == [
            "office.decode@1.0.0",
            "page.probe@1.0.0",
            "vision.page_parse@1.0.0",
            "dom.assemble@1.0.0",
            "structure.repair@1.0.0",
            "vision.figure_parse@1.0.0",
            "table.normalize@1.0.0",
            "chunk.hybrid@1.0.0",
            "tag.skeleton@1.0.0",
            "index.prepare@1.0.0",
        ]
        assert len(ocr_calls) == 1
        assert docx_run["checkpoint"]["vision_metrics"]["resolved_pages"] == 1

        ret_docx = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "DOCX-SHELL-OCR-5566 HMAC 签名校验", "top_k": 5},
        )
        assert ret_docx.status_code == 200
        assert any(ev["doc_uid"] == docx_doc["doc_uid"] for ev in ret_docx.json()["data"]["evidences"])

        # 2. 传统二进制 .ppt（含演讲者备注 NOTES） -> office-document DAG
        ppt_bytes = build_legacy_ppt_bytes(
            slide_lines=[
                "平台可观测性演进路线",
                "全链路追踪采用 OpenTelemetry 协议实现毫秒级瓶颈定位 PPT-SLIDE-BODY-3344。",
            ],
            notes_lines=["内部汇报提示：PPT-SPEAKER-NOTE-ONLY-9090 仅供讲师口播参考。"],
        )
        resp_ppt = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "observability_roadmap.ppt",
                "content_base64": base64.b64encode(ppt_bytes).decode("ascii"),
                "mime_type": "application/vnd.ms-powerpoint",
            },
        )
        assert resp_ppt.status_code == 200, resp_ppt.text
        ppt_doc = resp_ppt.json()["data"]
        ppt_run = client.get(f"/v1/runs/{ppt_doc['run_uid']}", headers=hdrs).json()["data"]
        assert ppt_run["checkpoint"]["pipeline_name"] == "office-document"
        assert next(t["op"] for t in ppt_run["checkpoint"]["operator_traces"]) == "office.decode@1.0.0"

        ppt_dom_archive = client.get(f"/v1/documents/{ppt_doc['doc_uid']}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        ppt_nodes = _walk_tree_nodes(ppt_dom_archive["root_nodes"])
        notes_nodes = [n for n in ppt_nodes if n["layer"] == ContentLayer.NOTES.value]
        assert len(notes_nodes) >= 1
        assert any("PPT-SPEAKER-NOTE-ONLY-9090" in n["text"] for n in notes_nodes)

        ppt_chunks = client.get(f"/v1/documents/{ppt_doc['doc_uid']}/chunks", headers=hdrs).json()["data"]["records"]
        merged_ppt_chunks = "\n".join(c["chunk_text"] for c in ppt_chunks)
        assert "PPT-SPEAKER-NOTE-ONLY-9090" not in merged_ppt_chunks
        assert "PPT-SLIDE-BODY-3344" in merged_ppt_chunks

        ret_ppt = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "PPT-SLIDE-BODY-3344 OpenTelemetry 瓶颈定位", "top_k": 5},
        )
        assert ret_ppt.status_code == 200
        assert any(ev["doc_uid"] == ppt_doc["doc_uid"] for ev in ret_ppt.json()["data"]["evidences"])


# ---------------------------------------------------------------------------
# Family 4: spreadsheet (.xlsx / .xlsb / .csv -> spreadsheet-table DAG)
# ---------------------------------------------------------------------------


def test_e2e_spreadsheet_family_xlsx_xlsb_and_csv_dags(isolated_db: Path) -> None:
    """验证 spreadsheet 族：.xlsx、.xlsb 与 .csv 全部路由至 spreadsheet-table DAG 并可检索命中。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    expected_ops = [
        "sheet.decode@1.0.0",
        "page.probe@1.0.0",
        "dom.assemble@1.0.0",
        "vision.figure_parse@1.0.0",
        "table.normalize@1.0.0",
        "chunk.hybrid@1.0.0",
        "tag.skeleton@1.0.0",
        "index.prepare@1.0.0",
    ]

    with TestClient(app) as client:
        hdrs = _headers("tenant-stage4-sheet", "kb-stage4-sheet")

        cases: list[tuple[str, bytes, str, str]] = [
            (
                "cluster_sla.xlsx",
                build_xlsx_bytes(
                    [
                        ["子系统", "延迟目标"],
                        ["边缘网关XLSX", "XLSX-P99-65ms"],
                        ["", "XLSX-P95-30ms"],
                    ],
                    sheet_name="ClusterSLA",
                    merges=[(1, 0, 2, 1)],
                ),
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "XLSX-P99-65ms 边缘网关XLSX",
            ),
            (
                "quota_matrix.xlsb",
                build_xlsb_bytes(),
                "application/vnd.ms-excel.sheet.binary.macroenabled.12",
                "索引引擎 内存配额GB 1024 查询并发数",
            ),
            (
                "service_slo.csv",
                "服务名称,可用性目标,备注\nCSV计费核心,99.99%,CSV-SLO-TOKEN-8811\n".encode(),
                "text/csv",
                "CSV-SLO-TOKEN-8811 CSV计费核心",
            ),
        ]

        for filename, raw_bytes, mime_type, query in cases:
            resp = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdrs,
                json={
                    "title": filename,
                    "content_base64": base64.b64encode(raw_bytes).decode("ascii"),
                    "mime_type": mime_type,
                },
            )
            assert resp.status_code == 200, f"{filename}: {resp.text}"
            doc_data = resp.json()["data"]
            assert doc_data["ingest_status"] == DocumentIngestStatus.COMPLETED.value

            run_data = client.get(f"/v1/runs/{doc_data['run_uid']}", headers=hdrs).json()["data"]
            assert run_data["checkpoint"]["pipeline_name"] == "spreadsheet-table"
            assert [t["op"] for t in run_data["checkpoint"]["operator_traces"]] == expected_ops

            dom_archive = client.get(f"/v1/documents/{doc_data['doc_uid']}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
            flat_nodes = _walk_tree_nodes(dom_archive["root_nodes"])
            assert any(n["kind"] == "table" and n.get("table_grid") for n in flat_nodes)

            ret = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": query, "top_k": 5},
            )
            assert ret.status_code == 200
            assert any(ev["doc_uid"] == doc_data["doc_uid"] for ev in ret.json()["data"]["evidences"])


# ---------------------------------------------------------------------------
# Family 5: markup_text (.md & .html -> structured-text DAG)
# ---------------------------------------------------------------------------


def test_e2e_markup_text_family_markdown_and_html_dags(isolated_db: Path) -> None:
    """验证 markup_text 族：.md 与 .html 均路由至 structured-text DAG，生成 DOM 并召回命中。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    expected_ops = [
        "text.decode@1.0.0",
        "page.probe@1.0.0",
        "dom.assemble@1.0.0",
        "structure.repair@1.0.0",
        "table.normalize@1.0.0",
        "chunk.hybrid@1.0.0",
        "tag.skeleton@1.0.0",
        "index.prepare@1.0.0",
    ]

    with TestClient(app) as client:
        hdrs = _headers("tenant-stage4-text", "kb-stage4-text")

        # 1. Markdown
        md_content = "# 第1章 数据治理规范\n## 1.1 敏感字段脱敏\n生产日志落盘前必须对身份证号与访问令牌执行不可逆掩码处理 MD-MASK-2026。\n"
        resp_md = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "data_governance.md",
                "content": md_content,
                "mime_type": "text/markdown",
            },
        )
        assert resp_md.status_code == 200, resp_md.text
        md_doc = resp_md.json()["data"]
        md_run = client.get(f"/v1/runs/{md_doc['run_uid']}", headers=hdrs).json()["data"]
        assert md_run["checkpoint"]["pipeline_name"] == "structured-text"
        assert [t["op"] for t in md_run["checkpoint"]["operator_traces"]] == expected_ops

        md_dom = client.get(f"/v1/documents/{md_doc['doc_uid']}/dom", headers=hdrs).json()["data"]
        assert any(n["kind"] == "heading" for n in _walk_tree_nodes(md_dom["tree"]["root_nodes"]))

        ret_md = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "MD-MASK-2026 敏感字段脱敏 不可逆掩码", "top_k": 5},
        )
        assert ret_md.status_code == 200
        assert any(ev["doc_uid"] == md_doc["doc_uid"] for ev in ret_md.json()["data"]["evidences"])

        # 2. HTML
        html_content = (
            "<!doctype html><html><body>"
            "<h1>灾备演练手册</h1>"
            "<p>核心数据库每季度必须开展跨可用区主备切换演练 HTML-DRILL-4040。</p>"
            "<table><tr><th>指标</th><th>目标值</th></tr><tr><td>RTO</td><td>30秒</td></tr></table>"
            "</body></html>"
        )
        resp_html = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "dr_runbook.html",
                "content": html_content,
                "mime_type": "text/html",
            },
        )
        assert resp_html.status_code == 200, resp_html.text
        html_doc = resp_html.json()["data"]
        html_run = client.get(f"/v1/runs/{html_doc['run_uid']}", headers=hdrs).json()["data"]
        assert html_run["checkpoint"]["pipeline_name"] == "structured-text"
        assert [t["op"] for t in html_run["checkpoint"]["operator_traces"]] == expected_ops

        html_dom_archive = client.get(f"/v1/documents/{html_doc['doc_uid']}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        html_nodes = _walk_tree_nodes(html_dom_archive["root_nodes"])
        assert any(n["kind"] == "table" and n.get("table_grid") for n in html_nodes)

        ret_html = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "HTML-DRILL-4040 跨可用区主备切换演练", "top_k": 5},
        )
        assert ret_html.status_code == 200
        assert any(ev["doc_uid"] == html_doc["doc_uid"] for ev in ret_html.json()["data"]["evidences"])
