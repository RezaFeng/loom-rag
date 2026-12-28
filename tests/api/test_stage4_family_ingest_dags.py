# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 21:38:00
# @Author  : yangyuexiong
# @File    : test_stage4_family_ingest_dags.py
"""PR #4 API 端到端测试：五大输入族全链路入库 DAG（POST /v1/documents -> GET /v1/runs -> GET /dom -> POST /v1/retrieve）。"""

import base64
import io
import struct
import zipfile
import zlib
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import ContentLayer, DocumentIngestStatus, IngestRunStatus
from app.integrations.vision_spi import PaddleOCRProvider
from tests.fakes import decode_paddle_payload_page_count, paddle_block, paddle_layout_response
from tests.ingest_support import create_ingest_app

_MINIMAL_PNG_HEADER = (
    b"\x89PNG\r\n\x1a\n"
    b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde"
    b"\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0\x00\x00\x03\x01\x01\x00\x18\xdd\x8d\xb0"
    b"\x00\x00\x00\x00IEND\xaeB`\x82"
)


def _headers(tenant_id: str, kb_id: str) -> dict[str, str]:
    """构造多租户测试请求头。"""
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }


def _make_png(tag: bytes) -> bytes:
    """构造带唯一注释块的有效 PNG 二进制字节流，避免跨用例命中视觉缓存。"""
    chunk_data = b"tag\x00" + tag
    text_chunk = struct.pack(">I", len(chunk_data)) + b"tEXt" + chunk_data + struct.pack(">I", 0)
    return _MINIMAL_PNG_HEADER[:-12] + text_chunk + _MINIMAL_PNG_HEADER[-12:]


def _build_zip_bytes(entries: dict[str, bytes | str]) -> bytes:
    """将条目字典打包为标准 ZIP 字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            raw = content.encode("utf-8") if isinstance(content, str) else content
            archive.writestr(name, raw)
    return buf.getvalue()


def _pdf_hex_utf16be(text: str) -> bytes:
    """将 Unicode 文本编码为 PDF UTF-16BE 十六进制字面量。"""
    payload = b"\xfe\xff" + text.encode("utf-16-be")
    return b"<" + payload.hex().upper().encode("ascii") + b">"


def _build_mixed_binary_pdf_bytes(native_pages: list[list[str]], *, scan_pages: int = 1) -> bytes:
    """构造包含多页原生 UTF-16BE 文本与末尾扫描图像页的真实二进制 PDF。"""
    all_pages: list[list[str] | None] = [*native_pages, *([None] * scan_pages)]
    objects: list[bytes] = []
    page_obj_ids: list[int] = []
    next_id = 3
    page_specs: list[tuple[int, int, int | None, list[str] | None]] = []

    for page_lines in all_pages:
        page_id = next_id
        content_id = next_id + 1
        if page_lines is None:
            img_id: int | None = next_id + 2
            next_id += 3
        else:
            img_id = None
            next_id += 2
        page_obj_ids.append(page_id)
        page_specs.append((page_id, content_id, img_id, page_lines))

    kids_ref = " ".join(f"{pid} 0 R" for pid in page_obj_ids).encode("ascii")
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(b"<< /Type /Pages /Kids [ " + kids_ref + b" ] /Count " + str(len(all_pages)).encode("ascii") + b" >>")

    for idx, (_page_id, content_id, img_id, page_lines) in enumerate(page_specs, start=1):
        if page_lines is None:
            assert img_id is not None
            page_dict = (
                f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im{idx} {img_id} 0 R >> >> /Contents {content_id} 0 R >>"
            ).encode("ascii")
            objects.append(page_dict)
            content_stream = f"q 595 0 0 842 0 0 cm /Im{idx} Do Q\n".encode("ascii")
            objects.append(
                f"<< /Length {len(content_stream)} >>\nstream\n".encode("ascii") + content_stream + b"endstream",
            )
            img_payload = f"pdf-scan-p{idx}".encode("ascii") + b"\xff\x00\x00"
            objects.append(
                (
                    f"<< /Type /XObject /Subtype /Image /Width 1 /Height 1 /BitsPerComponent 8 /ColorSpace /DeviceRGB /Length {len(img_payload)} >>\nstream\n"
                ).encode("ascii")
                + img_payload
                + b"\nendstream",
            )
        else:
            page_dict = f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents {content_id} 0 R >>".encode("ascii")
            objects.append(page_dict)
            ops = [b"BT /F1 12 Tf 72 720 Td 0 Tr"]
            ops.extend(_pdf_hex_utf16be(line) + b" Tj" for line in page_lines)
            ops.append(b"ET\n")
            compressed = zlib.compress(b"\n".join(ops))
            objects.append(
                f"<< /Length {len(compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + compressed + b"\nendstream",
            )

    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0]
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out.extend(f"{obj_num} 0 obj\n".encode("ascii"))
        out.extend(body)
        out.extend(b"\nendobj\n")

    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii"),
    )
    return bytes(out)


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
    return _build_zip_bytes(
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


def _build_docx_shell_scan_bytes(image_bytes: bytes) -> bytes:
    """构造正文不足 30 字符且包含内嵌扫描图片的壳套图 DOCX。"""
    document_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:p><w:r><w:t>扫描件封皮</w:t></w:r></w:p>
      </w:body>
    </w:document>
    """
    return _build_zip_bytes(
        {
            "[Content_Types].xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Default Extension="png" ContentType="image/png"/>'
                "</Types>"
            ),
            "word/document.xml": document_xml,
            "word/media/scan.png": image_bytes,
        },
    )


def _build_ole2_compound(streams: dict[str, bytes]) -> bytes:
    """纯标准库构造合法 MS-CFB (OLE2 v3) 复合文档字节流。"""
    sector_size = 512
    endofchain = 0xFFFFFFFE
    freesect = 0xFFFFFFFF
    fatsect = 0xFFFFFFFD

    def _pad(data: bytes) -> bytes:
        rem = len(data) % sector_size
        return data if rem == 0 else data + b"\x00" * (sector_size - rem)

    data_sectors: list[bytes] = []
    fat_links: list[int] = []
    stream_meta: list[tuple[str, int, int]] = []

    for name, payload in streams.items():
        if not payload:
            stream_meta.append((name, endofchain, 0))
            continue
        padded = _pad(payload)
        start_sid = len(data_sectors)
        sec_count = len(padded) // sector_size
        for idx in range(sec_count):
            data_sectors.append(padded[idx * sector_size : (idx + 1) * sector_size])
            fat_links.append(start_sid + idx + 1 if idx + 1 < sec_count else endofchain)
        stream_meta.append((name, start_sid, len(payload)))

    def _dir_entry(name: str, obj_type: int, start_sid: int, size: int) -> bytes:
        utf16_name = (name + "\x00").encode("utf-16-le")
        entry = bytearray(128)
        entry[0:64] = utf16_name[:64].ljust(64, b"\x00")
        struct.pack_into("<H", entry, 0x40, min(len(utf16_name), 64))
        entry[0x42] = obj_type
        entry[0x43] = 1
        struct.pack_into("<III", entry, 0x44, freesect, freesect, freesect)
        struct.pack_into("<I", entry, 0x74, start_sid)
        struct.pack_into("<I", entry, 0x78, size)
        return bytes(entry)

    dir_entries = [_dir_entry("Root Entry", 5, endofchain, 0)]
    dir_entries.extend(_dir_entry(name, 2, sid, size) for name, sid, size in stream_meta)
    dir_raw = _pad(b"".join(dir_entries))
    first_dir_sid = len(data_sectors)
    dir_sec_count = len(dir_raw) // sector_size
    for idx in range(dir_sec_count):
        data_sectors.append(dir_raw[idx * sector_size : (idx + 1) * sector_size])
        fat_links.append(first_dir_sid + idx + 1 if idx + 1 < dir_sec_count else endofchain)

    fat_entries_per_sec = sector_size // 4
    num_fat_sectors = 1
    while (len(data_sectors) + num_fat_sectors) > num_fat_sectors * fat_entries_per_sec:
        num_fat_sectors += 1

    fat_sids: list[int] = []
    for _ in range(num_fat_sectors):
        sid = len(data_sectors)
        fat_sids.append(sid)
        fat_links.append(fatsect)
        data_sectors.append(b"")

    while len(fat_links) < num_fat_sectors * fat_entries_per_sec:
        fat_links.append(freesect)

    for idx, fat_sid in enumerate(fat_sids):
        chunk = fat_links[idx * fat_entries_per_sec : (idx + 1) * fat_entries_per_sec]
        data_sectors[fat_sid] = struct.pack(f"<{fat_entries_per_sec}I", *chunk)

    header = bytearray(sector_size)
    header[0:8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    struct.pack_into("<H", header, 0x18, 0x003E)
    struct.pack_into("<H", header, 0x1A, 0x0003)
    struct.pack_into("<H", header, 0x1C, 0xFFFE)
    struct.pack_into("<H", header, 0x1E, 9)
    struct.pack_into("<H", header, 0x20, 6)
    struct.pack_into("<I", header, 0x2C, num_fat_sectors)
    struct.pack_into("<I", header, 0x30, first_dir_sid)
    struct.pack_into("<I", header, 0x38, 4096)
    struct.pack_into("<I", header, 0x3C, endofchain)
    struct.pack_into("<I", header, 0x44, endofchain)

    difat = [freesect] * 109
    for idx, fat_sid in enumerate(fat_sids):
        difat[idx] = fat_sid
    struct.pack_into("<109I", header, 0x4C, *difat)
    return bytes(header) + b"".join(data_sectors)


def _ppt_rec(ver: int, inst: int, rec_type: int, payload: bytes) -> bytes:
    """打包单条 PowerPoint 二进制记录。"""
    ver_inst = ((inst & 0x0FFF) << 4) | (ver & 0x000F)
    return struct.pack("<HHI", ver_inst, rec_type, len(payload)) + payload


def _build_legacy_ppt_bytes(slide_lines: list[str], notes_lines: list[str]) -> bytes:
    """构造含 SlideContainer 与 NotesContainer 的传统 .ppt 二进制字节流。"""
    slide_atom = _ppt_rec(0x00, 0, 0x0FA0, "\r".join(slide_lines).encode("utf-16-le"))
    slide_container = _ppt_rec(0x0F, 0, 0x03EE, slide_atom)
    notes_atom = _ppt_rec(0x00, 0, 0x03F1, struct.pack("<II", 256, 0))
    notes_text_atom = _ppt_rec(0x00, 0, 0x0FA0, "\r".join(notes_lines).encode("utf-16-le"))
    notes_container = _ppt_rec(0x0F, 0, 0x03F0, notes_atom + notes_text_atom)
    return _build_ole2_compound({"PowerPoint Document": slide_container + notes_container})


def _build_xlsx_bytes() -> bytes:
    """构造含共享字符串与合并单元格的真实二进制 .xlsx 文件。"""
    workbook_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
              xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
      <sheets><sheet name="ClusterSLA" sheetId="1" r:id="rId1"/></sheets>
    </workbook>
    """
    rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
    </Relationships>
    """
    sst_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="5" uniqueCount="5">
      <si><t>子系统</t></si>
      <si><t>延迟目标</t></si>
      <si><t>边缘网关XLSX</t></si>
      <si><t>XLSX-P99-65ms</t></si>
      <si><t>XLSX-P95-30ms</t></si>
    </sst>
    """
    sheet1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
      <sheetData>
        <row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>
        <row r="2"><c r="A2" t="s"><v>2</v></c><c r="B2" t="s"><v>3</v></c></row>
        <row r="3"><c r="B3" t="s"><v>4</v></c></row>
      </sheetData>
      <mergeCells count="1"><mergeCell ref="A2:A3"/></mergeCells>
    </worksheet>
    """
    return _build_zip_bytes(
        {
            "xl/workbook.xml": workbook_xml,
            "xl/_rels/workbook.xml.rels": rels_xml,
            "xl/sharedStrings.xml": sst_xml,
            "xl/worksheets/sheet1.xml": sheet1_xml,
        },
    )


def _biff12_varint(value: int) -> bytes:
    """编码 BIFF12 7 位变长整数。"""
    out = bytearray()
    val = value
    while True:
        byte = val & 0x7F
        val >>= 7
        if val:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def _biff12_rec(rec_id: int, payload: bytes) -> bytes:
    """打包单条 BIFF12 记录。"""
    return _biff12_varint(rec_id) + _biff12_varint(len(payload)) + payload


def _biff12_wide_str(text: str) -> bytes:
    """编码 BIFF12 XLWideString。"""
    return struct.pack("<I", len(text)) + text.encode("utf-16-le")


def _build_xlsb_bytes() -> bytes:
    """构造含 BrtMergeCell 的真实二进制 .xlsb 文件。"""
    workbook_bin = _biff12_rec(
        0x009C,
        struct.pack("<II", 0, 1) + _biff12_wide_str("rId1") + _biff12_wide_str("配额表"),
    )
    rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/>
    </Relationships>
    """
    sst_items = ["服务模块", "指标", "限额", "XLSB检索节点", "内存GB", "并发线程"]
    shared_strings_bin = b"".join(_biff12_rec(0x0013, b"\x00" + _biff12_wide_str(item)) for item in sst_items)
    rk_128 = (128 << 2) | 0x02
    rk_512 = (512 << 2) | 0x02
    sheet1_bin = b"".join(
        [
            _biff12_rec(0x0000, struct.pack("<I", 0)),
            _biff12_rec(0x0007, struct.pack("<III", 0, 0, 0)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 1)),
            _biff12_rec(0x0007, struct.pack("<III", 2, 0, 2)),
            _biff12_rec(0x0000, struct.pack("<I", 1)),
            _biff12_rec(0x0007, struct.pack("<III", 0, 0, 3)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 4)),
            _biff12_rec(0x0002, struct.pack("<III", 2, 0, rk_128)),
            _biff12_rec(0x0000, struct.pack("<I", 2)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 5)),
            _biff12_rec(0x0002, struct.pack("<III", 2, 0, rk_512)),
            _biff12_rec(0x00B0, struct.pack("<IIII", 1, 2, 0, 0)),
        ],
    )
    return _build_zip_bytes(
        {
            "xl/workbook.bin": workbook_bin,
            "xl/_rels/workbook.bin.rels": rels_xml,
            "xl/sharedStrings.bin": shared_strings_bin,
            "xl/worksheets/sheet1.bin": sheet1_bin,
        },
    )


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
        mixed_pdf = _build_mixed_binary_pdf_bytes(
            native_pages=[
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
            ],
            scan_pages=1,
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
            "vision.resolve@1.0.0",
            "dom.assemble@1.0.0",
            "structure.repair@1.0.0",
            "chunk.hybrid@1.0.0",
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
            "vision.resolve@1.0.0",
            "dom.assemble@1.0.0",
            "structure.repair@1.0.0",
            "chunk.hybrid@1.0.0",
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

        # 1. 壳套图 .docx -> office-document DAG -> vision.resolve
        docx_bytes = _build_docx_shell_scan_bytes(_make_png(b"stage4-docx-shell"))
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
            "vision.resolve@1.0.0",
            "dom.assemble@1.0.0",
            "structure.repair@1.0.0",
            "chunk.hybrid@1.0.0",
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
        ppt_bytes = _build_legacy_ppt_bytes(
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
        "structure.repair@1.0.0",
        "chunk.hybrid@1.0.0",
        "index.prepare@1.0.0",
    ]

    with TestClient(app) as client:
        hdrs = _headers("tenant-stage4-sheet", "kb-stage4-sheet")

        cases: list[tuple[str, bytes, str, str]] = [
            (
                "cluster_sla.xlsx",
                _build_xlsx_bytes(),
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "XLSX-P99-65ms 边缘网关XLSX",
            ),
            (
                "quota_matrix.xlsb",
                _build_xlsb_bytes(),
                "application/vnd.ms-excel.sheet.binary.macroenabled.12",
                "XLSB检索节点 并发线程 512",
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
            assert any(n["kind"] == "table" and n.get("table_rows") for n in flat_nodes)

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
        "chunk.hybrid@1.0.0",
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
        assert any(n["kind"] == "table" and n.get("table_rows") for n in html_nodes)

        ret_html = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "HTML-DRILL-4040 跨可用区主备切换演练", "top_k": 5},
        )
        assert ret_html.status_code == 200
        assert any(ev["doc_uid"] == html_doc["doc_uid"] for ev in ret_html.json()["data"]["evidences"])
