# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:30:00
# @Author  : yangyuexiong
# @File    : test_codex_reaudit_fixes.py
"""Codex 复审 6 项核心缺陷的真实 API 与 Worker 端到端回归测试。"""

import asyncio
import base64
import io
import json
import re
import struct
import zipfile
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.core.config import BaseConfig
from app.core.enums import (
    BBoxPrecision,
    ContentLayer,
    DocumentIngestStatus,
    IngestRunStatus,
)
from app.db import session as db_session
from app.documents.decoders import DecodedPage
from app.documents.window_runner import WindowBudgetConfig, plan_page_windows
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionProviderError,
)
from app.models.document import KbIngestRun
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.tasks import ingest_tasks
from tests.fakes import (
    decode_paddle_payload_page_count,
    deterministic_unit_vector,
    paddle_block,
    paddle_layout_response,
)
from tests.ingest_support import MemoryIndices, OpenSearchTestClient, create_ingest_app

_MINIMAL_PNG_HEADER = (
    b"\x89PNG\r\n\x1a\n"
    b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde"
    b"\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0\x00\x00\x03\x01\x01\x00\x18\xdd\x8d\xb0"
    b"\x00\x00\x00\x00IEND\xaeB`\x82"
)


def _headers(
    tenant_id: str = "tenant-reaudit",
    kb_id: str = "kb-reaudit",
    authorized_kb_ids: str | None = None,
) -> dict[str, str]:
    """构造多租户测试请求头。"""
    headers = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        headers["X-Authorized-KB-IDs"] = authorized_kb_ids
    return headers


def _make_png(tag: bytes = b"v1") -> bytes:
    """构造带唯一尾部注释块的有效 PNG 字节流，避免跨测试命中同一 SHA-256 缓存。"""
    # 在 IEND 前插入自定义 tEXt 块，保持标准 PNG 魔数与结构完整。
    chunk_type = b"tEXt"
    chunk_data = b"tag\x00" + tag
    text_chunk = struct.pack(">I", len(chunk_data)) + chunk_type + chunk_data + struct.pack(">I", 0)
    return _MINIMAL_PNG_HEADER[:-12] + text_chunk + _MINIMAL_PNG_HEADER[-12:]


def _build_zip_bytes(entries: dict[str, bytes | str]) -> bytes:
    """将条目映射打包为标准 ZIP 字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            raw = content.encode("utf-8") if isinstance(content, str) else content
            archive.writestr(name, raw)
    return buf.getvalue()


def _build_scanned_pdf_bytes(page_count: int = 1, marker: bytes = b"scan-img") -> bytes:
    """构造零可见文本、仅含 /Subtype /Image 与 Do 绘制指令的真实二进制扫描 PDF。"""
    objects: list[bytes] = []
    # 1: Catalog, 2: Pages
    page_obj_ids = [3 + idx * 3 for idx in range(page_count)]
    kids_ref = " ".join(f"{pid} 0 R" for pid in page_obj_ids).encode("ascii")
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(b"<< /Type /Pages /Kids [ " + kids_ref + b" ] /Count " + str(page_count).encode("ascii") + b" >>")

    for idx in range(page_count):
        page_id = 3 + idx * 3
        content_id = page_id + 1
        img_id = page_id + 2
        del page_id
        page_dict = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im{idx + 1} {img_id} 0 R >> >> /Contents {content_id} 0 R >>"
        ).encode("ascii")
        objects.append(page_dict)
        content_stream = f"q 595 0 0 842 0 0 cm /Im{idx + 1} Do Q\n".encode("ascii")
        objects.append(
            f"<< /Length {len(content_stream)} >>\nstream\n".encode("ascii") + content_stream + b"endstream",
        )
        img_payload = marker + f"-p{idx + 1}".encode("ascii") + b"\xff\x00\x00"
        objects.append(
            f"<< /Type /XObject /Subtype /Image /Width 1 /Height 1 /BitsPerComponent 8 /ColorSpace /DeviceRGB /Length {len(img_payload)} >>\nstream\n".encode(
                "ascii",
            )
            + img_payload
            + b"\nendstream",
        )

    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0]
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out.extend(f"{obj_num} 0 obj\n".encode("ascii"))
        out.extend(body)
        out.extend(b"\nendobj\n")

    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii"),
    )
    return bytes(out)


def _build_docx_shell_scan_bytes(image_bytes: bytes) -> bytes:
    """构造正文不足 30 字符且包含 word/media/scan.png 的壳套图 DOCX。"""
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
    """纯标准库构建合法 MS-CFB (OLE2 v3, 512B 扇区) 复合文档字节流。"""
    sector_size = 512
    endofchain = 0xFFFFFFFE
    freesect = 0xFFFFFFFF
    fatsect = 0xFFFFFFFD

    def _pad_sector(data: bytes) -> bytes:
        rem = len(data) % sector_size
        return data if rem == 0 else data + b"\x00" * (sector_size - rem)

    # 先规划各流扇区
    data_sectors: list[bytes] = []
    fat_links: list[int] = []
    stream_meta: list[tuple[str, int, int]] = []

    for name, payload in streams.items():
        if not payload:
            stream_meta.append((name, endofchain, 0))
            continue
        padded = _pad_sector(payload)
        start_sid = len(data_sectors)
        sec_count = len(padded) // sector_size
        for idx in range(sec_count):
            data_sectors.append(padded[idx * sector_size : (idx + 1) * sector_size])
            fat_links.append(start_sid + idx + 1 if idx + 1 < sec_count else endofchain)
        stream_meta.append((name, start_sid, len(payload)))

    # 构造目录项（Root Entry + 各命名流），每个目录项 128 字节
    def _make_dir_entry(name: str, obj_type: int, start_sid: int, size: int) -> bytes:
        utf16_name = (name + "\x00").encode("utf-16-le")
        name_field = utf16_name[:64].ljust(64, b"\x00")
        name_len = min(len(utf16_name), 64)
        entry = bytearray(128)
        entry[0:64] = name_field
        struct.pack_into("<H", entry, 0x40, name_len)
        entry[0x42] = obj_type
        entry[0x43] = 1  # black
        struct.pack_into("<III", entry, 0x44, freesect, freesect, freesect)
        struct.pack_into("<I", entry, 0x74, start_sid)
        struct.pack_into("<I", entry, 0x78, size)
        return bytes(entry)

    dir_entries = [_make_dir_entry("Root Entry", 5, endofchain, 0)]
    for name, start_sid, size in stream_meta:
        dir_entries.append(_make_dir_entry(name, 2, start_sid, size))
    dir_raw = _pad_sector(b"".join(dir_entries))
    dir_sec_count = len(dir_raw) // sector_size
    first_dir_sid = len(data_sectors)
    for idx in range(dir_sec_count):
        data_sectors.append(dir_raw[idx * sector_size : (idx + 1) * sector_size])
        fat_links.append(first_dir_sid + idx + 1 if idx + 1 < dir_sec_count else endofchain)

    # 分配 FAT 扇区（每扇区 128 个 uint32 表项）
    fat_entries_per_sec = sector_size // 4
    num_fat_sectors = 1
    while (len(data_sectors) + num_fat_sectors) > num_fat_sectors * fat_entries_per_sec:
        num_fat_sectors += 1

    fat_sids: list[int] = []
    for _ in range(num_fat_sectors):
        sid = len(data_sectors)
        fat_sids.append(sid)
        fat_links.append(fatsect)
        data_sectors.append(b"")  # 占位，稍后回填

    while len(fat_links) < num_fat_sectors * fat_entries_per_sec:
        fat_links.append(freesect)

    for idx, fat_sid in enumerate(fat_sids):
        chunk = fat_links[idx * fat_entries_per_sec : (idx + 1) * fat_entries_per_sec]
        data_sectors[fat_sid] = struct.pack(f"<{fat_entries_per_sec}I", *chunk)

    # 构造 512 字节 OLE2 文件头
    header = bytearray(sector_size)
    header[0:8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    struct.pack_into("<H", header, 0x18, 0x003E)  # minor version
    struct.pack_into("<H", header, 0x1A, 0x0003)  # major version v3
    struct.pack_into("<H", header, 0x1C, 0xFFFE)  # little-endian BOM
    struct.pack_into("<H", header, 0x1E, 9)  # sector shift 512B
    struct.pack_into("<H", header, 0x20, 6)  # mini sector shift 64B
    struct.pack_into("<I", header, 0x2C, num_fat_sectors)
    struct.pack_into("<I", header, 0x30, first_dir_sid)
    struct.pack_into("<I", header, 0x38, 4096)  # mini stream cutoff
    struct.pack_into("<I", header, 0x3C, endofchain)  # first minifat
    struct.pack_into("<I", header, 0x40, 0)  # num minifat
    struct.pack_into("<I", header, 0x44, endofchain)  # first difat
    struct.pack_into("<I", header, 0x48, 0)  # num difat

    difat = [freesect] * 109
    for idx, fat_sid in enumerate(fat_sids):
        difat[idx] = fat_sid
    struct.pack_into("<109I", header, 0x4C, *difat)

    return bytes(header) + b"".join(data_sectors)


def _build_legacy_doc_bytes(
    text: str,
    *,
    encrypted: bool = False,
    pictures: bytes | None = None,
) -> bytes:
    """构造带合法 FIB + 1Table Clx Piece Table 的传统 Word (.doc) 二进制文件。"""
    csw = 14
    cslw = 22
    cb_rg_fc_lcb = 66
    fib_len = 0x20 + 2 + csw * 2 + 2 + cslw * 4 + 2 + cb_rg_fc_lcb * 8
    text_offset = ((fib_len + 15) // 16) * 16

    encoded_text = text.encode("utf-16-le")
    char_count = len(text)
    plc_pcd = struct.pack("<II", 0, char_count) + struct.pack("<HIH", 0, text_offset, 0)
    clx = b"\x02" + struct.pack("<I", len(plc_pcd)) + plc_pcd

    word_doc = bytearray(text_offset)
    struct.pack_into("<H", word_doc, 0x00, 0xA5EC)  # wIdent
    struct.pack_into("<H", word_doc, 0x02, 0x00C1)  # nFib
    flags = 0x0200 | (0x0100 if encrypted else 0)  # fWhichTblStm=1Table, fEncrypted
    struct.pack_into("<H", word_doc, 0x0A, flags)
    struct.pack_into("<I", word_doc, 0x18, text_offset)  # fcMin

    pos = 0x20
    struct.pack_into("<H", word_doc, pos, csw)
    pos += 2 + csw * 2
    struct.pack_into("<H", word_doc, pos, cslw)
    lw_start = pos + 2
    struct.pack_into("<I", word_doc, lw_start + 12, char_count)  # ccpText
    pos = lw_start + cslw * 4
    struct.pack_into("<H", word_doc, pos, cb_rg_fc_lcb)
    fc_lcb_start = pos + 2
    struct.pack_into("<II", word_doc, fc_lcb_start + 33 * 8, 0, len(clx))  # fcClx, lcbClx

    word_doc.extend(encoded_text)
    streams: dict[str, bytes] = {
        "WordDocument": bytes(word_doc),
        "1Table": clx,
    }
    if pictures is not None:
        streams["Pictures"] = pictures
    return _build_ole2_compound(streams)


def _biff8_rec(rec_id: int, payload: bytes) -> bytes:
    """打包单条 BIFF8 记录。"""
    return struct.pack("<HH", rec_id, len(payload)) + payload


def _biff8_xl_string(text: str, *, short_len: bool = False) -> bytes:
    """编码 UTF-16LE 的 BIFF8 XLUnicodeString。"""
    encoded = text.encode("utf-16-le")
    if short_len:
        return struct.pack("<BB", len(text), 0x01) + encoded
    return struct.pack("<HB", len(text), 0x01) + encoded


def _build_legacy_xls_bytes(*, encrypted: bool = False) -> bytes:
    """构造含 BOUNDSHEET/SST/LABELSST/RK/MERGECELLS 的真实 BIFF8 (.xls) 工作簿。"""
    sst_strings = [
        "子系统名称",
        "指标项",
        "阈值",
        "缓存网关",
        "P99延迟毫秒",
        "吞吐量QPS",
    ]
    sst_payload = bytearray(struct.pack("<II", len(sst_strings), len(sst_strings)))
    for s in sst_strings:
        sst_payload.extend(_biff8_xl_string(s, short_len=False))

    # 构造工作表流：含合并单元格 (r1=1, r2=2, c1=0, c2=0) 与 RK 数值
    rk_120 = (120 << 2) | 0x02
    rk_4500 = (4500 << 2) | 0x02
    sheet_stream = b"".join(
        [
            _biff8_rec(0x0809, struct.pack("<HH", 0x0600, 0x0010) + b"\x00" * 12),
            # Row 0 header
            _biff8_rec(0x00FD, struct.pack("<HHHI", 0, 0, 0, 0)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 0, 1, 0, 1)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 0, 2, 0, 2)),
            # Row 1: 缓存网关 | P99延迟毫秒 | 120
            _biff8_rec(0x00FD, struct.pack("<HHHI", 1, 0, 0, 3)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 1, 1, 0, 4)),
            _biff8_rec(0x027E, struct.pack("<HHHI", 1, 2, 0, rk_120)),
            # Row 2: (merged A2:A3) | 吞吐量QPS | 4500
            _biff8_rec(0x00FD, struct.pack("<HHHI", 2, 1, 0, 5)),
            _biff8_rec(0x027E, struct.pack("<HHHI", 2, 2, 0, rk_4500)),
            # MERGECELLS: 1 range (r1=1, r2=2, c1=0, c2=0)
            _biff8_rec(0x00E5, struct.pack("<HHHHH", 1, 1, 2, 0, 0)),
            _biff8_rec(0x000A, b""),
        ],
    )

    sheet_name_bytes = _biff8_xl_string("性能基线表", short_len=True)
    bof_global = _biff8_rec(0x0809, struct.pack("<HH", 0x0600, 0x0005) + b"\x00" * 12)
    filepass_rec = _biff8_rec(0x002F, b"\x01\x00" + b"\x00" * 16) if encrypted else b""
    codepage_rec = _biff8_rec(0x0042, struct.pack("<H", 65001))
    placeholder_boundsheet = _biff8_rec(0x0085, struct.pack("<IBB", 0, 0, 0) + sheet_name_bytes)
    sst_rec = _biff8_rec(0x00FC, bytes(sst_payload))
    eof_global = _biff8_rec(0x000A, b"")

    sheet_offset = len(bof_global) + len(filepass_rec) + len(codepage_rec) + len(placeholder_boundsheet) + len(sst_rec) + len(eof_global)
    boundsheet_rec = _biff8_rec(0x0085, struct.pack("<IBB", sheet_offset, 0, 0) + sheet_name_bytes)
    workbook_stream = bof_global + filepass_rec + codepage_rec + boundsheet_rec + sst_rec + eof_global + sheet_stream
    return _build_ole2_compound({"Workbook": workbook_stream})


def _ppt_rec(ver: int, inst: int, rec_type: int, payload: bytes) -> bytes:
    """打包单条 PowerPoint 二进制记录。"""
    ver_inst = ((inst & 0x0FFF) << 4) | (ver & 0x000F)
    return struct.pack("<HHI", ver_inst, rec_type, len(payload)) + payload


def _build_legacy_ppt_bytes(
    slide_lines: list[str],
    notes_lines: list[str],
    *,
    encrypted: bool = False,
    pictures: bytes | None = None,
) -> bytes:
    """构造含 SlideContainer + NotesContainer (TextCharsAtom) 的传统 PowerPoint (.ppt) 二进制文件。"""
    parts: list[bytes] = []
    if encrypted:
        parts.append(_ppt_rec(0x0F, 0, 0x2F14, b"\x00" * 16))
    if slide_lines:
        slide_text_payload = "\r".join(slide_lines).encode("utf-16-le")
        slide_atom = _ppt_rec(0x00, 0, 0x0FA0, slide_text_payload)
        parts.append(_ppt_rec(0x0F, 0, 0x03EE, slide_atom))
    if notes_lines:
        notes_atom = _ppt_rec(0x00, 0, 0x03F1, struct.pack("<II", 256, 0))
        notes_text_atom = _ppt_rec(0x00, 0, 0x0FA0, "\r".join(notes_lines).encode("utf-16-le"))
        parts.append(_ppt_rec(0x0F, 0, 0x03F0, notes_atom + notes_text_atom))
    if not parts:
        parts.append(_ppt_rec(0x0F, 0, 0x03EE, b""))

    streams: dict[str, bytes] = {"PowerPoint Document": b"".join(parts)}
    if pictures is not None:
        streams["Pictures"] = pictures
    return _build_ole2_compound(streams)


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
    """编码 BIFF12 XLWideString（4 字节字符数 + UTF-16LE）。"""
    return struct.pack("<I", len(text)) + text.encode("utf-16-le")


def _build_xlsb_bytes() -> bytes:
    """构造含 workbook.bin/sharedStrings.bin/sheet1.bin + BrtMergeCell 的真实二进制 .xlsb 文件。"""
    workbook_bin = _biff12_rec(
        0x009C,
        struct.pack("<II", 0, 1) + _biff12_wide_str("rId1") + _biff12_wide_str("容器配额矩阵"),
    )
    rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/>
    </Relationships>
    """
    sst_items = ["服务组件", "指标名称", "目标上限", "索引引擎", "内存配额GB", "查询并发数"]
    shared_strings_bin = b"".join(_biff12_rec(0x0013, b"\x00" + _biff12_wide_str(text)) for text in sst_items)

    rk_64 = (64 << 2) | 0x02
    rk_1024 = (1024 << 2) | 0x02
    sheet1_bin = b"".join(
        [
            # Row 0 header
            _biff12_rec(0x0000, struct.pack("<I", 0)),
            _biff12_rec(0x0007, struct.pack("<III", 0, 0, 0)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 1)),
            _biff12_rec(0x0007, struct.pack("<III", 2, 0, 2)),
            # Row 1: 索引引擎 | 内存配额GB | 64
            _biff12_rec(0x0000, struct.pack("<I", 1)),
            _biff12_rec(0x0007, struct.pack("<III", 0, 0, 3)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 4)),
            _biff12_rec(0x0002, struct.pack("<III", 2, 0, rk_64)),
            # Row 2: (merged A2:A3) | 查询并发数 | 1024
            _biff12_rec(0x0000, struct.pack("<I", 2)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 5)),
            _biff12_rec(0x0002, struct.pack("<III", 2, 0, rk_1024)),
            # BrtMergeCell (0x00B0): r1=1, r2=2, c1=0, c2=0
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
    """深度优先展平 DOM 字典节点树，便于断言节点类型、层级与表格内容。"""
    collected: list[dict[str, Any]] = []
    for node in nodes:
        collected.append(node)
        children = node.get("children")
        if isinstance(children, list) and children:
            collected.extend(_walk_tree_nodes(children))
    return collected


class _SpyRustFSClient:
    """包装真实 RustFSClient 以精确统计 get_object 与 get_object_range 调用次数及读取字节数。"""

    def __init__(self, inner: RustFSClient) -> None:
        self._inner = inner
        self.bucket_raw = inner.bucket_raw
        self.bucket_docpack = inner.bucket_docpack
        self.bucket_parquet = inner.bucket_parquet
        self.get_object_calls = 0
        self.get_object_range_calls = 0
        self.range_bytes_read = 0
        self.range_windows: list[tuple[int | None, int | None, int]] = []

    def reset_counters(self) -> None:
        """清空调用统计计数器。"""
        self.get_object_calls = 0
        self.get_object_range_calls = 0
        self.range_bytes_read = 0
        self.range_windows.clear()

    async def put_object(
        self,
        bucket: str,
        key: str,
        body: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """透传对象写入。"""
        return await self._inner.put_object(
            bucket=bucket,
            key=key,
            body=body,
            content_type=content_type,
            metadata=metadata,
        )

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        """透传对象元信息查询。"""
        return await self._inner.head_object(bucket, key)

    async def get_object(self, bucket: str, key: str) -> bytes:
        """记录整对象读取调用次数。"""
        self.get_object_calls += 1
        return await self._inner.get_object(bucket, key)

    async def get_object_range(
        self,
        bucket: str,
        key: str,
        start: int | None = None,
        end: int | None = None,
    ) -> bytes:
        """记录 Range 分段读取调用次数与累计传输字节数。"""
        self.get_object_range_calls += 1
        data = await self._inner.get_object_range(bucket, key, start=start, end=end)
        self.range_bytes_read += len(data)
        self.range_windows.append((start, end, len(data)))
        return data

    async def close(self) -> None:
        """透传连接关闭。"""
        await self._inner.close()


class _FakeAsyncOpenSearchClient(OpenSearchTestClient):
    """状态化内存 AsyncOpenSearch 模拟客户端，完整支持 bulk 与 OpenSearch 3.x search DSL。"""

    def __init__(self) -> None:
        self.indices = MemoryIndices()
        self.bulk_calls = 0
        self.search_calls = 0
        self.recorded_queries: list[tuple[str, dict[str, Any]]] = []

    async def ping(self) -> bool:
        """模拟集群连通性探测。"""
        return True

    async def close(self) -> None:
        """模拟异步客户端关闭。"""
        return None

    async def bulk(self, *, body: list[dict[str, Any]] | str, refresh: bool | str = False) -> dict[str, Any]:
        """执行批量写入与删除，返回标准 OpenSearch bulk items 响应。"""
        del refresh
        self.bulk_calls += 1
        items: list[dict[str, Any]] = []
        if not isinstance(body, list):
            return {"errors": False, "items": items}

        idx = 0
        while idx < len(body):
            action_obj = body[idx]
            idx += 1
            if not isinstance(action_obj, dict) or not action_obj:
                continue
            action_name, meta = next(iter(action_obj.items()))
            index_name = str(meta.get("_index") or "")
            doc_id = str(meta.get("_id") or "")
            bucket = self.indices.setdefault(index_name, {})

            if action_name == "index":
                source_doc = body[idx] if idx < len(body) else {}
                idx += 1
                bucket[doc_id] = dict(source_doc)
                items.append({"index": {"_index": index_name, "_id": doc_id, "status": 201}})
            elif action_name == "delete":
                existed = bucket.pop(doc_id, None) is not None
                items.append({"delete": {"_index": index_name, "_id": doc_id, "status": 200 if existed else 404}})

        return {"errors": False, "items": items}

    @staticmethod
    def _tokenize(text: str) -> set[str]:
        """切分中英文检索词元用于内存相关性评分。"""
        tokens: set[str] = set()
        for match in re.finditer(r"[A-Za-z0-9_./-]+", text.lower()):
            tokens.add(match.group(0))
        for match in re.finditer(r"[\u4e00-\u9fff]+", text):
            run = match.group(0)
            tokens.update(run)
            if len(run) >= 2:
                tokens.update(run[i : i + 2] for i in range(len(run) - 1))
        return tokens

    @staticmethod
    def _field_values(doc: dict[str, Any], field_name: str) -> list[str]:
        """提取文档字段的字符串值列表。"""
        base_field = field_name.split("^", 1)[0]
        raw = doc.get(base_field)
        if raw is None:
            return []
        if isinstance(raw, list):
            return [str(v) for v in raw]
        return [str(raw)]

    def _score_clause(self, doc: dict[str, Any], clause: dict[str, Any]) -> float:
        """按 OpenSearch DSL 子句计算单篇文档匹配得分（0 表示未命中）。"""
        if "knn" in clause:
            field_name, knn_spec = next(iter(clause["knn"].items()))
            flt = knn_spec.get("filter")
            if isinstance(flt, dict) and self._score_clause(doc, flt) <= 0.0:
                return 0.0
            q_vec = knn_spec.get("vector")
            d_vec = doc.get(field_name)
            boost = float(knn_spec.get("boost", 1.0))
            if isinstance(q_vec, list) and isinstance(d_vec, list) and len(q_vec) == len(d_vec):
                dot = sum(float(x) * float(y) for x, y in zip(q_vec, d_vec, strict=False))
                na = sum(float(x) * float(x) for x in q_vec) ** 0.5
                nb = sum(float(y) * float(y) for y in d_vec) ** 0.5
                sim = dot / (na * nb) if na > 0 and nb > 0 else 0.0
                return sim * boost if sim > 0.12 else 0.0
            return 0.0

        if "term" in clause:
            field_name, expected = next(iter(clause["term"].items()))
            if isinstance(expected, dict):
                expected_val = str(expected.get("value"))
                boost = float(expected.get("boost", 1.0))
            else:
                expected_val = str(expected)
                boost = 1.0
            values = self._field_values(doc, field_name)
            return boost if any(v == expected_val for v in values) else 0.0

        if "terms" in clause:
            field_name, expected_list = next(iter(clause["terms"].items()))
            expected_set = {str(item) for item in expected_list} if isinstance(expected_list, list) else {str(expected_list)}
            values = self._field_values(doc, field_name)
            return 1.0 if any(v in expected_set for v in values) else 0.0

        if "wildcard" in clause:
            field_name, pattern = next(iter(clause["wildcard"].items()))
            regex = "^" + re.escape(str(pattern)).replace(r"\*", ".*") + "$"
            values = self._field_values(doc, field_name)
            return 1.0 if any(re.match(regex, v) for v in values) else 0.0

        if "match_phrase" in clause:
            field_name, phrase = next(iter(clause["match_phrase"].items()))
            if isinstance(phrase, dict):
                phrase_str = str(phrase.get("query") or "").lower()
                boost = float(phrase.get("boost", 1.5))
            else:
                phrase_str = str(phrase).lower()
                boost = 1.5
            values = self._field_values(doc, field_name)
            return boost if phrase_str and any(phrase_str in v.lower() for v in values) else 0.0

        if "multi_match" in clause:
            mm = clause["multi_match"]
            query_str = str(mm.get("query") or "")
            fields = list(mm.get("fields") or ["chunk_text"])
            boost = float(mm.get("boost", 1.0))
            q_tokens = self._tokenize(query_str)
            if not q_tokens:
                return 0.0
            best = 0.0
            for f_spec in fields:
                f_parts = f_spec.split("^", 1)
                f_boost = float(f_parts[1]) if len(f_parts) == 2 else 1.0
                text_val = " ".join(self._field_values(doc, f_parts[0]))
                if not text_val:
                    continue
                d_tokens = self._tokenize(text_val)
                overlap = len(q_tokens & d_tokens)
                if overlap > 0:
                    ratio = overlap / len(q_tokens)
                    best = max(best, ratio * f_boost * boost)
            return best

        if "bool" in clause:
            sub = clause["bool"]
            boost = float(sub.get("boost", 1.0))
            for flt in sub.get("filter", []):
                if self._score_clause(doc, flt) <= 0.0:
                    return 0.0
            for mn in sub.get("must_not", []):
                if self._score_clause(doc, mn) > 0.0:
                    return 0.0
            total = 0.0
            for must_c in sub.get("must", []):
                sc = self._score_clause(doc, must_c)
                if sc <= 0.0:
                    return 0.0
                total += sc
            should_list = sub.get("should", [])
            if should_list:
                matched_should = 0
                should_score = 0.0
                for sh_c in should_list:
                    sc = self._score_clause(doc, sh_c)
                    if sc > 0.0:
                        matched_should += 1
                        should_score += sc
                min_match = int(sub.get("minimum_should_match", 1 if not sub.get("must") else 0))
                if matched_should < min_match:
                    return 0.0
                total += should_score
            return (total if total > 0.0 else 1.0) * boost

        return 0.0

    async def search(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        """执行 OpenSearch 3.x DSL 查询并返回按得分降序排列的 hits 结构。"""
        self.search_calls += 1
        self.recorded_queries.append((index, body))
        size = int(body.get("size", 10))
        query = body.get("query", {})
        bucket = self.indices.get(index, {})

        scored_hits: list[tuple[float, str, dict[str, Any]]] = []
        for doc_id, source in bucket.items():
            score = self._score_clause(source, query)
            if score > 0.0:
                scored_hits.append((round(score, 6), doc_id, source))

        scored_hits.sort(key=lambda item: (-item[0], item[1]))
        top_hits = [
            {
                "_index": index,
                "_id": doc_id,
                "_score": score,
                "_source": dict(source),
            }
            for score, doc_id, source in scored_hits[:size]
        ]
        return {
            "hits": {
                "total": {"value": len(scored_hits)},
                "hits": top_hits,
            },
        }


# ---------------------------------------------------------------------------
# Finding #1 & #2: Live Vision E2E (Sync API + Async Worker + Qwen Degradation)
# ---------------------------------------------------------------------------


def test_live_vision_e2e_png_scanned_pdf_docx_shell_and_async_worker(isolated_db: Path) -> None:
    """验证 PNG、纯扫描 PDF、壳套图 DOCX 与异步 Worker 路径真实触发 VisionProvider 并入库召回。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    paddle_calls: list[dict[str, Any]] = []

    def _mock_paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
        paddle_calls.append(payload)
        call_no = len(paddle_calls)
        page_count = decode_paddle_payload_page_count(payload)
        return paddle_layout_response(
            [
                [
                    paddle_block("doc_title", f"第一章 视觉识别安全规范（批次{call_no}）", [40, 40, 900, 120]),
                    paddle_block("paragraph_title", f"第{call_no}.1条 密钥隔离要求", [40, 140, 900, 200]),
                    paddle_block("text", "核心凭证密钥必须在硬件安全模块中隔离保存并定期审计。", [40, 220, 900, 320]),
                    paddle_block(
                        "table",
                        (
                            "<table><tr><th>模块名称</th><th>安全等级</th><th>审计周期</th></tr>"
                            f"<tr><td>HSM-Node-{call_no}</td><td>FIPS-Level3</td><td>90天</td></tr></table>"
                        ),
                        [40, 340, 900, 520],
                    ),
                ]
                for _ in range(page_count)
            ],
        )

    with TestClient(app) as client:
        app.state.vision_registry.register(PaddleOCRProvider(transport=_mock_paddle_transport))
        hdrs = _headers("tenant-vis-e2e", "kb-vis-e2e")

        # (a) 真实 PNG 图像经 POST /v1/documents -> compiled ingest DAG -> VisionProvider -> UnifiedDOM -> Retrieve
        png_bytes = _make_png(b"png-case")
        resp_png = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "scan_spec_page.png",
                "content_base64": base64.b64encode(png_bytes).decode("ascii"),
                "mime_type": "image/png",
            },
        )
        assert resp_png.status_code == 200, resp_png.text
        png_data = resp_png.json()["data"]
        assert png_data["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert png_data["chunk_count"] >= 2
        assert len(paddle_calls) == 1

        dom_png_full = client.get(
            f"/v1/documents/{png_data['doc_uid']}/docpack?entry=dom.json",
            headers=hdrs,
        ).json()["data"]["content"]
        nodes_png = _walk_tree_nodes(dom_png_full["root_nodes"])
        assert any(n["kind"] == "heading" and "视觉识别安全规范（批次1）" in n["title"] for n in nodes_png)
        assert any(n["kind"] == "table" and n["table_rows"] and "HSM-Node-1" in str(n["table_rows"]) for n in nodes_png)

        chunks_png = client.get(f"/v1/documents/{png_data['doc_uid']}/chunks", headers=hdrs).json()["data"]["records"]
        assert any("硬件安全模块中隔离保存" in c["chunk_text"] for c in chunks_png)
        assert any("FIPS-Level3" in c["chunk_text"] for c in chunks_png)

        ret_png = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "HSM-Node-1 硬件安全模块 隔离保存", "top_k": 5},
        )
        assert ret_png.status_code == 200
        assert any(ev["doc_uid"] == png_data["doc_uid"] for ev in ret_png.json()["data"]["evidences"])

        # (b) 真实二进制纯扫描 PDF（0 可见文本 + /Subtype /Image）
        scanned_pdf = _build_scanned_pdf_bytes(page_count=1, marker=b"scanned-pdf-case")
        resp_pdf = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "scanned_policy.pdf",
                "content_base64": base64.b64encode(scanned_pdf).decode("ascii"),
                "mime_type": "application/pdf",
            },
        )
        assert resp_pdf.status_code == 200, resp_pdf.text
        pdf_data = resp_pdf.json()["data"]
        assert pdf_data["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert len(paddle_calls) == 2

        dom_pdf = client.get(f"/v1/documents/{pdf_data['doc_uid']}/dom", headers=hdrs).json()["data"]
        nodes_pdf = _walk_tree_nodes(dom_pdf["tree"]["root_nodes"])
        assert any(n["kind"] == "heading" and "视觉识别安全规范（批次2）" in n["title"] for n in nodes_pdf)

        ret_pdf = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "HSM-Node-2 视觉识别安全规范", "top_k": 5},
        )
        assert ret_pdf.status_code == 200
        assert any(ev["doc_uid"] == pdf_data["doc_uid"] for ev in ret_pdf.json()["data"]["evidences"])

        # (c) < 30 字符 DOCX 壳套图（word/media/scan.png）
        docx_shell = _build_docx_shell_scan_bytes(_make_png(b"docx-shell-case"))
        resp_docx = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "shell_scan.docx",
                "content_base64": base64.b64encode(docx_shell).decode("ascii"),
                "mime_type": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            },
        )
        assert resp_docx.status_code == 200, resp_docx.text
        docx_data = resp_docx.json()["data"]
        assert docx_data["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert len(paddle_calls) == 3

        ret_docx = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "HSM-Node-3 硬件安全模块", "top_k": 5},
        )
        assert ret_docx.status_code == 200
        assert any(ev["doc_uid"] == docx_data["doc_uid"] for ev in ret_docx.json()["data"]["evidences"])

        # (d) 异步模式 wait_timeout_ms=0 -> 202 -> execute_ingest_job(..., vision_registry=...)
        async_png = _make_png(b"async-worker-case")
        resp_async = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "async_scan.png",
                "content_base64": base64.b64encode(async_png).decode("ascii"),
                "mime_type": "image/png",
            },
        )
        assert resp_async.status_code == 202, resp_async.text
        async_data = resp_async.json()["data"]
        assert async_data["ingest_status"] == DocumentIngestStatus.QUEUED.value
        assert len(paddle_calls) == 3

        job_result = asyncio.run(
            ingest_tasks.execute_ingest_job(
                "tenant-vis-e2e",
                "kb-vis-e2e",
                async_data["doc_uid"],
                async_data["run_uid"],
                storage_client=app.state.rustfs_client,
                vision_registry=app.state.vision_registry,
                opensearch_gateway=app.state.opensearch_gateway,
                model_gateway=app.state.model_gateway,
            ),
        )
        assert job_result["status"] == "completed"
        assert job_result["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert len(paddle_calls) == 4

        ret_async = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "HSM-Node-4 视觉识别安全规范", "top_k": 5},
        )
        assert ret_async.status_code == 200
        assert any(ev["doc_uid"] == async_data["doc_uid"] for ev in ret_async.json()["data"]["evidences"])


def test_live_vision_qwen_ngram_loop_degradation_and_page_anchor_precision(isolated_db: Path) -> None:
    """验证 PaddleOCR 失败回退至 Qwen VLM 且触发 N-gram 重复熔断后，入库降级并锁定 PrecPageAnchor。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    paddle_attempts = 0
    qwen_attempts = 0

    def _failing_paddle(_payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal paddle_attempts
        paddle_attempts += 1
        raise VisionProviderError("simulated paddle timeout")

    def _looping_qwen(payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal qwen_attempts
        qwen_attempts += 1
        assert payload["temperature"] == 0.0
        assert payload["repetition_penalty"] == 1.02
        return {
            "choices": [
                {
                    "message": {
                        "content": (
                            "# 第一章 审计留存兜底规范\n第2.1条 安全操作日志的冷热分层留存周期不得少于一百八十天。\n"
                            + "系统合规审查记录重复输出循环告警片段 " * 8
                        ),
                    },
                },
            ],
        }

    with TestClient(app) as client:
        app.state.vision_registry.register(PaddleOCRProvider(transport=_failing_paddle))
        app.state.vision_registry.register(QwenVlmFallbackProvider(transport=_looping_qwen))
        hdrs = _headers("tenant-vis-qwen", "kb-vis-qwen")

        resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "qwen_loop_scan.png",
                "content_base64": base64.b64encode(_make_png(b"qwen-loop")).decode("ascii"),
                "mime_type": "image/png",
            },
        )
        assert resp.status_code == 200, resp.text
        submit_data = resp.json()["data"]
        assert paddle_attempts == 1
        assert qwen_attempts == 1
        assert submit_data["ingest_status"] == DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value

        detail = client.get(f"/v1/documents/{submit_data['doc_uid']}", headers=hdrs).json()["data"]
        assert detail["ingest_status"] == DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value

        run_info = client.get(f"/v1/runs/{submit_data['run_uid']}", headers=hdrs).json()["data"]
        assert run_info["run_status"] == IngestRunStatus.SUCCEEDED.value
        assert run_info["outcome"] == "DEGRADED"

        dom_data = client.get(f"/v1/documents/{submit_data['doc_uid']}/dom", headers=hdrs).json()["data"]
        assert any(w.get("code") == "VISION_DEGRADED" for w in dom_data["warnings"])

        chunks_data = client.get(f"/v1/documents/{submit_data['doc_uid']}/chunks", headers=hdrs).json()["data"]["records"]
        assert chunks_data
        for chunk in chunks_data:
            assert chunk["prov_boxes"][0]["precision"] == BBoxPrecision.PAGE_ANCHOR.value
            assert chunk["chunk_text"].count("系统合规审查记录重复输出循环告警片段") <= 1

        docpack_chunks_resp = client.get(
            f"/v1/documents/{submit_data['doc_uid']}/docpack?entry=chunks.json",
            headers=hdrs,
        )
        assert docpack_chunks_resp.status_code == 200
        docpack_chunks = docpack_chunks_resp.json()["data"]["content"]
        assert docpack_chunks
        assert all(c["prov_boxes"][0]["precision"] == BBoxPrecision.PAGE_ANCHOR.value for c in docpack_chunks)

        ret = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "安全操作日志 留存周期 一百八十天", "top_k": 5},
        )
        assert ret.status_code == 200
        assert any(ev["doc_uid"] == submit_data["doc_uid"] for ev in ret.json()["data"]["evidences"])


# ---------------------------------------------------------------------------
# Finding #3: Explicit Indexed ZIP64 DocPack + Range Random-Access Reader
# ---------------------------------------------------------------------------


def test_indexed_zip64_docpack_and_range_random_access_api(isolated_db: Path) -> None:
    """验证显式 Indexed ZIP64 归档结构、逐条目自适应压缩及 HTTP Range 随机读取（零 get_object）。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))

    # 构造足够丰富的多章节+表格正文，使 ZIP 归档体积明显大于 4096B 尾部探针窗口
    sections = ["# 第1章 企业归档规范总则\n\n本章节定义企业文档归档与随机读取协议规范。"]
    sections.extend(
        f"## 1.{idx} 归档条目规范节 {idx}\n\n"
        f"第{idx}条 归档批次编号 ARCHIVE-BATCH-{idx:03d} 必须校验 SHA-256 摘要并记录条目偏移量，"
        f"随机读取客户端需通过字节区间切片按需提取目标内容，避免产生整包下载带宽放大。"
        f"校验标记 REF-SEG-{idx:03d}-ALPHA-{idx * 17:04d}。\n"
        for idx in range(1, 36)
    )
    sections.append(
        "## 1.26 归档压缩策略表\n\n"
        "| 条目名称 | 压缩方式 | 用途说明 |\n"
        "| --- | --- | --- |\n"
        "| manifest.json | ZIP_STORED | 归档清单快速直读 |\n"
        "| dom.json | ZIP_DEFLATED | 统一文档结构树归档 |\n"
        "| chunks.json | ZIP_DEFLATED | 检索切块集合备份 |\n",
    )
    large_markdown = "\n\n".join(sections)

    with TestClient(app) as client:
        hdrs = _headers("tenant-docpack", "kb-docpack")
        resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "enterprise_docpack_spec.md",
                "content": large_markdown,
                "mime_type": "text/markdown",
            },
        )
        assert resp.status_code == 200, resp.text
        doc_uid = resp.json()["data"]["doc_uid"]

        detail = client.get(f"/v1/documents/{doc_uid}", headers=hdrs).json()["data"]
        docpack_key = detail["docpack_object_key"]
        assert docpack_key

        real_storage: RustFSClient = app.state.rustfs_client
        raw_zip = asyncio.run(real_storage.get_object(real_storage.bucket_docpack, docpack_key))
        assert len(raw_zip) > 8192, f"预期归档体积大于 8KiB，实际为 {len(raw_zip)} 字节"
        assert b"PK\x06\x06" in raw_zip
        assert b"PK\x06\x07" in raw_zip

        from app.documents.docpack import ZIP_METHOD_ZSTD, DocPackRangeReader

        with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
            info_by_name = {info.filename: info for info in zf.infolist()}
            assert info_by_name["manifest.json"].compress_type == zipfile.ZIP_STORED
            assert info_by_name["_index.json"].compress_type == zipfile.ZIP_STORED
            assert info_by_name["dom.json"].compress_type == ZIP_METHOD_ZSTD
            assert info_by_name["chunks.json"].compress_type == ZIP_METHOD_ZSTD
            table_html_names = [name for name in info_by_name if name.startswith("tables/") and name.endswith(".html")]
            assert len(table_html_names) == 1

        expected_dom = json.loads(
            asyncio.run(DocPackRangeReader.read_entry(real_storage, real_storage.bucket_docpack, docpack_key, "dom.json")).decode("utf-8")
        )

        # 用 Spy 包装 app.state.rustfs_client，验证 GET /v1/documents/{doc_uid}/docpack?entry=dom.json 全程零 get_object
        spy_storage = _SpyRustFSClient(real_storage)
        app.state.rustfs_client = spy_storage
        try:
            index_resp = client.get(f"/v1/documents/{doc_uid}/docpack", headers=hdrs)
            assert index_resp.status_code == 200, index_resp.text
            index_data = index_resp.json()["data"]
            assert index_data["entry_name"] is None
            entry_names = {item["name"] for item in index_data["entries"]}
            assert {"manifest.json", "dom.json", "chunks.json"}.issubset(entry_names)
            assert spy_storage.get_object_calls == 0
            assert spy_storage.get_object_range_calls >= 1

            spy_storage.reset_counters()
            dom_resp = client.get(
                f"/v1/documents/{doc_uid}/docpack",
                params={"entry": "dom.json"},
                headers=hdrs,
            )
            assert dom_resp.status_code == 200, dom_resp.text
            dom_pack_data = dom_resp.json()["data"]
            assert spy_storage.get_object_calls == 0
            assert spy_storage.get_object_range_calls >= 2
            assert 0 < spy_storage.range_bytes_read < len(raw_zip)
            assert dom_pack_data["entry_name"] == "dom.json"
            assert dom_pack_data["content_encoding"] == "json"
            assert dom_pack_data["content"] == expected_dom

            # 同时验证表格 HTML 附加条目随机读取与缺失条目 404
            tbl_resp = client.get(
                f"/v1/documents/{doc_uid}/docpack",
                params={"entry": table_html_names[0]},
                headers=hdrs,
            )
            assert tbl_resp.status_code == 200
            assert "<table>" in tbl_resp.json()["data"]["content"]
            assert "ZIP_DEFLATED" in tbl_resp.json()["data"]["content"]

            missing_resp = client.get(
                f"/v1/documents/{doc_uid}/docpack",
                params={"entry": "nonexistent.json"},
                headers=hdrs,
            )
            assert missing_resp.status_code == 404
        finally:
            app.state.rustfs_client = real_storage


# ---------------------------------------------------------------------------
# Finding #4: Online Retrieval via OpenSearchGateway (+ Dify + AMENDS + PG Gate)
# ---------------------------------------------------------------------------


def test_opensearch_online_retrieval_amends_pg_gate_and_dify(isolated_db: Path) -> None:
    """验证清空本地 RAM 索引后，在线检索与 Dify 接口均真实走 OpenSearchGateway 读路径并执行 PG 门控与 AMENDS 置顶。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _FakeAsyncOpenSearchClient()

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
        hdrs = _headers("tenant-os-live", "kb-os-live", authorized_kb_ids="kb-os-live")

        # 1. 入库基础标准文档
        base_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2022 信息安全管理体系要求",
                "content": ("# 第4章 密钥与访问控制\n\n第4.2条 系统关键凭证轮换周期为90天，所有访问令牌必须记录审计日志。"),
                "mime_type": "text/markdown",
                "client_doc_id": "iso-27001-base",
            },
        )
        assert base_resp.status_code == 200, base_resp.text
        base_doc_uid = base_resp.json()["data"]["doc_uid"]

        # 2. 入库 AMENDS 局部修订单
        amend_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2022 局部修订单",
                "content": ("# 第1号局部修订单\n\n本修订单修订 ISO/IEC 27001-2022 第4.2条：将高敏凭证轮换周期由90天缩短为30天，并启用双人复核。"),
                "mime_type": "text/markdown",
                "client_doc_id": "iso-27001-amend",
            },
        )
        assert amend_resp.status_code == 200, amend_resp.text
        amend_doc_uid = amend_resp.json()["data"]["doc_uid"]

        # 3. 入库并逻辑删除第三篇文档，同时在 fake_os 中人为注入其残留脏块以检验 PG 强一致可见性门控
        ghost_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2022 废弃草稿",
                "content": "# 第4章 废弃条目\n\n第4.2条 关键凭证轮换周期测试废弃内容。",
                "mime_type": "text/markdown",
            },
        )
        assert ghost_resp.status_code == 200
        ghost_doc_uid = ghost_resp.json()["data"]["doc_uid"]
        ghost_build_uid = ghost_resp.json()["data"]["build_uid"]
        del_resp = client.delete(f"/v1/documents/{ghost_doc_uid}", headers=hdrs)
        assert del_resp.status_code == 200

        # 模拟 OpenSearch 异步延迟尚未清除的脏文档块
        index_name = "kb_chunks_tenant-os-live_kb-os-live"
        fake_os.indices.setdefault(index_name, {})["stale-ghost-chunk"] = {
            "chunk_uid": "stale-ghost-chunk",
            "tenant_id": "tenant-os-live",
            "kb_id": "kb-os-live",
            "doc_uid": ghost_doc_uid,
            "doc_version": 1,
            "generation": 1,
            "build_uid": ghost_build_uid,
            "chunk_index": 0,
            "node_id": "n-ghost",
            "parent_node_id": None,
            "doc_title": "ISO/IEC 27001-2022 废弃草稿",
            "heading_path": "ISO/IEC 27001-2022 废弃草稿 > 第4章",
            "chunk_text": "ISO/IEC 27001 第4.2条 关键凭证轮换周期 废弃脏数据",
            "raw_text": "ISO/IEC 27001 第4.2条 关键凭证轮换周期 废弃脏数据",
            "dense_vec": deterministic_unit_vector("ISO/IEC 27001 第4.2条 关键凭证轮换周期 废弃脏数据"),
            "page_start": 1,
            "std_code": "ISO/IEC_27001",
            "doc_year": 2022,
            "tag_facets": [],
            "prov_boxes": [{"page_no": 1, "bbox": [0, 0, 1000, 1000], "precision": BBoxPrecision.EXACT_ELEMENT.value}],
            "token_count": 20,
        }

        assert fake_os.bulk_calls >= 2

        # 4. 调用 POST /v1/retrieve
        ret_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ISO/IEC 27001 第4.2条 关键凭证轮换周期",
                "top_k": 5,
                "debug_trace": True,
            },
        )
        assert ret_resp.status_code == 200, ret_resp.text
        ret_data = ret_resp.json()["data"]
        assert fake_os.search_calls >= 1
        assert ret_data["_meta"]["retrieval_backend"] == "opensearch"

        evidences = ret_data["evidences"]
        assert len(evidences) >= 2
        # PG 可见性门控拦截已删除文档的脏块
        assert all(ev["doc_uid"] != ghost_doc_uid for ev in evidences)
        # amends-co-recall@1 强制置顶修订单
        assert evidences[0]["doc_uid"] == amend_doc_uid
        assert evidences[0]["is_amendment"] is True
        assert evidences[0]["content"].startswith("[ref:c1]")
        # 原标准文档同样召回且 DualCitationPack 完整
        assert any(ev["doc_uid"] == base_doc_uid for ev in evidences)
        citations = ret_data["_meta"]["citations"]
        assert len(citations) == len(evidences)
        assert citations[0]["ref_id"] == "c1"
        assert citations[0]["doc_uid"] == amend_doc_uid
        assert citations[0]["is_amendment"] is True

        # 5. 调用 POST /v1/dify/retrieval
        calls_before_dify = fake_os.search_calls
        dify_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": "kb-os-live",
                "query": "ISO/IEC 27001 第4.2条 关键凭证轮换周期",
                "retrieval_setting": {
                    "top_k": 5,
                    "score_threshold": 0.0,
                },
            },
        )
        assert dify_resp.status_code == 200, dify_resp.text
        assert fake_os.search_calls > calls_before_dify
        records = dify_resp.json()["records"]
        assert len(records) >= 2
        assert all(rec["metadata"]["doc_uid"] != ghost_doc_uid for rec in records)
        assert records[0]["metadata"]["doc_uid"] == amend_doc_uid
        assert records[0]["metadata"]["is_amendment"] is True


# ---------------------------------------------------------------------------
# Finding #5: Phase-1 Legacy Office (.doc, .xls, .ppt) & Binary .xlsb
# ---------------------------------------------------------------------------


def test_legacy_office_and_xlsb_api_ingest_retrieve_and_precheck_guards(isolated_db: Path) -> None:
    """验证 .doc/.xls/.ppt/.xlsb 经由 POST /v1/documents 完整入库、DOM 解析、检索召回及加密/壳套图拦截。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))

    doc_bytes = _build_legacy_doc_bytes(
        "第1章 传统文档治理规范\r本规范明确历史二进制 Word 文档必须通过纯标准库解析并保留业务正文内容。\r"
        "审计标识 LEGACY-DOC-MARKER-2026 用于验证端到端检索召回。",
    )
    xls_bytes = _build_legacy_xls_bytes(encrypted=False)
    ppt_bytes = _build_legacy_ppt_bytes(
        slide_lines=[
            "集群容灾架构评审汇报",
            "多活存储层采用异步复制机制确保核心数据零丢失（PPT-BODY-2026）。",
        ],
        notes_lines=[
            "演讲备注：现场演示时需重点说明灰度切流回滚时间窗口（PPT-NOTES-ONLY-2026）。",
        ],
    )
    xlsb_bytes = _build_xlsb_bytes()

    with TestClient(app) as client:
        hdrs = _headers("tenant-office", "kb-office")

        # 1. .doc 入库 + DOM + Retrieve
        r_doc = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "legacy_policy.doc",
                "content_base64": base64.b64encode(doc_bytes).decode("ascii"),
                "mime_type": "application/msword",
            },
        )
        assert r_doc.status_code == 200, r_doc.text
        doc_uid = r_doc.json()["data"]["doc_uid"]
        assert r_doc.json()["data"]["ingest_status"] == DocumentIngestStatus.COMPLETED.value

        ret_doc = client.post("/v1/retrieve", headers=hdrs, json={"query": "LEGACY-DOC-MARKER-2026 传统文档治理规范", "top_k": 5})
        assert ret_doc.status_code == 200
        assert any(ev["doc_uid"] == doc_uid for ev in ret_doc.json()["data"]["evidences"])

        # 2. .xls 入库 + DOM 合并单元格验证 + Retrieve
        r_xls = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "perf_baseline.xls",
                "content_base64": base64.b64encode(xls_bytes).decode("ascii"),
                "mime_type": "application/vnd.ms-excel",
            },
        )
        assert r_xls.status_code == 200, r_xls.text
        xls_uid = r_xls.json()["data"]["doc_uid"]
        dom_xls_full = client.get(f"/v1/documents/{xls_uid}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        xls_tables = [n for n in _walk_tree_nodes(dom_xls_full["root_nodes"]) if n["kind"] == "table"]
        assert len(xls_tables) == 1
        assert xls_tables[0]["table_rows"][1] == ["缓存网关", "P99延迟毫秒", "120"]
        assert xls_tables[0]["table_rows"][2] == ["^", "吞吐量QPS", "4500"]

        ret_xls = client.post("/v1/retrieve", headers=hdrs, json={"query": "缓存网关 P99延迟毫秒 4500", "top_k": 5})
        assert ret_xls.status_code == 200
        assert any(ev["doc_uid"] == xls_uid for ev in ret_xls.json()["data"]["evidences"])

        # 3. .ppt 入库 + DOM NOTES 层隔离验证 + Retrieve
        r_ppt = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "dr_review.ppt",
                "content_base64": base64.b64encode(ppt_bytes).decode("ascii"),
                "mime_type": "application/vnd.ms-powerpoint",
            },
        )
        assert r_ppt.status_code == 200, r_ppt.text
        ppt_uid = r_ppt.json()["data"]["doc_uid"]
        dom_ppt_full = client.get(f"/v1/documents/{ppt_uid}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        ppt_nodes = _walk_tree_nodes(dom_ppt_full["root_nodes"])
        notes_nodes = [n for n in ppt_nodes if n["layer"] == ContentLayer.NOTES.value]
        assert len(notes_nodes) == 1
        assert "PPT-NOTES-ONLY-2026" in notes_nodes[0]["text"]

        ret_ppt = client.post("/v1/retrieve", headers=hdrs, json={"query": "集群容灾架构评审汇报 PPT-BODY-2026", "top_k": 5})
        assert ret_ppt.status_code == 200
        assert any(ev["doc_uid"] == ppt_uid for ev in ret_ppt.json()["data"]["evidences"])

        # 4. .xlsb 入库 + DOM 合并单元格验证 + Retrieve
        r_xlsb = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "quota_matrix.xlsb",
                "content_base64": base64.b64encode(xlsb_bytes).decode("ascii"),
                "mime_type": "application/vnd.ms-excel.sheet.binary.macroEnabled.12",
            },
        )
        assert r_xlsb.status_code == 200, r_xlsb.text
        xlsb_uid = r_xlsb.json()["data"]["doc_uid"]
        dom_xlsb_full = client.get(f"/v1/documents/{xlsb_uid}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        xlsb_tables = [n for n in _walk_tree_nodes(dom_xlsb_full["root_nodes"]) if n["kind"] == "table"]
        assert len(xlsb_tables) == 1
        assert xlsb_tables[0]["table_rows"][1] == ["索引引擎", "内存配额GB", "64"]
        assert xlsb_tables[0]["table_rows"][2] == ["^", "查询并发数", "1024"]

        ret_xlsb = client.post("/v1/retrieve", headers=hdrs, json={"query": "索引引擎 内存配额GB 1024", "top_k": 5})
        assert ret_xlsb.status_code == 200
        assert any(ev["doc_uid"] == xlsb_uid for ev in ret_xlsb.json()["data"]["evidences"])

        # 5. 加密 OLE2 (.doc / .xls / .ppt) 统一拦截 42202
        for fname, mime, enc_bytes in [
            ("secret.doc", "application/msword", _build_legacy_doc_bytes("encrypted", encrypted=True)),
            ("secret.xls", "application/vnd.ms-excel", _build_legacy_xls_bytes(encrypted=True)),
            ("secret.ppt", "application/vnd.ms-powerpoint", _build_legacy_ppt_bytes(["x"], [], encrypted=True)),
        ]:
            enc_resp = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdrs,
                json={
                    "title": fname,
                    "content_base64": base64.b64encode(enc_bytes).decode("ascii"),
                    "mime_type": mime,
                },
            )
            assert enc_resp.status_code == 422, f"{fname}: {enc_resp.text}"
            assert enc_resp.json()["code"] == 42202

        # 6. < 30 字符 .doc / .ppt 壳套图扫描件在无视觉配置时拦截 42201
        shell_doc = _build_legacy_doc_bytes("封面", pictures=_make_png(b"doc-shell"))
        shell_ppt = _build_legacy_ppt_bytes(["封面"], [], pictures=_make_png(b"ppt-shell"))
        for fname, mime, shell_bytes in [
            ("shell.doc", "application/msword", shell_doc),
            ("shell.ppt", "application/vnd.ms-powerpoint", shell_ppt),
        ]:
            sh_resp = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdrs,
                json={
                    "title": fname,
                    "content_base64": base64.b64encode(shell_bytes).decode("ascii"),
                    "mime_type": mime,
                },
            )
            assert sh_resp.status_code == 422, f"{fname}: {sh_resp.text}"
            assert sh_resp.json()["code"] == 42201


# ---------------------------------------------------------------------------
# Finding #6: 32-Page WindowedPassRunner (3 Windows + Table Stitching + Heading + Pixel Shrink)
# ---------------------------------------------------------------------------


def test_windowed_pass_runner_70_pages_stitching_heading_and_pixel_shrink(isolated_db: Path) -> None:
    """验证 70 页文档按 32 页切分为 3 窗持久化检查点、跨窗续表无重复表头拼接、65 页继承第一章路径及像素预算收缩。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))

    pages: list[str] = []
    for page_no in range(1, 71):
        if page_no == 1:
            pages.append("# 第一章 系统总体规范\n\n本规范用于定义多租户企业知识中台架构与数据一致性要求。")
        elif page_no == 32:
            pages.append(
                "第32页 性能指标如下表所示：\n\n"
                "| 指标名称 | 阈值要求 | 说明 |\n"
                "| --- | --- | --- |\n"
                "| 并发连接数 | 2000 | 单节点峰值上限 |\n"
                "| 检索P99延迟 | 120ms | 在线检索响应上限 |",
            )
        elif page_no == 33:
            pages.append(
                "续表 系统性能指标清单\n"
                "| 指标名称 | 阈值要求 | 说明 |\n"
                "| --- | --- | --- |\n"
                "| 稳态吞吐量 | 5000QPS | 集群稳态处理能力 |\n"
                "| 索引刷新延迟 | 1s | 近实时可见性目标 |",
            )
        elif page_no == 65:
            pages.append("第65条 跨区域容灾演练应每季度执行一次并校验蓝绿索引切换一致性。")
        else:
            pages.append(f"第{page_no}页 通用运行条款正文记录，流水编号 PAGE-BODY-{page_no:03d}。")

    doc_70_pages = "\n---PAGE---\n".join(pages)

    with TestClient(app) as client:
        hdrs = _headers("tenant-win", "kb-win")
        resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "system_master_70p.md",
                "content": doc_70_pages,
                "mime_type": "text/markdown",
            },
        )
        assert resp.status_code == 200, resp.text
        submit_data = resp.json()["data"]
        doc_uid = submit_data["doc_uid"]
        run_uid = submit_data["run_uid"]

        # 1. 验证 GET /v1/runs/{run_uid} 包含 3 个窗口检查点 (1..32, 33..64, 65..70)
        run_resp = client.get(f"/v1/runs/{run_uid}", headers=hdrs)
        assert run_resp.status_code == 200, run_resp.text
        run_data = run_resp.json()["data"]
        win_cps = run_data["checkpoint"]["window_checkpoints"]
        assert len(win_cps) == 3
        assert [(cp["page_start"], cp["page_end"]) for cp in win_cps] == [(1, 32), (33, 64), (65, 70)]
        assert win_cps[0]["shrink_reason"] == "page_limit"
        assert win_cps[1]["shrink_reason"] == "page_limit"
        assert win_cps[0]["open_table_node_id"] is not None

        # 同时核验数据库 KbIngestRun.checkpoint_json 已持久化相同窗口检查点
        async def _load_db_run_checkpoint() -> dict[str, Any]:
            async with db_session.AsyncSessionLocal() as db:
                row = (
                    await db.execute(
                        select(KbIngestRun).where(KbIngestRun.run_uid == run_uid),
                    )
                ).scalar_one()
                return dict(row.checkpoint_json or {})

        db_cp = asyncio.run(_load_db_run_checkpoint())
        assert len(db_cp["window_checkpoints"]) == 3

        # 2. 验证第 32-33 页跨窗续表合并为单个表格且无重复表头
        dom_full = client.get(
            f"/v1/documents/{doc_uid}/docpack?entry=dom.json",
            headers=hdrs,
        ).json()["data"]["content"]
        table_nodes = [n for n in _walk_tree_nodes(dom_full["root_nodes"]) if n["kind"] == "table"]
        assert len(table_nodes) == 1
        stitched_rows = table_nodes[0]["table_rows"]
        assert stitched_rows == [
            ["指标名称", "阈值要求", "说明"],
            ["并发连接数", "2000", "单节点峰值上限"],
            ["检索P99延迟", "120ms", "在线检索响应上限"],
            ["稳态吞吐量", "5000QPS", "集群稳态处理能力"],
            ["索引刷新延迟", "1s", "近实时可见性目标"],
        ]

        # 3. 验证第 65 页切块 heading_path 跨 3 个窗口持续继承 "第一章 系统总体规范"
        all_chunks: list[dict[str, Any]] = []
        page_idx = 1
        while True:
            ch_resp = client.get(
                f"/v1/documents/{doc_uid}/chunks",
                params={"page": page_idx, "size": 200},
                headers=hdrs,
            ).json()["data"]
            all_chunks.extend(ch_resp["records"])
            if len(all_chunks) >= ch_resp["total"] or not ch_resp["records"]:
                break
            page_idx += 1

        p65_chunks = [c for c in all_chunks if "跨区域容灾演练" in c["chunk_text"]]
        assert p65_chunks, "应能定位到第 65 页条款切块"
        assert "第一章 系统总体规范" in p65_chunks[0]["heading_path"]

        # 4. 验证像素预算收缩（低于 32 页）：先验证窗口规划器，再经真实 execute_claimed_ingest_run 验证持久化检查点
        scan_pages = [DecodedPage(page_no=i, is_scan_page=True) for i in range(1, 11)]
        tight_budget = WindowBudgetConfig(
            max_window_pages=32,
            max_window_bytes=8 * 1024 * 1024,
            max_window_pixels=5_000_000,
            default_scan_page_pixels=2_000_000,
        )
        shrunk_plans = plan_page_windows(scan_pages, budget=tight_budget)
        assert len(shrunk_plans) == 5
        assert all(len(plan.page_nos) == 2 for plan in shrunk_plans)
        assert all(plan.shrink_reason == "pixel_budget" for plan in shrunk_plans[:-1])

        # 真实异步入库路径配合紧凑像素预算：6 页扫描 PDF 应按 2 页/窗收缩为 3 窗
        page_topics = [
            "系统架构总则与多活容灾隔离要求",
            "身份鉴权与最小权限访问控制矩阵",
            "存储加密与主密钥周期性轮换规程",
            "检索审计日志留存与不可篡改校验",
            "高可用流量调度与熔断限流治理",
            "离线内网发布核验与回滚演练规范",
        ]
        batch_page_cursor = 0

        def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal batch_page_cursor
            assert payload["fileType"] == 0
            assert payload["visualize"] is False
            assert payload["restructurePages"] is False
            assert b"#page=" not in base64.b64decode(payload["file"])
            page_count = decode_paddle_payload_page_count(payload)
            pages_blocks: list[list[dict[str, Any]]] = []
            for _ in range(page_count):
                batch_page_cursor += 1
                pno = batch_page_cursor
                pages_blocks.append(
                    [
                        paddle_block(
                            "paragraph_title",
                            f"第{pno}页 {page_topics[(pno - 1) % len(page_topics)]}",
                            [40, 40, 900, 120],
                        ),
                        paddle_block(
                            "text",
                            f"详细规定该阶段在线服务与离线构建的质量门禁要求（PIXEL-BUDGET-P{pno}）。",
                            [40, 140, 900, 260],
                        ),
                    ],
                )
            return paddle_layout_response(pages_blocks)

        app.state.vision_registry.register(PaddleOCRProvider(transport=_paddle_transport))
        scan_pdf_6p = _build_scanned_pdf_bytes(page_count=6, marker=b"pixel-shrink-pdf")
        r_queued = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "pixel_shrink_6p.pdf",
                "content_base64": base64.b64encode(scan_pdf_6p).decode("ascii"),
                "mime_type": "application/pdf",
            },
        )
        assert r_queued.status_code == 202, r_queued.text
        queued_data = r_queued.json()["data"]

        async def _run_with_tight_pixel_budget() -> dict[str, Any] | None:
            return await run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id="tenant-win",
                kb_id="kb-win",
                doc_uid=queued_data["doc_uid"],
                run_uid=queued_data["run_uid"],
                storage_client=app.state.rustfs_client,
                vision_registry=app.state.vision_registry,
                opensearch_gateway=app.state.opensearch_gateway,
                model_gateway=app.state.model_gateway,
                window_budget=tight_budget,
                settings=app.state.settings,
            )

        shrunk_exec = asyncio.run(_run_with_tight_pixel_budget())
        assert shrunk_exec is not None
        assert shrunk_exec["status"] == "completed", shrunk_exec

        shrunk_run = client.get(f"/v1/runs/{queued_data['run_uid']}", headers=hdrs).json()["data"]
        shrunk_cps = shrunk_run["checkpoint"]["window_checkpoints"]
        assert len(shrunk_cps) == 3
        assert [(cp["page_start"], cp["page_end"]) for cp in shrunk_cps] == [(1, 2), (3, 4), (5, 6)]
        assert shrunk_cps[0]["shrink_reason"] == "pixel_budget"
        assert shrunk_cps[1]["shrink_reason"] == "pixel_budget"

        # 确认 6 页扫描文档已通过正式详情接口呈现入库激活状态
        doc_detail = client.get(f"/v1/documents/{queued_data['doc_uid']}", headers=hdrs).json()["data"]
        assert doc_detail["active_version"] == 1
        assert doc_detail["ingest_status"] in {
            DocumentIngestStatus.COMPLETED.value,
            DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value,
        }


def _build_multipage_tiff_bytes(page_count: int = 2) -> bytes:
    """构造含多 IFD 链表的标准 Little-Endian TIFF 二进制字节流。"""
    out = bytearray(b"II" + struct.pack("<HI", 42, 8))
    for idx in range(page_count):
        next_offset = 8 + (idx + 1) * 6 if idx + 1 < page_count else 0
        out.extend(struct.pack("<HI", 0, next_offset))
    return bytes(out)


def test_celery_worker_default_vision_registry_uses_model_gateway_and_multipage_tiff_cache(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证默认 Celery Worker（vision_registry=None）按配置构造 ModelGatewayClient 并关闭连接，同时验证多页 TIFF 不发生缓存碰撞。"""
    del isolated_db
    worker_cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        KB_VISION_PROVIDERS=["paddleocr"],
        MODEL_GATEWAY_BASE_URL="http://vision-gateway.internal",
    )

    gateway_requests: list[tuple[str, dict[str, Any]]] = []
    created_clients: list[ModelGatewayClient] = []

    def _mock_http_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if request.url.path == "/v1/embeddings":
            inputs = body.get("input", [])
            if isinstance(inputs, str):
                inputs = [inputs]
            data = [
                {"index": idx, "embedding": deterministic_unit_vector(str(item), dim=worker_cfg.MODEL_EMBEDDING_DIMENSIONS)} for idx, item in enumerate(inputs)
            ]
            return httpx.Response(status_code=200, json={"data": data})
        if request.url.path == "/v1/rerank":
            docs = body.get("documents", [])
            return httpx.Response(
                status_code=200,
                json={"results": [{"index": idx, "relevance_score": max(0.05, 0.9 - idx * 0.05)} for idx in range(len(docs))]},
            )
        assert request.url.path == "/layout-parsing"
        assert body["visualize"] is False
        assert body["restructurePages"] is False
        gateway_requests.append((str(request.url), body))
        call_no = len(gateway_requests)
        page_no = 1 if call_no <= 2 else 2
        return httpx.Response(
            status_code=200,
            json=paddle_layout_response(
                [
                    [
                        paddle_block("doc_title", f"第{page_no}页 网关视觉识别条款", [40, 40, 900, 120]),
                        paddle_block(
                            "text",
                            f"第{page_no}.1条 异步 Worker 经由模型网关识别结果 WORKER-GW-P{page_no}。",
                            [40, 140, 900, 280],
                        ),
                    ],
                ],
            ),
        )

    orig_from_settings = ModelGatewayClient.from_settings

    def _patched_from_settings(cls: type[ModelGatewayClient], settings: Any, qos_governor: Any = None) -> ModelGatewayClient:
        client_obj = orig_from_settings(settings, qos_governor=qos_governor)
        client_obj._transport = httpx.MockTransport(_mock_http_handler)
        created_clients.append(client_obj)
        return client_obj

    monkeypatch.setattr(ModelGatewayClient, "from_settings", classmethod(_patched_from_settings))

    app = create_ingest_app(worker_cfg)
    with TestClient(app) as client:
        hdrs = _headers("tenant-celery-vis", "kb-celery-vis")

        # 1. PNG 经 wait_timeout_ms=0 入队 -> 默认 Celery Worker（vision_registry=None）经 ModelGatewayClient 完成解析
        png_resp = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "celery_gw_scan.png",
                "content_base64": base64.b64encode(_make_png(b"celery-gw-png")).decode("ascii"),
                "mime_type": "image/png",
            },
        )
        assert png_resp.status_code == 202, png_resp.text
        png_queued = png_resp.json()["data"]

        png_job = asyncio.run(
            ingest_tasks.execute_ingest_job(
                "tenant-celery-vis",
                "kb-celery-vis",
                png_queued["doc_uid"],
                png_queued["run_uid"],
                storage_client=app.state.rustfs_client,
                vision_registry=None,
                opensearch_gateway=app.state.opensearch_gateway,
                settings=worker_cfg,
            ),
        )
        assert png_job["status"] == "completed"
        assert png_job["ingest_status"] == DocumentIngestStatus.COMPLETED.value
        assert len(gateway_requests) == 1
        assert gateway_requests[0][0] == "http://vision-gateway.internal/layout-parsing"
        assert gateway_requests[0][1]["fileType"] == 1
        assert base64.b64decode(gateway_requests[0][1]["file"]).startswith(b"\x89PNG\r\n\x1a\n")
        # 验证 execute_claimed_ingest_run 在 finally 中关闭了自建 ModelGatewayClient
        assert created_clients[-1]._client is None

        ret_png = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "WORKER-GW-P1 异步 Worker 模型网关", "top_k": 5},
        )
        assert ret_png.status_code == 200
        assert any(ev["doc_uid"] == png_queued["doc_uid"] for ev in ret_png.json()["data"]["evidences"])

        # 2. 2 页 TIFF 经默认 Celery Worker 解析：两页拥有不同的 image_sha256，不发生 VisionPageCache 碰撞
        tiff_bytes = _build_multipage_tiff_bytes(page_count=2)
        tiff_resp = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "multipage_scan.tiff",
                "content_base64": base64.b64encode(tiff_bytes).decode("ascii"),
                "mime_type": "image/tiff",
            },
        )
        assert tiff_resp.status_code == 202, tiff_resp.text
        tiff_queued = tiff_resp.json()["data"]

        before_tiff_calls = len(gateway_requests)
        tiff_job = asyncio.run(
            ingest_tasks.execute_ingest_job(
                "tenant-celery-vis",
                "kb-celery-vis",
                tiff_queued["doc_uid"],
                tiff_queued["run_uid"],
                storage_client=app.state.rustfs_client,
                vision_registry=None,
                opensearch_gateway=app.state.opensearch_gateway,
                settings=worker_cfg,
            ),
        )
        assert tiff_job["status"] == "completed"
        assert tiff_job["ingest_status"] == DocumentIngestStatus.COMPLETED.value

        tiff_reqs = gateway_requests[before_tiff_calls:]
        assert len(tiff_reqs) == 2
        assert [req[0] for req in tiff_reqs] == [
            "http://vision-gateway.internal/layout-parsing",
            "http://vision-gateway.internal/layout-parsing",
        ]
        # 2 页 TIFF 两页原始字节相同，但按 page_no 隔离的缓存键不得碰撞，必须独立发起两次请求
        expected_tiff_b64 = base64.b64encode(tiff_bytes).decode("ascii")
        assert tiff_reqs[0][1]["file"] == expected_tiff_b64
        assert tiff_reqs[1][1]["file"] == expected_tiff_b64
        assert tiff_reqs[0][1]["fileType"] == 1
        assert created_clients[-1]._client is None

        tiff_chunks = client.get(f"/v1/documents/{tiff_queued['doc_uid']}/chunks", headers=hdrs).json()["data"]["records"]
        merged_tiff_text = "\n".join(c["chunk_text"] for c in tiff_chunks)
        assert "WORKER-GW-P1" in merged_tiff_text
        assert "WORKER-GW-P2" in merged_tiff_text

        ret_tiff = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "WORKER-GW-P2 网关视觉识别条款", "top_k": 5},
        )
        assert ret_tiff.status_code == 200
        assert any(ev["doc_uid"] == tiff_queued["doc_uid"] for ev in ret_tiff.json()["data"]["evidences"])
