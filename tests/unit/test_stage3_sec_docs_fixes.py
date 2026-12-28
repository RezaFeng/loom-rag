# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:40:00
# @Author  : yangyuexiong
# @File    : test_stage3_sec_docs_fixes.py
"""Stage 3 安全鉴权、文档有界解码（ZIP/OOXML/PDF）与 DAG 编译器审计修复专项测试。"""

import hashlib
import io
import json
import struct
import zipfile
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode
from app.documents.decoders import (
    BoundedZipReader,
    decode_document,
    decode_docx,
    decode_pdf,
    is_encrypted_ooxml_ole2,
    sample_pdf_pages,
)
from app.documents.precheck import precheck_upload, spec_diff_veto
from app.main import create_app
from app.pipelines.compiler import compile_pipeline
from app.pipelines.registry import OperatorRegistry, OperatorSpec
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
)


def _build_minimal_docx(body_text: str) -> bytes:
    """构造最小合法 DOCX 压缩包字节流。"""
    doc_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        f"<w:body><w:p><w:r><w:t>{body_text}</w:t></w:r></w:p></w:body>"
        "</w:document>"
    ).encode()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", doc_xml)
    return buf.getvalue()


def _build_zip_with_encrypted_flag(entry_name: str = "word/document.xml") -> bytes:
    """构造带加密标记位（flag_bits & 0x1）的 ZIP 容器字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr(entry_name, b"ciphertext-payload")
    raw = bytearray(buf.getvalue())

    # 置位本地文件头 (PK\x03\x04) offset +6 的 general purpose bit flag bit 0
    lfh = raw.find(b"PK\x03\x04")
    assert lfh != -1
    lfh_flags = struct.unpack_from("<H", raw, lfh + 6)[0]
    struct.pack_into("<H", raw, lfh + 6, lfh_flags | 0x0001)

    # 置位中央目录头 (PK\x01\x02) offset +8 的 general purpose bit flag bit 0
    cdh = raw.find(b"PK\x01\x02")
    assert cdh != -1
    cdh_flags = struct.unpack_from("<H", raw, cdh + 8)[0]
    struct.pack_into("<H", raw, cdh + 8, cdh_flags | 0x0001)
    return bytes(raw)


def _build_incompressible_bytes(size: int) -> bytes:
    """生成不可压缩的确定性伪随机字节流，用于测试累计解压字节上限而非压缩比上限。"""
    chunks: list[bytes] = []
    produced = 0
    counter = 0
    while produced < size:
        digest = hashlib.sha256(f"block-{counter}".encode()).digest()
        chunks.append(digest)
        produced += len(digest)
        counter += 1
    return b"".join(chunks)[:size]


def _build_ole2_encrypted_ooxml_full() -> bytes:
    """构造完整合法的 MS-CFB OLE2 加密 OOXML 容器（含 EncryptionInfo 与 EncryptedPackage 流）。"""
    sector_size = 512
    enc_info = b"\x04\x00\x04\x00\x40\x00\x00\x00" + b"<encryption/>" * 40
    enc_pkg = b"\x00" * 600

    # Sector 0: FAT, Sector 1: Directory, Sector 2..3: EncryptionInfo/EncryptedPackage
    info_sectors = (len(enc_info) + sector_size - 1) // sector_size
    pkg_sectors = (len(enc_pkg) + sector_size - 1) // sector_size
    dir_sid = 1
    info_start = 2
    pkg_start = info_start + info_sectors
    total_sectors = pkg_start + pkg_sectors

    header = bytearray(sector_size)
    header[0:8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    struct.pack_into("<H", header, 0x18, 0x003E)
    struct.pack_into("<H", header, 0x1A, 0x0003)
    struct.pack_into("<H", header, 0x1C, 0xFFFE)
    struct.pack_into("<H", header, 0x1E, 9)
    struct.pack_into("<H", header, 0x20, 6)
    struct.pack_into("<I", header, 0x2C, 1)  # num_fat_sectors
    struct.pack_into("<I", header, 0x30, dir_sid)  # first_dir_sector
    struct.pack_into("<I", header, 0x38, 0x00001000)  # mini_stream_cutoff (4096)
    struct.pack_into("<I", header, 0x3C, 0xFFFFFFFE)  # first_minifat_sector
    struct.pack_into("<I", header, 0x40, 0)
    struct.pack_into("<I", header, 0x44, 0xFFFFFFFE)  # first_difat_sector
    struct.pack_into("<I", header, 0x48, 0)
    difat = [0xFFFFFFFF] * 109
    difat[0] = 0  # FAT at sector 0
    struct.pack_into("<109I", header, 0x4C, *difat)

    fat = [0xFFFFFFFF] * (sector_size // 4)
    fat[0] = 0xFFFFFFFD  # FATSECT
    fat[dir_sid] = 0xFFFFFFFE
    for i in range(info_sectors):
        fat[info_start + i] = info_start + i + 1 if i + 1 < info_sectors else 0xFFFFFFFE
    for i in range(pkg_sectors):
        fat[pkg_start + i] = pkg_start + i + 1 if i + 1 < pkg_sectors else 0xFFFFFFFE
    fat_bytes = struct.pack(f"<{sector_size // 4}I", *fat)

    def _dir_entry(name: str, obj_type: int, start_sid: int, size: int) -> bytes:
        entry = bytearray(128)
        encoded = (name + "\x00").encode("utf-16-le")
        entry[: len(encoded)] = encoded
        struct.pack_into("<H", entry, 0x40, len(encoded))
        entry[0x42] = obj_type
        entry[0x43] = 1
        struct.pack_into("<III", entry, 0x44, 0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF)
        struct.pack_into("<I", entry, 0x74, start_sid)
        struct.pack_into("<I", entry, 0x78, size)
        return bytes(entry)

    dir_sector = bytearray(sector_size)
    dir_sector[0:128] = _dir_entry("Root Entry", 5, 0xFFFFFFFE, 0)
    dir_sector[128:256] = _dir_entry("EncryptionInfo", 2, info_start, len(enc_info))
    dir_sector[256:384] = _dir_entry("EncryptedPackage", 2, pkg_start, len(enc_pkg))

    body = bytearray(total_sectors * sector_size)
    body[0:sector_size] = fat_bytes
    body[dir_sid * sector_size : (dir_sid + 1) * sector_size] = dir_sector
    body[info_start * sector_size : info_start * sector_size + len(enc_info)] = enc_info
    body[pkg_start * sector_size : pkg_start * sector_size + len(enc_pkg)] = enc_pkg
    return bytes(header) + bytes(body)


def _build_pdf_with_objstm_and_tounicode() -> bytes:
    """构造 PDF 1.5+ 样本：Catalog/Pages/Page/Font 压缩于 /ObjStm，正文使用 /ToUnicode CMap。"""
    # 嵌入在 ObjStm (10 0 obj) 中的 4 个间接对象：
    # 1: Catalog, 2: Pages, 3: Page, 4: Type0 Font (指向 5 0 R ToUnicode)
    obj1 = b"<< /Type /Catalog /Pages 2 0 R >>"
    obj2 = b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>"
    obj3 = b"<< /Type /Page /Parent 2 0 R /Resources << /Font << /F1 4 0 R >> >> /Contents 6 0 R >>"
    obj4 = b"<< /Type /Font /Subtype /Type0 /BaseFont /CustomSubset /ToUnicode 5 0 R >>"

    embedded_bodies = [
        (1, obj1),
        (2, obj2),
        (3, obj3),
        (4, obj4),
    ]
    offsets: list[tuple[int, int]] = []
    body_concat = bytearray()
    for obj_num, payload in embedded_bodies:
        offsets.append((obj_num, len(body_concat)))
        body_concat.extend(payload)
        body_concat.append(0x0A)

    header_str = " ".join(f"{num} {off}" for num, off in offsets).encode("ascii") + b"\n"
    first_offset = len(header_str)
    objstm_raw = header_str + bytes(body_concat)
    objstm_compressed = zlib.compress(objstm_raw)

    # 5 0 obj: ToUnicode CMap 流（覆盖 beginbfchar 与 beginbfrange 的范围/数组两种形式）
    cmap_raw = (
        b"/CIDInit /ProcSet findresource begin\n"
        b"12 dict begin\n"
        b"begincmap\n"
        b"1 begincodespacerange\n"
        b"<0000> <FFFF>\n"
        b"endcodespacerange\n"
        b"4 beginbfchar\n"
        b"<0001> <7CFB>\n"
        b"<0002> <7EDF>\n"
        b"<0003> <89C4>\n"
        b"<0004> <8303>\n"
        b"endbfchar\n"
        b"2 beginbfrange\n"
        b"<0010> <0012> <0041>\n"
        b"<0020> <0021> [<0031> <0032>]\n"
        b"endbfrange\n"
        b"endcmap\n"
    )
    cmap_compressed = zlib.compress(cmap_raw)

    # 6 0 obj: 页面内容流（使用 /F1 12 Tf + 十六进制 CID 序列）
    content_raw = b"BT /F1 12 Tf <0001000200030004> Tj [<00100011> -20 <001200200021>] TJ ET"
    content_compressed = zlib.compress(content_raw)

    parts = [
        b"%PDF-1.5\n",
        (
            f"10 0 obj\n<< /Type /ObjStm /N 4 /First {first_offset} /Filter /FlateDecode /Length {len(objstm_compressed)} >>\nstream\n".encode("ascii")
            + objstm_compressed
            + b"\nendstream\nendobj\n"
        ),
        (f"5 0 obj\n<< /Filter /FlateDecode /Length {len(cmap_compressed)} >>\nstream\n".encode("ascii") + cmap_compressed + b"\nendstream\nendobj\n"),
        (f"6 0 obj\n<< /Filter /FlateDecode /Length {len(content_compressed)} >>\nstream\n".encode("ascii") + content_compressed + b"\nendstream\nendobj\n"),
        b"7 0 obj\n<< /Type /XRef /Root 1 0 R /Length 0 >>\nstream\n\nendstream\nendobj\n",
        b"%%EOF\n",
    ]
    return b"".join(parts)


# ---------------------------------------------------------------------------
# [P0-1] /v1/admin/* 鉴权与跨 KB 越权发布拦截
# ---------------------------------------------------------------------------


def test_admin_endpoints_require_auth_and_enforce_kb_authorization(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证全部 /v1/admin/* 端点强制执行 get_tenant_scope，且发布接口拦截跨 KB 越权 403。"""
    del isolated_db
    credentials_json = json.dumps(
        {
            "admin-token-alpha": {
                "tenant_id": "tenant-sec",
                "kb_id": "kb-alpha",
                "authorized_kb_ids": ["kb-alpha"],
                "allow_historical": False,
            },
        },
    )
    app = create_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=credentials_json,
            RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
        ),
    )

    from tests.fakes import DeterministicEmbeddingGateway

    with TestClient(app) as client:
        app.state.model_gateway = DeterministicEmbeddingGateway()
        # 1. 未认证请求访问所有 /v1/admin/* 均返回 401 (40101)
        assert client.get("/v1/admin/operators").status_code == 401
        assert client.get("/v1/admin/operators").json()["code"] == 40101

        r_val_unauth = client.post(
            "/v1/admin/releases/validate",
            json={"definition": DEFAULT_HYBRID_RETRIEVE_PIPELINE},
        )
        assert r_val_unauth.status_code == 401
        assert r_val_unauth.json()["code"] == 40101

        r_qos_unauth = client.get("/v1/admin/qos/metrics")
        assert r_qos_unauth.status_code == 401
        assert r_qos_unauth.json()["code"] == 40101

        r_tags_unauth = client.get("/v1/admin/tags/pool")
        assert r_tags_unauth.status_code == 401
        assert r_tags_unauth.json()["code"] == 40101

        r_pub_unauth = client.post(
            "/v1/admin/kbs/kb-alpha/releases",
            json={
                "release_code": "rel-unauth@1",
                "definition": DEFAULT_RELEASE_DEFINITION,
                "expected_revision": 0,
                "creator": "tester",
            },
        )
        assert r_pub_unauth.status_code == 401
        assert r_pub_unauth.json()["code"] == 40101

        # 2. 携带合法令牌可访问管理只读/校验接口
        auth_headers = {"Authorization": "Bearer admin-token-alpha"}
        assert client.get("/v1/admin/operators", headers=auth_headers).status_code == 200
        assert (
            client.post(
                "/v1/admin/releases/validate",
                headers=auth_headers,
                json={"definition": DEFAULT_HYBRID_RETRIEVE_PIPELINE},
            ).status_code
            == 200
        )
        assert client.get("/v1/admin/qos/metrics", headers=auth_headers).status_code == 200
        assert client.get("/v1/admin/tags/pool", headers=auth_headers).status_code == 200

        # 3. 跨 KB 发布（令牌仅授权 kb-alpha，试图发布到 kb-beta）返回 403 (40301)
        r_cross_kb = client.post(
            "/v1/admin/kbs/kb-beta/releases",
            headers=auth_headers,
            json={
                "release_code": "rel-cross-kb@1",
                "definition": DEFAULT_RELEASE_DEFINITION,
                "expected_revision": 0,
                "creator": "tester",
            },
        )
        assert r_cross_kb.status_code == 403
        assert r_cross_kb.json()["code"] == 40301

        # 4. 授权范围内的目标 KB 发布成功
        r_ok_pub = client.post(
            "/v1/admin/kbs/kb-alpha/releases",
            headers=auth_headers,
            json={
                "release_code": "rel-alpha@1",
                "definition": DEFAULT_RELEASE_DEFINITION,
                "expected_revision": 0,
                "creator": "tester",
            },
        )
        assert r_ok_pub.status_code == 200
        assert r_ok_pub.json()["data"]["active_release_code"] == "rel-alpha@1"


# ---------------------------------------------------------------------------
# [P0-2] 有界流式 ZIP 解压防炸弹 + 加密 ZIP / 加密 OOXML OLE2 识别
# ---------------------------------------------------------------------------


def test_zip_bomb_ratio_total_bytes_spoofed_header_and_entry_limit() -> None:
    """验证高压缩比、累计超限、伪造 file_size 头及超条目数 ZIP 炸弹均抛出 413/41302。"""
    # 1. 高压缩比炸弹（2MB 零字节压缩后仅数 KB，压缩比 > 100x）
    ratio_buf = io.BytesIO()
    with zipfile.ZipFile(ratio_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", b"0" * (2 * 1024 * 1024))
    ratio_bomb = ratio_buf.getvalue()

    with pytest.raises(CustomException) as ratio_exc:
        precheck_upload(
            ratio_bomb,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="bomb.docx",
        )
    assert ratio_exc.value.status_code == 413
    assert ratio_exc.value.custom_code == 41302

    with pytest.raises(CustomException) as decode_ratio_exc:
        decode_docx(ratio_bomb)
    assert decode_ratio_exc.value.status_code == 413
    assert decode_ratio_exc.value.custom_code == 41302

    # 2. 不可压缩大文件触发累计解压字节上限（低压缩比 ~1.0，排除压缩比路径）
    incompressible = _build_incompressible_bytes(100_000)
    large_zip_buf = io.BytesIO()
    with zipfile.ZipFile(large_zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("payload.bin", incompressible)

    with pytest.raises(CustomException) as size_exc:
        precheck_upload(
            large_zip_buf.getvalue(),
            mime_type="application/zip",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="oversize.zip",
            max_zip_uncompressed_bytes=64 * 1024,
            max_zip_compression_ratio=100.0,
        )
    assert size_exc.value.status_code == 413
    assert size_exc.value.custom_code == 41302

    # 3. 验证分块流式读取在声明 file_size 偏小时仍实时累加并在越界块立即中止，不耗尽后续流
    small_buf = io.BytesIO()
    with zipfile.ZipFile(small_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("stream.bin", b"x" * 16)
    chunks_served = 0

    class _OverproducingStream(io.RawIOBase):
        """模拟声明体积偏小但持续吐出超出上限解压块的恶意流。"""

        def read(self, size: int = -1) -> bytes:
            nonlocal chunks_served
            del size
            chunks_served += 1
            return b"A" * 32_768

    with BoundedZipReader(small_buf.getvalue(), max_uncompressed_bytes=50_000, max_compression_ratio=100_000.0) as stream_reader:
        stream_reader._archive.open = lambda *_args, **_kwargs: _OverproducingStream()  # type: ignore[method-assign]
        with pytest.raises(CustomException) as stream_exc:
            stream_reader.read("stream.bin")
    assert stream_exc.value.status_code == 413
    assert stream_exc.value.custom_code == 41302
    assert chunks_served == 2  # 32KB + 32KB > 50KB，第二块立即中止

    # 4. 多条目累计未压缩字节超限
    multi_buf = io.BytesIO()
    with zipfile.ZipFile(multi_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("a.txt", b"a" * 40_000)
        zf.writestr("b.txt", b"b" * 40_000)
    with pytest.raises(CustomException) as cum_exc, BoundedZipReader(multi_buf.getvalue(), max_uncompressed_bytes=60_000) as reader:
        reader.read("a.txt")
    assert cum_exc.value.status_code == 413
    assert cum_exc.value.custom_code == 41302

    # 5. 超条目数限制
    many_buf = io.BytesIO()
    with zipfile.ZipFile(many_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        for idx in range(12):
            zf.writestr(f"f_{idx}.txt", b"ok")
    with pytest.raises(CustomException) as entries_exc:
        precheck_upload(
            many_buf.getvalue(),
            mime_type="application/zip",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="many.zip",
            max_zip_entries=10,
        )
    assert entries_exc.value.status_code == 413
    assert entries_exc.value.custom_code == 41302

    # 6. 正常 DOCX 通过预检并成功解码
    ok_docx = _build_minimal_docx("这是一段包含超过三十个字符的正常通用技术文档正文内容示例。")
    assert (
        precheck_upload(
            ok_docx,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="normal.docx",
        )
        == []
    )
    decoded = decode_docx(ok_docx)
    assert "正常通用技术文档正文内容示例" in decoded.full_text


def test_encrypted_zip_and_encrypted_ooxml_ole2_raise_42202() -> None:
    """验证加密 ZIP 条目与密码加密 OOXML OLE2 容器均准确返回 422/42202（ERR_DOC_ENCRYPTED）。"""
    # 1. 加密 ZIP 条目
    enc_zip = _build_zip_with_encrypted_flag("word/document.xml")
    with pytest.raises(CustomException) as zip_pre_exc:
        precheck_upload(
            enc_zip,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="locked.docx",
        )
    assert zip_pre_exc.value.status_code == 422
    assert zip_pre_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as zip_dec_exc:
        decode_docx(enc_zip)
    assert zip_dec_exc.value.status_code == 422
    assert zip_dec_exc.value.custom_code == 42202

    # 2. 完整 OLE2 加密 OOXML 容器（EncryptionInfo + EncryptedPackage）
    enc_ole2_full = _build_ole2_encrypted_ooxml_full()
    assert is_encrypted_ooxml_ole2(enc_ole2_full) is True

    with pytest.raises(CustomException) as ole2_pre_exc:
        precheck_upload(
            enc_ole2_full,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="password_protected.docx",
        )
    assert ole2_pre_exc.value.status_code == 422
    assert ole2_pre_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as ole2_dec_exc:
        decode_document("password_protected.docx", enc_ole2_full)
    assert ole2_dec_exc.value.status_code == 422
    assert ole2_dec_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as ole2_docx_exc:
        decode_docx(enc_ole2_full)
    assert ole2_docx_exc.value.status_code == 422
    assert ole2_docx_exc.value.custom_code == 42202

    # 3. 精简 OLE2 头 + UTF-16LE 目录名称标记
    minimal_ole2_enc = (
        b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 64 + "EncryptionInfo".encode("utf-16-le") + b"\x00" * 16 + "EncryptedPackage".encode("utf-16-le")
    )
    assert is_encrypted_ooxml_ole2(minimal_ole2_enc) is True
    with pytest.raises(CustomException) as min_exc:
        precheck_upload(
            minimal_ole2_enc,
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="locked.xlsx",
        )
    assert min_exc.value.status_code == 422
    assert min_exc.value.custom_code == 42202


# ---------------------------------------------------------------------------
# [P1-7] PDF /ObjStm 压缩对象流 + /ToUnicode CMap 解码
# ---------------------------------------------------------------------------


def test_pdf_decoder_parses_objstm_and_tounicode_cmap() -> None:
    """验证标准库 PDF 解码器正确展开 PDF 1.5+ /ObjStm 并经由 /ToUnicode CMap 还原可读文本。"""
    pdf_bytes = _build_pdf_with_objstm_and_tounicode()

    decoded = decode_pdf(pdf_bytes)
    assert decoded.is_encrypted is False
    assert decoded.page_count == 1
    assert "系统规范" in decoded.full_text
    assert "ABC12" in decoded.full_text
    assert decoded.pages[0].is_scan_page is False

    sampled = sample_pdf_pages(pdf_bytes)
    assert sampled.is_encrypted is False
    assert sampled.total_pages == 1
    assert sampled.digital_pages == 1
    assert sampled.scan_pages == 0
    assert sampled.sampled_pages[0].visible_chars >= 9


# ---------------------------------------------------------------------------
# [P2-3] 标准 SI / 工程 / 公制量纲规格否决器
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("tag_a", "tag_b", "expected"),
    [
        ("110kV", "220kV", True),
        ("110千伏", "220千伏", True),
        ("50MVA", "100MVA", True),
        ("10MW", "20MW", True),
        ("500kW", "800kW", True),
        ("2.5GW", "5GW", True),
        ("10kA", "20kA", True),
        ("100mA", "200mA", True),
        ("10MPa", "20MPa", True),
        ("100kPa", "200kPa", True),
        ("1.6bar", "2.5bar", True),
        ("100mm", "200mm", True),
        ("100mm", "100m", True),
        ("5km", "10km", True),
        ("100μm", "200μm", True),
        ("7nm", "5nm", True),
        ("50Hz", "60Hz", True),
        ("20kHz", "40kHz", True),
        ("25℃", "30℃", True),
        ("25°C", "30°C", True),
        ("25摄氏度", "30摄氏度", True),
        ("60dB", "80dB", True),
        ("1500rpm", "3000rpm", True),
        ("10mg", "20mg", True),
        ("500ns", "800ns", True),
        ("80%", "90%", True),
        ("110kV设备", "110kV设备说明", False),
        ("100mm标准件", "100mm标准件", False),
    ],
)
def test_spec_diff_veto_standard_si_and_metric_units(tag_a: str, tag_b: str, expected: bool) -> None:
    """验证扩展后的标准 SI/工程/公制量纲准确识别规格差异并保持同规格放行。"""
    assert spec_diff_veto(tag_a, tag_b) is expected


# ---------------------------------------------------------------------------
# [P1-8] DAG 编译器 on_unavailable 端口校验、fail_closed 禁令与未挂接节点拦截
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _FailClosedOperatorSpec(OperatorSpec):
    """带 fail_closed 属性的测试算子规格。"""

    fail_closed: bool = True


def test_compiler_rejects_fallback_port_mismatch_and_output_mismatch() -> None:
    """验证 on_unavailable: {use: target} 降级目标与下游消费者或出口类型不兼容时拦截 40025。"""
    registry = ensure_builtin_operators_registered()

    # 1. ranked 降级到 plan(query_plan/v1)，下游 evidence 期望 ranked_list/v1 -> 40025
    bad_fallback_downstream: dict[str, Any] = {
        "kind": "retrieve",
        "name": "bad-fallback-downstream",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "ranked",
                "op": "rank.dpp@1.0.0",
                "from": "bm25",
                "on_unavailable": {"use": "plan"},
            },
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "ranked"},
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc_down:
        compile_pipeline(bad_fallback_downstream, registry=registry)
    assert exc_down.value.status_code == 400
    assert exc_down.value.custom_code == 40025

    # 2. 出口节点 evidence(evidence_set/v1) 降级到 bm25(ranked_list/v1) -> 40025
    bad_fallback_output: dict[str, Any] = {
        "kind": "retrieve",
        "name": "bad-fallback-output",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "evidence",
                "op": "evidence.pack@1.0.0",
                "from": "bm25",
                "on_unavailable": {"use": "bm25"},
            },
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc_out:
        compile_pipeline(bad_fallback_output, registry=registry)
    assert exc_out.value.status_code == 400
    assert exc_out.value.custom_code == 40025


def test_compiler_forbids_on_unavailable_on_fail_closed_operator() -> None:
    """验证标记 fail_closed=True 的算子禁止配置 skip 或 use 降级策略（40025）。"""
    registry = OperatorRegistry()
    ensure_builtin_operators_registered(registry)
    registry.register(
        _FailClosedOperatorSpec(
            op_id="security.gate@1.0.0",
            kind="retrieve",
            input_types=("ranked_list/v1",),
            output_type="ranked_list/v1",
            description="强制关闭失败门控测试算子",
            fail_closed=True,
        ),
    )
    registry.register(
        OperatorSpec(
            op_id="policy.guard@1.0.0",
            kind="retrieve",
            input_types=("ranked_list/v1",),
            output_type="ranked_list/v1",
            description="通过默认参数声明 fail_closed 的测试算子",
            default_params={"fail_closed": True},
        ),
    )

    for op_id, policy in [
        ("security.gate@1.0.0", "skip"),
        ("security.gate@1.0.0", {"use": "bm25"}),
        ("policy.guard@1.0.0", "skip"),
    ]:
        pipeline_def: dict[str, Any] = {
            "kind": "retrieve",
            "name": "fail-closed-violation",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
                {
                    "id": "gate",
                    "op": op_id,
                    "from": "bm25",
                    "on_unavailable": policy,
                },
                {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "gate"},
            ],
            "output": "evidence",
        }
        with pytest.raises(CustomException) as exc:
            compile_pipeline(pipeline_def, registry=registry)
        assert exc.value.status_code == 400
        assert exc.value.custom_code in (40021, 40025)


def test_compiler_rejects_on_unavailable_skip_on_scalar_port() -> None:
    """验证标量端口算子（query_plan/v1、evidence_set/v1 等）禁止配置 on_unavailable: skip（40025）。"""
    registry = ensure_builtin_operators_registered()
    scalar_skip_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "scalar-skip-violation",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input", "on_unavailable": "skip"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "bm25"},
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc:
        compile_pipeline(scalar_skip_def, registry=registry)
    assert exc.value.status_code == 400
    assert exc.value.custom_code == 40025


def test_compiler_rejects_unrooted_fallback_node_and_omitted_from() -> None:
    """验证未挂接入口的降级目标无法绕过 40029，且非入口算子省略 from 无法绕过 40025。"""
    registry = ensure_builtin_operators_registered()

    # 1. unrooted_fallback 显式声明 from: [] 且仅作为 ranked 的降级目标 -> 不应被 forward_adj 误放行，必须报 40029
    unrooted_fallback_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "unrooted-fallback",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "dense", "op": "recall.dense@1.0.0", "from": "plan"},
            {"id": "unrooted_fallback", "op": "recall.bm25@1.0.0", "from": []},
            {
                "id": "ranked",
                "op": "rank.dpp@1.0.0",
                "from": "dense",
                "on_unavailable": {"use": "unrooted_fallback"},
            },
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "ranked"},
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc_unrooted:
        compile_pipeline(unrooted_fallback_def, registry=registry)
    assert exc_unrooted.value.status_code == 400
    assert exc_unrooted.value.custom_code == 40029

    # 2. 非入口算子省略 from 字段 -> 必须拦截 40025，禁止跳过端口兼容性检查
    omitted_from_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "omitted-from",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "missing_from_node", "op": "recall.bm25@1.0.0"},
            {"id": "fused", "op": "fusion.rrf@1.0.0", "from": ["missing_from_node"]},
            {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "fused"},
        ],
        "output": "evidence",
    }
    with pytest.raises(CustomException) as exc_omitted:
        compile_pipeline(omitted_from_def, registry=registry)
    assert exc_omitted.value.status_code == 400
    assert exc_omitted.value.custom_code == 40025
