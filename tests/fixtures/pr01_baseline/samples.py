# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:55:00
# @Author  : yangyuexiong
# @File    : samples.py
"""PR01 固定回归样本加载器、原生中文 PDF（页框内完整 CID/ToUnicode）与越界/坏字形/扫描诊断样本生成器。"""

import json
import zlib
from pathlib import Path
from typing import Any

FIXTURE_DIR = Path(__file__).resolve().parent

BASELINE_TENANT_ID = "tenant-baseline"
BASELINE_AUTHORIZED_KB_ID = "kb-alpha"
BASELINE_UNAUTHORIZED_KB_ID = "kb-bravo"

BASELINE_MD_CLIENT_DOC_ID = "std-iso-27001"
BASELINE_MD_TITLE = "ISO/IEC 27001-2022 信息安全管理体系要求"

BASELINE_BRAVO_CLIENT_DOC_ID = "std-bravo-internal"
BASELINE_BRAVO_TITLE = "ISO/IEC 27001-2022 专项合规评估内部细则"

BASELINE_PDF_CLIENT_DOC_ID = "std-gbt-35273"
BASELINE_PDF_TITLE = "GB/T 35273-2020 个人信息安全规范"

BASELINE_PDF_MEDIABOX: tuple[float, float, float, float] = (0.0, 0.0, 595.0, 842.0)

BASELINE_PDF_PAGES: tuple[tuple[str, ...], ...] = (
    (
        "GB/T 35273-2020 个人信息安全规范",
        "第1章 范围",
        "1.1 本标准规定了",
        "开展收集、保存、使用、共享、转让、公开披露个人信息活动的基本原则与安全要求。",
    ),
    (
        "第5章 个人信息收集",
        "5.4 征得授权同意的例外",
        "在履行法律法规规定的义务或维护公共安全直接相关的情形下，",
        "个人信息控制者收集个人信息无需征得个人授权同意。",
    ),
)

_NATIVE_CHINESE_PDF_PATH = FIXTURE_DIR / "native_chinese.pdf"


def _encode_ucs2_hex(text: str) -> bytes:
    """将 Unicode 文本编码为 UniGB-UCS2-H 兼容的无 BOM UTF-16BE 十六进制字面量。"""
    return b"<" + text.encode("utf-16-be").hex().upper().encode("ascii") + b">"


def _build_tounicode_cmap_stream(
    pages: tuple[tuple[str, ...], ...],
    *,
    corrupt_to_replacement: bool = False,
) -> bytes:
    """为全部出现字符构造 PDF 1.4 beginbfchar /ToUnicode CMap 流（支持故意损坏映射为 U+FFFD）。"""
    unique_chars = sorted({ch for page in pages for line in page for ch in line})
    blocks: list[str] = []
    chunk_size = 100
    for idx in range(0, len(unique_chars), chunk_size):
        chunk = unique_chars[idx : idx + chunk_size]
        lines = [f"{len(chunk)} beginbfchar"]
        for ch in chunk:
            hex_code = ch.encode("utf-16-be").hex().upper()
            target_hex = "FFFD" if corrupt_to_replacement else hex_code
            lines.append(f"<{hex_code}> <{target_hex}>")
        lines.append("endbfchar")
        blocks.append("\n".join(lines))

    cmap_name = "/Broken-Identity-UCS" if corrupt_to_replacement else "/Adobe-Identity-UCS"
    cmap = (
        "/CIDInit /ProcSet findresource begin\n"
        "12 dict begin\n"
        "begincmap\n"
        "/CIDSystemInfo << /Registry (Adobe) /Ordering (UCS) /Supplement 0 >> def\n"
        f"/CMapName {cmap_name} def\n"
        "/CMapType 2 def\n"
        "1 begincodespacerange\n"
        "<0000> <FFFF>\n"
        "endcodespacerange\n" + "\n".join(blocks) + "\nendcmap\n"
        "CMapName currentdict /CMap defineresource pop\n"
        "end\n"
        "end\n"
    )
    return cmap.encode("ascii")


def _assemble_pdf_bytes(objects: list[bytes]) -> bytes:
    """将 PDF 间接对象列表组装为带精确 xref 表的 PDF 1.4 字节流。"""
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


def _build_cid_chinese_pdf_bytes(
    pages: tuple[tuple[str, ...], ...],
    *,
    font_size: int = 12,
    start_x: int = 56,
    start_y: int = 760,
    line_step: int = 24,
) -> bytes:
    """使用完整 Type0/CIDFontType0/UniGB-UCS2-H 与 /ToUnicode CMap 构造确定性中文 PDF 1.4。"""
    tounicode_bytes = _build_tounicode_cmap_stream(pages)
    tounicode_compressed = zlib.compress(tounicode_bytes)

    page_obj_ids: list[int] = []
    page_specs: list[tuple[int, int, tuple[str, ...]]] = []
    next_id = 7
    for page_lines in pages:
        page_id = next_id
        content_id = next_id + 1
        next_id += 2
        page_obj_ids.append(page_id)
        page_specs.append((page_id, content_id, page_lines))

    kids_ref = " ".join(f"{pid} 0 R" for pid in page_obj_ids).encode("ascii")
    objects: list[bytes] = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [ " + kids_ref + b" ] /Count " + str(len(pages)).encode("ascii") + b" >>",
        b"<< /Type /Font /Subtype /Type0 /BaseFont /STSong-Light /Encoding /UniGB-UCS2-H /DescendantFonts [ 4 0 R ] /ToUnicode 6 0 R >>",
        (
            b"<< /Type /Font /Subtype /CIDFontType0 /BaseFont /STSong-Light "
            b"/CIDSystemInfo << /Registry (Adobe) /Ordering (GB1) /Supplement 4 >> "
            b"/FontDescriptor 5 0 R /DW 1000 >>"
        ),
        (
            b"<< /Type /FontDescriptor /FontName /STSong-Light /Flags 4 "
            b"/FontBBox [ -250 -250 1200 1000 ] /ItalicAngle 0 /Ascent 880 "
            b"/Descent -120 /CapHeight 750 /StemV 80 >>"
        ),
        f"<< /Length {len(tounicode_compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + tounicode_compressed + b"\nendstream",
    ]

    for _page_id, content_id, page_lines in page_specs:
        page_dict = (f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 3 0 R >> >> /Contents {content_id} 0 R >>").encode(
            "ascii"
        )
        objects.append(page_dict)

        ops: list[bytes] = [f"BT /F1 {font_size} Tf {start_x} {start_y} Td 0 Tr".encode("ascii")]
        for line_idx, line in enumerate(page_lines):
            if line_idx > 0:
                ops.append(f"0 -{line_step} Td".encode("ascii"))
            ops.append(_encode_ucs2_hex(line) + b" Tj")
        ops.append(b"ET\n")
        compressed = zlib.compress(b"\n".join(ops))
        objects.append(
            f"<< /Length {len(compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + compressed + b"\nendstream",
        )

    return _assemble_pdf_bytes(objects)


def build_baseline_native_chinese_pdf_bytes() -> bytes:
    """确定性构造全文落在 A4 可见页框内、含完整 CID/ToUnicode 的双页原生中文 PDF 1.4。"""
    return _build_cid_chinese_pdf_bytes(
        BASELINE_PDF_PAGES,
        font_size=12,
        start_x=56,
        start_y=760,
        line_step=24,
    )


def build_right_edge_overflow_chinese_pdf_bytes() -> bytes:
    """构造右侧排版越界反例样本：文字层仍可提取完整目标短语，但尾部“无需征得个人授权同意”超出 595pt 页框。"""
    overflow_pages: tuple[tuple[str, ...], ...] = (
        (
            "第5章 个人信息收集",
            "5.4 征得授权同意的例外",
            "在履行法律法规规定的义务或维护公共安全直接相关的情形下，个人信息控制者收集个人信息无需征得个人授权同意。",
        ),
    )
    return _build_cid_chinese_pdf_bytes(
        overflow_pages,
        font_size=14,
        start_x=180,
        start_y=760,
        line_step=26,
    )


def load_baseline_native_chinese_pdf_bytes() -> bytes:
    """读取仓库内固化的双页原生中文 PDF 样本（tests/fixtures/pr01_baseline/native_chinese.pdf）。"""
    return _NATIVE_CHINESE_PDF_PATH.read_bytes()


def build_broken_tounicode_chinese_pdf_bytes() -> bytes:
    """构造真实挂载 Type0 + Identity-H 字体字典但 /ToUnicode CMap 映射损坏为 U+FFFD 的中文 PDF 诊断样本。"""
    page_lines = BASELINE_PDF_PAGES[0]
    corrupted_tounicode = zlib.compress(_build_tounicode_cmap_stream((page_lines,), corrupt_to_replacement=True))

    ops: list[bytes] = [b"BT /F1 12 Tf 56 760 Td 0 Tr"]
    for line_idx, line in enumerate(page_lines):
        if line_idx > 0:
            ops.append(b"0 -24 Td")
        ops.append(_encode_ucs2_hex(line) + b" Tj")
    ops.append(b"ET\n")
    compressed_content = zlib.compress(b"\n".join(ops))

    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [ 7 0 R ] /Count 1 >>",
        b"<< /Type /Font /Subtype /Type0 /BaseFont /STSong-Light /Encoding /Identity-H /DescendantFonts [ 4 0 R ] /ToUnicode 6 0 R >>",
        (
            b"<< /Type /Font /Subtype /CIDFontType0 /BaseFont /STSong-Light "
            b"/CIDSystemInfo << /Registry (Adobe) /Ordering (Identity) /Supplement 0 >> "
            b"/FontDescriptor 5 0 R /DW 1000 >>"
        ),
        (
            b"<< /Type /FontDescriptor /FontName /STSong-Light /Flags 4 "
            b"/FontBBox [ -250 -250 1200 1000 ] /ItalicAngle 0 /Ascent 880 "
            b"/Descent -120 /CapHeight 750 /StemV 80 >>"
        ),
        f"<< /Length {len(corrupted_tounicode)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + corrupted_tounicode + b"\nendstream",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 3 0 R >> >> /Contents 8 0 R >>",
        f"<< /Length {len(compressed_content)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + compressed_content + b"\nendstream",
    ]
    return _assemble_pdf_bytes(objects)


def build_scanned_chinese_pdf_bytes() -> bytes:
    """构造仅含内嵌位图、零文本算子的纯扫描 PDF 1.4 样本（无视觉提供方时应触发 HTTP 422 / 42201）。"""
    width = 64
    height = 64
    raw_rgb = bytearray()
    for y in range(height):
        for x in range(width):
            if 8 <= x < 56 and (y % 8 < 3):
                raw_rgb.extend((30, 30, 30))
            else:
                raw_rgb.extend((250, 250, 250))
    img_compressed = zlib.compress(bytes(raw_rgb))
    content_stream = zlib.compress(b"q 480 0 0 480 56 260 cm /Im1 Do Q\n")

    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [ 3 0 R ] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im1 4 0 R >> >> /Contents 5 0 R >>",
        (
            f"<< /Type /XObject /Subtype /Image /Width {width} /Height {height} "
            f"/ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /FlateDecode /Length {len(img_compressed)} >>\nstream\n"
        ).encode("ascii")
        + img_compressed
        + b"\nendstream",
        f"<< /Length {len(content_stream)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + content_stream + b"\nendstream",
    ]
    return _assemble_pdf_bytes(objects)


def load_baseline_markdown_v1() -> str:
    """读取固定 Markdown 回归样本 v1 原文。"""
    return (FIXTURE_DIR / "sample_iso27001_v1.md").read_text(encoding="utf-8")


def load_baseline_markdown_v2() -> str:
    """读取固定 Markdown 回归样本 v2 换版原文。"""
    return (FIXTURE_DIR / "sample_iso27001_v2.md").read_text(encoding="utf-8")


def load_baseline_bravo_markdown() -> str:
    """读取隔离测试库 kb-bravo 的专属受控 Markdown 样本原文。"""
    return (FIXTURE_DIR / "sample_bravo_internal.md").read_text(encoding="utf-8")


def load_expected_evidence() -> dict[str, Any]:
    """读取固定回归样本库的结构化预期证据基线。"""
    raw = (FIXTURE_DIR / "expected_evidence.json").read_text(encoding="utf-8")
    parsed: dict[str, Any] = json.loads(raw)
    return parsed


def load_protocol_examples() -> dict[str, Any]:
    """读取 15 场景对外协议请求与响应样例集（REST/MCP/Dify/取消/错误码）。"""
    raw = (FIXTURE_DIR / "protocol_examples.json").read_text(encoding="utf-8")
    parsed: dict[str, Any] = json.loads(raw)
    return parsed
