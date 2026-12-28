# -*- coding: utf-8 -*-
"""测试用 PDF 构造工具：合法 CID/ToUnicode 中文文本页、扫描页、加密 PDF 与矢量表格 PDF。"""

from __future__ import annotations

import io
import zlib
from collections.abc import Sequence

import pikepdf


def _encode_ucs2_hex(text: str) -> bytes:
    return b"<" + text.encode("utf-16-be").hex().upper().encode("ascii") + b">"


def _build_tounicode_cmap_stream(lines: Sequence[str]) -> bytes:
    unique_chars = sorted({ch for line in lines for ch in line})
    blocks: list[str] = []
    chunk_size = 100
    for idx in range(0, len(unique_chars), chunk_size):
        chunk = unique_chars[idx : idx + chunk_size]
        lines_out = [f"{len(chunk)} beginbfchar"]
        for ch in chunk:
            code = ch.encode("utf-16-be").hex().upper()
            lines_out.append(f"<{code}> <{code}>")
        lines_out.append("endbfchar")
        blocks.append("\n".join(lines_out))
    cmap = (
        "/CIDInit /ProcSet findresource begin\n"
        "12 dict begin\n"
        "begincmap\n"
        "/CIDSystemInfo << /Registry (Adobe) /Ordering (UCS) /Supplement 0 >> def\n"
        "/CMapName /Adobe-Identity-UCS def\n"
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
    out.extend(f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii"))
    return bytes(out)


def build_text_and_scan_pdf(
    pages: Sequence[Sequence[str] | None],
    *,
    password: str | None = None,
) -> bytes:
    """构造多页 PDF；每页为文本行列表，``None`` 表示仅含图像的扫描页。"""
    text_lines = [line for page in pages if page is not None for line in page]
    cmap_compressed = zlib.compress(_build_tounicode_cmap_stream(text_lines))
    objects: list[bytes] = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"",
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
        f"<< /Length {len(cmap_compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + cmap_compressed + b"\nendstream",
    ]
    page_ids: list[int] = []
    next_id = 7
    page_specs: list[tuple[int, int | None, Sequence[str] | None]] = []
    for lines in pages:
        page_id = next_id
        content_id = next_id + 1
        img_id: int | None = None
        next_id += 2
        if lines is None:
            img_id = next_id
            next_id += 1
        page_ids.append(page_id)
        page_specs.append((content_id, img_id, lines))

    kids_ref = " ".join(f"{pid} 0 R" for pid in page_ids).encode("ascii")
    objects[1] = b"<< /Type /Pages /Kids [ " + kids_ref + b" ] /Count " + str(len(pages)).encode("ascii") + b" >>"

    all_objects: list[bytes] = list(objects[:6])
    # Re-number content/page/image objects in the same order as page_specs.
    page_id_iter = iter(page_ids)
    for idx, (content_id, img_id, lines) in enumerate(page_specs, start=1):
        page_id = next(page_id_iter)
        while len(all_objects) + 1 < page_id:
            all_objects.append(b"<< >>")
        if lines is None:
            assert img_id is not None
            all_objects.append(
                (
                    f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im{idx} {img_id} 0 R >> >> /Contents {content_id} 0 R >>"
                ).encode("ascii"),
            )
            content_stream = f"q 595 0 0 842 0 0 cm /Im{idx} Do Q\n".encode("ascii")
            all_objects.append(
                f"<< /Length {len(content_stream)} >>\nstream\n".encode("ascii") + content_stream + b"\nendstream",
            )
            img_payload = f"scan-page-{idx}".encode("ascii") + b"\xff\x00\x00"
            all_objects.append(
                (
                    f"<< /Type /XObject /Subtype /Image /Width 1 /Height 1 /BitsPerComponent 8 /ColorSpace /DeviceRGB /Length {len(img_payload)} >>\nstream\n"
                ).encode("ascii")
                + img_payload
                + b"\nendstream",
            )
        else:
            all_objects.append(
                (f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 3 0 R >> >> /Contents {content_id} 0 R >>").encode("ascii"),
            )
            ops: list[bytes] = [b"BT /F1 12 Tf 72 720 Td 0 Tr"]
            for line_idx, line in enumerate(lines):
                if line_idx > 0:
                    ops.append(b"0 -24 Td")
                ops.append(_encode_ucs2_hex(line) + b" Tj")
            ops.append(b"ET\n")
            compressed = zlib.compress(b"\n".join(ops))
            all_objects.append(
                f"<< /Length {len(compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + compressed + b"\nendstream",
            )

    raw = _assemble_pdf_bytes(all_objects)
    if password:
        return encrypt_pdf(raw, password)
    return raw


def encrypt_pdf(raw: bytes, password: str) -> bytes:
    """使用 pikepdf 对 PDF 施加用户/属主密码加密。"""
    with pikepdf.open(io.BytesIO(raw)) as pdf:
        out = io.BytesIO()
        pdf.save(
            out,
            encryption=pikepdf.Encryption(owner=password, user=password, R=4),
        )
        return out.getvalue()


def build_pdf_with_invisible_layer(*, visible_text: str, invisible_text: str) -> bytes:
    """使用 pikepdf 构造含可见正文与 ``3 Tr`` 不可见 OCR 文本层的单页 PDF。"""
    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    font = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name.Helvetica)
    page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=font))
    escaped_visible = visible_text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    escaped_invisible = invisible_text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    page.Contents = pdf.make_stream(
        (f"BT /F1 14 Tf 72 720 Td 0 Tr ({escaped_visible}) Tj ET\nq BT /F1 12 Tf 3 Tr 72 680 Td ({escaped_invisible}) Tj ET Q\n").encode("latin-1"),
    )
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def build_pdf_with_vector_table(
    rows: Sequence[Sequence[str]],
    *,
    merges: Sequence[tuple[int, int, int, int]] = (),
    title: str = "数字PDF规程定值表",
    row_height: float = 30.0,
) -> bytes:
    """构造含中文 Type0/ToUnicode 文本与矢量线框合并表的单页数字 PDF。"""
    num_rows = len(rows)
    num_cols = max((len(row) for row in rows), default=0)
    if num_rows <= 0 or num_cols <= 0:
        raise ValueError("rows 必须为非空二维矩阵")
    x0 = 60.0
    x1 = 540.0
    cell_w = (x1 - x0) / num_cols
    table_top = 790.0
    table_bottom = table_top - row_height * num_rows
    if table_bottom <= 40.0:
        raise ValueError("矢量表格行数超出单页高度，请减小 row_height")

    owner: dict[tuple[int, int], tuple[int, int]] = {(r, c): (r, c) for r in range(num_rows) for c in range(num_cols)}
    span_by_anchor: dict[tuple[int, int], tuple[int, int]] = {}
    for r, c, row_span, col_span in merges:
        rs = max(1, row_span)
        cs = max(1, col_span)
        if r < 0 or c < 0 or r >= num_rows or c >= num_cols:
            continue
        rs = min(rs, num_rows - r)
        cs = min(cs, num_cols - c)
        span_by_anchor[(r, c)] = (rs, cs)
        for dr in range(rs):
            for dc in range(cs):
                owner[(r + dr, c + dc)] = (r, c)

    def _line(ax: float, ay: float, bx: float, by: float) -> str:
        return f"{ax:.2f} {ay:.2f} m {bx:.2f} {by:.2f} l S"

    line_ops: list[str] = ["0.8 w"]
    line_ops.append(_line(x0, table_top, x1, table_top))
    line_ops.append(_line(x0, table_bottom, x1, table_bottom))
    line_ops.append(_line(x0, table_bottom, x0, table_top))
    line_ops.append(_line(x1, table_bottom, x1, table_top))
    for r in range(1, num_rows):
        y = table_top - r * row_height
        c = 0
        while c < num_cols:
            if owner[(r - 1, c)] == owner[(r, c)]:
                c += 1
                continue
            start_c = c
            while c + 1 < num_cols and owner[(r - 1, c + 1)] != owner[(r, c + 1)]:
                c += 1
            line_ops.append(_line(x0 + start_c * cell_w, y, x0 + (c + 1) * cell_w, y))
            c += 1
    for c in range(1, num_cols):
        x = x0 + c * cell_w
        r = 0
        while r < num_rows:
            if owner[(r, c - 1)] == owner[(r, c)]:
                r += 1
                continue
            start_r = r
            while r + 1 < num_rows and owner[(r + 1, c - 1)] != owner[(r + 1, c)]:
                r += 1
            line_ops.append(_line(x, table_top - start_r * row_height, x, table_top - (r + 1) * row_height))
            r += 1

    text_entries: list[tuple[float, float, str]] = [(240.0, table_top + 28.0, title)]
    for r in range(num_rows):
        for c in range(num_cols):
            if owner[(r, c)] != (r, c):
                continue
            raw_cell = str(rows[r][c]) if c < len(rows[r]) and rows[r][c] is not None else ""
            if not raw_cell.strip():
                continue
            text_entries.append((x0 + c * cell_w + 6.0, table_top - r * row_height - row_height * 0.65, raw_cell))

    all_lines = [text for _x, _y, text in text_entries]
    cmap_compressed = zlib.compress(_build_tounicode_cmap_stream(all_lines))
    content_ops = line_ops[:]
    for tx, ty, text in text_entries:
        content_ops.append(f"BT /F1 12 Tf {tx:.2f} {ty:.2f} Td {_encode_ucs2_hex(text).decode('ascii')} Tj ET")
    content_stream = zlib.compress(("\n".join(content_ops) + "\n").encode("ascii"))

    objects: list[bytes] = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [ 7 0 R ] /Count 1 >>",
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
        f"<< /Length {len(cmap_compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + cmap_compressed + b"\nendstream",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 3 0 R >> >> /Contents 8 0 R >>",
        f"<< /Length {len(content_stream)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + content_stream + b"\nendstream",
    ]
    return _assemble_pdf_bytes(objects)
