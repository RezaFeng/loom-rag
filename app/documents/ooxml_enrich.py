# -*- coding: utf-8 -*-
# @Time    : 2026-12-30 11:10:00
# @Author  : yangyuexiong
# @File    : ooxml_enrich.py
"""OOXML 零成本结构化直提器：基于 lxml 从 DOCX/XLSX/PPTX 包提取原生图表缓存数值与 OMML 公式 LaTeX。"""

from __future__ import annotations

import io
import posixpath
import re
import zipfile
from dataclasses import dataclass
from typing import Any

from loguru import logger
from lxml import etree as lxml_etree

_CHART_MEMBER_PATTERN = re.compile(r"^(?:word|xl|ppt)/charts/chart\d*\.xml$", re.IGNORECASE)
_SLIDE_MEMBER_PATTERN = re.compile(r"^ppt/slides/slide(\d+)\.xml$", re.IGNORECASE)
_NATURAL_NUM_PATTERN = re.compile(r"(\d+)")
_UNSAFE_XML_DECL_PATTERN = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)

_MAX_MEMBER_BYTES = 8 * 1024 * 1024
_ZIP_CHUNK_SIZE = 65536

_NS_CHART = "http://schemas.openxmlformats.org/drawingml/2006/chart"
_NS_DRAWING = "http://schemas.openxmlformats.org/drawingml/2006/main"
_NS_MATH = "http://schemas.openxmlformats.org/officeDocument/2006/math"
_NS_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_NS_WORD = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
_NS_SPREADSHEET = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"

_CHART_NS_MAP: dict[str, str] = {"c": _NS_CHART, "a": _NS_DRAWING, "r": _NS_REL}
_MATH_NS_MAP: dict[str, str] = {"m": _NS_MATH}


@dataclass(frozen=True, slots=True)
class EnrichedChartItem:
    """带精确页码与前文锚点的 OOXML 原生图表直提结果。"""

    title: str
    rows: list[list[str]]
    page_no: int = 1
    anchor_text: str = ""


@dataclass(frozen=True, slots=True)
class EnrichedMathItem:
    """带精确页码与前文锚点的 OOXML 复杂 OMML 公式直提结果。"""

    latex: str
    page_no: int = 1
    anchor_text: str = ""


_COMPLEX_OMATH_TAGS: frozenset[str] = frozenset({"f", "sSup", "sSub", "sSubSup", "rad", "nary"})
_NARY_LATEX_MAP: dict[str, str] = {
    "∑": r"\sum",
    "∫": r"\int",
    "∬": r"\iint",
    "∭": r"\iiint",
    "∮": r"\oint",
    "∏": r"\prod",
    "⋃": r"\bigcup",
    "⋂": r"\bigcap",
}
_ACCENT_LATEX_MAP: dict[str, str] = {
    "^": r"\hat",
    "̂": r"\hat",
    "~": r"\tilde",
    "̃": r"\tilde",
    "¯": r"\bar",
    "̄": r"\bar",
    "→": r"\vec",
    "⃗": r"\vec",
    "˙": r"\dot",
    "̇": r"\dot",
}


def _natural_sort_key(name: str) -> list[int | str]:
    """按自然数字序排序 ZIP 内部路径。"""
    return [int(part) if part.isdigit() else part.lower() for part in _NATURAL_NUM_PATTERN.split(name)]


def _read_zip_member_bounded(zf: zipfile.ZipFile, info: zipfile.ZipInfo, *, max_bytes: int = _MAX_MEMBER_BYTES) -> bytes:
    """流式有界读取单个 ZIP XML 条目，防止单个异常条目耗尽内存。"""
    if info.is_dir() or info.file_size > max_bytes:
        return b""
    chunks: list[bytes] = []
    total = 0
    with zf.open(info, "r") as stream:
        while True:
            chunk = stream.read(_ZIP_CHUNK_SIZE)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                return b""
            chunks.append(chunk)
    return b"".join(chunks)


def _parse_xml_safe(xml_bytes: bytes) -> Any | None:
    """使用禁用实体解析与网络访问的安全 lxml 解析器解析 XML 字节流。"""
    if not xml_bytes or _UNSAFE_XML_DECL_PATTERN.search(xml_bytes[:4096]):
        return None
    parser = lxml_etree.XMLParser(resolve_entities=False, no_network=True, recover=False)
    try:
        return lxml_etree.fromstring(xml_bytes, parser=parser)
    except lxml_etree.XMLSyntaxError:
        return None


def _local_tag(elem: Any) -> str:
    """提取 lxml 元素的本地标签名（剥离 Clark 命名空间前缀）。"""
    tag = getattr(elem, "tag", "")
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _extract_cache_points(container: Any) -> dict[int, str]:
    """从 c:strCache 或 c:numCache 提取按 pt/@idx 索引的点值映射。"""
    points: dict[int, str] = {}
    if container is None:
        return points
    for pt in container.xpath(".//c:strCache/c:pt | .//c:numCache/c:pt", namespaces=_CHART_NS_MAP):
        raw_idx = pt.get("idx")
        try:
            idx = int(raw_idx) if raw_idx is not None else len(points)
        except ValueError:
            idx = len(points)
        val_nodes = pt.xpath("./c:v", namespaces=_CHART_NS_MAP)
        if not val_nodes:
            continue
        val_text = "".join(val_nodes[0].itertext()).strip()
        if val_text:
            points[idx] = val_text
    return points


def _parse_chart_xml(root: Any) -> tuple[str, list[list[str]]] | None:
    """将单个 OOXML chart XML 根节点解析为 ``(chart_title, rows)`` 二维表。"""
    title_parts = [t.strip() for t in root.xpath(".//c:title//a:t/text() | .//c:title//c:v/text()", namespaces=_CHART_NS_MAP) if t and t.strip()]
    title = "".join(title_parts).strip()

    series_nodes = root.xpath(".//c:plotArea//c:ser", namespaces=_CHART_NS_MAP)
    if not series_nodes:
        return None

    categories: dict[int, str] = {}
    series_names: list[str] = []
    series_values: list[dict[int, str]] = []
    all_indices: set[int] = set()

    for ser_idx, ser in enumerate(series_nodes, start=1):
        tx_vals = [t.strip() for t in ser.xpath("./c:tx//c:v/text()", namespaces=_CHART_NS_MAP) if t and t.strip()]
        ser_name = tx_vals[0] if tx_vals else f"系列{ser_idx}"

        cat_nodes = ser.xpath("./c:cat | ./c:xVal", namespaces=_CHART_NS_MAP)
        if cat_nodes:
            cat_pts = _extract_cache_points(cat_nodes[0])
            for k, v in cat_pts.items():
                categories.setdefault(k, v)
                all_indices.add(k)

        val_nodes = ser.xpath("./c:val | ./c:yVal", namespaces=_CHART_NS_MAP)
        val_pts = _extract_cache_points(val_nodes[0]) if val_nodes else {}
        if not val_pts:
            continue
        all_indices.update(val_pts.keys())
        series_names.append(ser_name)
        series_values.append(val_pts)

    if not series_values or not all_indices:
        return None

    sorted_indices = sorted(all_indices)
    rows: list[list[str]] = [["类别", *series_names]]
    for idx in sorted_indices:
        cat_label = categories.get(idx, str(idx + 1))
        row = [cat_label, *(vals.get(idx, "") for vals in series_values)]
        if any(cell.strip() for cell in row[1:]):
            rows.append(row)

    if len(rows) <= 1:
        return None
    return title, rows


def _parse_rels_map(zf: zipfile.ZipFile, info_by_name: dict[str, zipfile.ZipInfo], rels_path: str) -> dict[str, str]:
    """解析 OPC ``*.rels`` 文件并返回 ``{rId: 规范化 ZIP 内路径}`` 映射。"""
    info = info_by_name.get(rels_path)
    if info is None:
        return {}
    root = _parse_xml_safe(_read_zip_member_bounded(zf, info))
    if root is None:
        return {}
    rels_dir = posixpath.dirname(rels_path)
    owner_dir = posixpath.dirname(rels_dir) if posixpath.basename(rels_dir) == "_rels" else rels_dir
    mapping: dict[str, str] = {}
    for elem in root:
        if _local_tag(elem) != "Relationship":
            continue
        rid = str(elem.get("Id") or "").strip()
        target = str(elem.get("Target") or "").strip()
        target_mode = str(elem.get("TargetMode") or "").strip().lower()
        if not rid or not target or target_mode == "external":
            continue
        resolved = target.lstrip("/") if target.startswith("/") else posixpath.normpath(posixpath.join(owner_dir, target))
        mapping[rid] = resolved
    return mapping


def _rels_path_for(member_path: str) -> str:
    """返回指定 OPC 成员对应的 ``_rels/<name>.rels`` 路径。"""
    folder = posixpath.dirname(member_path)
    base = posixpath.basename(member_path)
    return posixpath.join(folder, "_rels", f"{base}.rels") if folder else posixpath.join("_rels", f"{base}.rels")


def _paragraph_plain_text(elem: Any) -> str:
    """提取 Word/PPT XML 段落内的可见文本，用于定位相邻节点锚点。"""
    parts = [node.text for node in elem.iter() if _local_tag(node) == "t" and node.text]
    return re.sub(r"\s+", " ", "".join(parts)).strip()


def _resolve_chart_locations_from_zip(
    zf: zipfile.ZipFile,
    info_by_name: dict[str, zipfile.ZipInfo],
) -> dict[str, tuple[int, str]]:
    """基于 OPC 关系图将 ``chart*.xml`` 路径映射到精确 ``(page_no, anchor_text)``。"""
    locations: dict[str, tuple[int, str]] = {}

    # 1) DOCX: 沿 word/document.xml 正文顺序追踪分页符、分节符与前导锚点文本
    if "word/document.xml" in info_by_name:
        doc_rels = _parse_rels_map(zf, info_by_name, "word/_rels/document.xml.rels")
        doc_root = _parse_xml_safe(_read_zip_member_bounded(zf, info_by_name["word/document.xml"]))
        body = next((c for c in doc_root if _local_tag(c) == "body"), None) if doc_root is not None else None
        if body is not None:
            current_page = 1
            has_content_on_page = False
            last_anchor = ""
            for child in body:
                tag = _local_tag(child)
                if tag == "p":
                    has_page_break = any(_local_tag(br) == "br" and (br.get(f"{{{_NS_WORD}}}type") or br.get("type")) == "page" for br in child.iter())
                    if has_page_break and has_content_on_page:
                        current_page += 1
                        has_content_on_page = False
                    for chart_ref in child.xpath(".//c:chart", namespaces=_CHART_NS_MAP):
                        rid = str(chart_ref.get(f"{{{_NS_REL}}}id") or chart_ref.get("id") or "").strip()
                        target = doc_rels.get(rid)
                        if target and target not in locations:
                            locations[target] = (current_page, last_anchor)
                    txt = _paragraph_plain_text(child)
                    if txt:
                        last_anchor = txt
                        has_content_on_page = True
                    p_pr = next((sub for sub in child if _local_tag(sub) == "pPr"), None)
                    if p_pr is not None and any(_local_tag(sub) == "sectPr" for sub in p_pr):
                        current_page += 1
                        has_content_on_page = False
                elif tag == "tbl":
                    for chart_ref in child.xpath(".//c:chart", namespaces=_CHART_NS_MAP):
                        rid = str(chart_ref.get(f"{{{_NS_REL}}}id") or chart_ref.get("id") or "").strip()
                        target = doc_rels.get(rid)
                        if target and target not in locations:
                            locations[target] = (current_page, last_anchor)
                    has_content_on_page = True

    # 2) PPTX: slide{N}.xml -> _rels/slide{N}.xml.rels -> chart*.xml
    for name in sorted(info_by_name.keys(), key=_natural_sort_key):
        m_slide = _SLIDE_MEMBER_PATTERN.match(name)
        if not m_slide:
            continue
        slide_no = max(1, int(m_slide.group(1)))
        slide_rels = _parse_rels_map(zf, info_by_name, _rels_path_for(name))
        for target in slide_rels.values():
            if _CHART_MEMBER_PATTERN.match(target) and target not in locations:
                locations[target] = (slide_no, "")

    # 3) XLSX: workbook.xml 顺序 -> worksheet._rels -> drawing._rels -> chart*.xml
    if "xl/workbook.xml" in info_by_name:
        wb_rels = _parse_rels_map(zf, info_by_name, "xl/_rels/workbook.xml.rels")
        wb_root = _parse_xml_safe(_read_zip_member_bounded(zf, info_by_name["xl/workbook.xml"]))
        if wb_root is not None:
            sheet_elems = wb_root.xpath(".//*[local-name()='sheets']/*[local-name()='sheet']")
            for sheet_idx, sheet_el in enumerate(sheet_elems, start=1):
                rid = str(sheet_el.get(f"{{{_NS_REL}}}id") or sheet_el.get("id") or "").strip()
                sheet_name = str(sheet_el.get("name") or "").strip()
                sheet_path = wb_rels.get(rid)
                if not sheet_path:
                    continue
                sheet_rels = _parse_rels_map(zf, info_by_name, _rels_path_for(sheet_path))
                for rel_target in sheet_rels.values():
                    if _CHART_MEMBER_PATTERN.match(rel_target) and rel_target not in locations:
                        locations[rel_target] = (sheet_idx, sheet_name)
                    elif rel_target.lower().endswith(".xml") and "/drawings/" in rel_target.lower():
                        draw_rels = _parse_rels_map(zf, info_by_name, _rels_path_for(rel_target))
                        for draw_target in draw_rels.values():
                            if _CHART_MEMBER_PATTERN.match(draw_target) and draw_target not in locations:
                                locations[draw_target] = (sheet_idx, sheet_name)

    return locations


def extract_ooxml_chart_items(raw_bytes: bytes) -> list[EnrichedChartItem]:
    """扫描 OOXML 容器内图表并按 OPC 关系图解析精确页码（幻灯片/工作表/Word 逻辑页）与前文锚点。"""
    if not raw_bytes:
        return []
    results: list[EnrichedChartItem] = []
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            info_by_name = {info.filename: info for info in zf.infolist() if not info.is_dir()}
            locations = _resolve_chart_locations_from_zip(zf, info_by_name)
            chart_infos = [info for name, info in info_by_name.items() if _CHART_MEMBER_PATTERN.match(name)]
            chart_infos.sort(key=lambda info: (locations.get(info.filename, (1, ""))[0], _natural_sort_key(info.filename)))
            for info in chart_infos:
                xml_bytes = _read_zip_member_bounded(zf, info)
                root = _parse_xml_safe(xml_bytes)
                if root is None:
                    continue
                parsed = _parse_chart_xml(root)
                if parsed is None:
                    continue
                chart_title, chart_rows = parsed
                page_no, anchor_text = locations.get(info.filename, (1, ""))
                results.append(EnrichedChartItem(title=chart_title, rows=chart_rows, page_no=page_no, anchor_text=anchor_text))
    except Exception as exc:  # noqa: BLE001
        logger.debug("OOXML 图表直提跳过: {}", exc)
    return results


def extract_ooxml_chart_tables(raw_bytes: bytes) -> list[tuple[str, list[list[str]]]]:
    """扫描 OOXML 容器内 ``(word|xl|ppt)/charts/chart*.xml`` 并提取图表标题与数值二维表。"""
    return [(item.title, item.rows) for item in extract_ooxml_chart_items(raw_bytes)]


def _find_math_child(elem: Any, local_name: str) -> Any | None:
    """查找指定本地名（OMML 命名空间）的直接子元素。"""
    for child in elem:
        if _local_tag(child) == local_name:
            return child
    return None


def _find_math_attr(elem: Any, attr_local_name: str) -> str:
    """读取 OMML 元素的属性（兼容带命名空间与无命名空间写法）。"""
    if elem is None:
        return ""
    val = elem.get(f"{{{_NS_MATH}}}{attr_local_name}") or elem.get(attr_local_name)
    return str(val).strip() if val is not None else ""


def _wrap_script_base(base: str) -> str:
    """为上下标底数在包含多字符或运算符时自动补全花括号。"""
    cleaned = base.strip()
    if len(cleaned) <= 1 or (cleaned.startswith("{") and cleaned.endswith("}")):
        return cleaned
    return f"{{{cleaned}}}"


def _omath_elem_to_latex(elem: Any) -> str:
    """递归将 OMML XML 节点转换为规范 LaTeX 表达式。"""
    tag = _local_tag(elem)
    if tag == "t":
        return str(elem.text or "")
    if tag == "r":
        return "".join(str(t.text or "") for t in elem.xpath("./m:t", namespaces=_MATH_NS_MAP))
    if tag == "f":
        num_el = _find_math_child(elem, "num")
        den_el = _find_math_child(elem, "den")
        num = _omath_elem_to_latex(num_el).strip() if num_el is not None else ""
        den = _omath_elem_to_latex(den_el).strip() if den_el is not None else ""
        return f"\\frac{{{num}}}{{{den}}}"
    if tag == "sSup":
        base_el = _find_math_child(elem, "e")
        sup_el = _find_math_child(elem, "sup")
        base = _wrap_script_base(_omath_elem_to_latex(base_el)) if base_el is not None else ""
        sup = _omath_elem_to_latex(sup_el).strip() if sup_el is not None else ""
        return f"{base}^{{{sup}}}"
    if tag == "sSub":
        base_el = _find_math_child(elem, "e")
        sub_el = _find_math_child(elem, "sub")
        base = _wrap_script_base(_omath_elem_to_latex(base_el)) if base_el is not None else ""
        sub = _omath_elem_to_latex(sub_el).strip() if sub_el is not None else ""
        return f"{base}_{{{sub}}}"
    if tag == "sSubSup":
        base_el = _find_math_child(elem, "e")
        sub_el = _find_math_child(elem, "sub")
        sup_el = _find_math_child(elem, "sup")
        base = _wrap_script_base(_omath_elem_to_latex(base_el)) if base_el is not None else ""
        sub = _omath_elem_to_latex(sub_el).strip() if sub_el is not None else ""
        sup = _omath_elem_to_latex(sup_el).strip() if sup_el is not None else ""
        return f"{base}_{{{sub}}}^{{{sup}}}"
    if tag == "rad":
        deg_el = _find_math_child(elem, "deg")
        e_el = _find_math_child(elem, "e")
        deg = _omath_elem_to_latex(deg_el).strip() if deg_el is not None else ""
        inner = _omath_elem_to_latex(e_el).strip() if e_el is not None else ""
        return f"\\sqrt[{deg}]{{{inner}}}" if deg else f"\\sqrt{{{inner}}}"
    if tag == "nary":
        pr_el = _find_math_child(elem, "naryPr")
        chr_el = _find_math_child(pr_el, "chr") if pr_el is not None else None
        op_char = _find_math_attr(chr_el, "val") or "∑"
        op_latex = _NARY_LATEX_MAP.get(op_char, op_char)
        sub_el = _find_math_child(elem, "sub")
        sup_el = _find_math_child(elem, "sup")
        e_el = _find_math_child(elem, "e")
        sub = _omath_elem_to_latex(sub_el).strip() if sub_el is not None else ""
        sup = _omath_elem_to_latex(sup_el).strip() if sup_el is not None else ""
        body = _omath_elem_to_latex(e_el).strip() if e_el is not None else ""
        out = op_latex
        if sub:
            out += f"_{{{sub}}}"
        if sup:
            out += f"^{{{sup}}}"
        return f"{out} {body}".strip()
    if tag == "d":
        pr_el = _find_math_child(elem, "dPr")
        beg_el = _find_math_child(pr_el, "begChr") if pr_el is not None else None
        end_el = _find_math_child(pr_el, "endChr") if pr_el is not None else None
        beg = _find_math_attr(beg_el, "val") if beg_el is not None else "("
        end = _find_math_attr(end_el, "val") if end_el is not None else ")"
        inner_items = [_omath_elem_to_latex(child).strip() for child in elem if _local_tag(child) == "e"]
        return f"{beg}{', '.join(inner_items)}{end}"
    if tag == "acc":
        pr_el = _find_math_child(elem, "accPr")
        chr_el = _find_math_child(pr_el, "chr") if pr_el is not None else None
        acc_char = _find_math_attr(chr_el, "val") or "^"
        acc_cmd = _ACCENT_LATEX_MAP.get(acc_char, r"\hat")
        e_el = _find_math_child(elem, "e")
        inner = _omath_elem_to_latex(e_el).strip() if e_el is not None else ""
        return f"{acc_cmd}{{{inner}}}"
    if tag == "bar":
        e_el = _find_math_child(elem, "e")
        inner = _omath_elem_to_latex(e_el).strip() if e_el is not None else ""
        return f"\\overline{{{inner}}}"
    if tag == "func":
        fname_el = _find_math_child(elem, "fName")
        e_el = _find_math_child(elem, "e")
        fname = _omath_elem_to_latex(fname_el).strip() if fname_el is not None else ""
        inner = _omath_elem_to_latex(e_el).strip() if e_el is not None else ""
        return f"{fname}({inner})" if fname else inner
    if tag in ("limLow", "limUpp"):
        e_el = _find_math_child(elem, "e")
        lim_el = _find_math_child(elem, "lim")
        base = _omath_elem_to_latex(e_el).strip() if e_el is not None else ""
        lim = _omath_elem_to_latex(lim_el).strip() if lim_el is not None else ""
        op = "_" if tag == "limLow" else "^"
        return f"{base}{op}{{{lim}}}" if lim else base
    if tag.endswith("Pr"):
        return ""
    return "".join(_omath_elem_to_latex(child) for child in elem)


def _has_complex_omath_structure(omath_elem: Any) -> bool:
    """判断 ``<m:oMath>`` 节点是否包含分式、上下标、根式或求和积分等复杂结构。"""
    return any(_local_tag(desc) in _COMPLEX_OMATH_TAGS for desc in omath_elem.iter())


def _extract_omath_from_root(root: Any) -> list[str]:
    """从单个 XML 根节点提取全部顶层复杂 ``<m:oMath>`` 的规范 LaTeX 字符串。"""
    formulas: list[str] = []
    for omath in root.xpath(".//m:oMath", namespaces=_MATH_NS_MAP):
        parent = omath.getparent()
        is_nested = False
        while parent is not None:
            if _local_tag(parent) == "oMath":
                is_nested = True
                break
            parent = parent.getparent()
        if is_nested or not _has_complex_omath_structure(omath):
            continue
        latex = _omath_elem_to_latex(omath).strip()
        if latex:
            formulas.append(latex)
    return formulas


def extract_ooxml_omath_items(raw_bytes: bytes) -> list[EnrichedMathItem]:
    """扫描 OOXML 复杂 ``<m:oMath>`` 公式并附带精确逻辑页码（Word 分页/PPT 幻灯片）与前文锚点。"""
    if not raw_bytes:
        return []
    items: list[EnrichedMathItem] = []
    seen: set[tuple[int, str]] = set()
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
            info_by_name = {info.filename: info for info in zf.infolist() if not info.is_dir()}
            if "word/document.xml" in info_by_name:
                xml_bytes = _read_zip_member_bounded(zf, info_by_name["word/document.xml"])
                if b"oMath" in xml_bytes:
                    root = _parse_xml_safe(xml_bytes)
                    body = next((c for c in root if _local_tag(c) == "body"), None) if root is not None else None
                    if body is not None:
                        current_page = 1
                        has_content_on_page = False
                        last_anchor = ""
                        for child in body:
                            tag = _local_tag(child)
                            if tag == "p":
                                has_page_break = any(
                                    _local_tag(br) == "br" and (br.get(f"{{{_NS_WORD}}}type") or br.get("type")) == "page" for br in child.iter()
                                )
                                if has_page_break and has_content_on_page:
                                    current_page += 1
                                    has_content_on_page = False
                                for latex in _extract_omath_from_root(child):
                                    key = (current_page, latex)
                                    if key not in seen:
                                        seen.add(key)
                                        items.append(EnrichedMathItem(latex=latex, page_no=current_page, anchor_text=last_anchor))
                                txt = _paragraph_plain_text(child)
                                if txt:
                                    last_anchor = txt
                                    has_content_on_page = True
                                p_pr = next((sub for sub in child if _local_tag(sub) == "pPr"), None)
                                if p_pr is not None and any(_local_tag(sub) == "sectPr" for sub in p_pr):
                                    current_page += 1
                                    has_content_on_page = False
                            elif tag == "tbl":
                                for latex in _extract_omath_from_root(child):
                                    key = (current_page, latex)
                                    if key not in seen:
                                        seen.add(key)
                                        items.append(EnrichedMathItem(latex=latex, page_no=current_page, anchor_text=last_anchor))
                                has_content_on_page = True

            slide_infos = [info for name, info in info_by_name.items() if _SLIDE_MEMBER_PATTERN.match(name)]
            slide_infos.sort(key=lambda info: _natural_sort_key(info.filename))
            for info in slide_infos:
                xml_bytes = _read_zip_member_bounded(zf, info)
                if b"oMath" not in xml_bytes:
                    continue
                root = _parse_xml_safe(xml_bytes)
                if root is None:
                    continue
                m_slide = _SLIDE_MEMBER_PATTERN.match(info.filename)
                slide_no = max(1, int(m_slide.group(1))) if m_slide else 1
                for latex in _extract_omath_from_root(root):
                    key = (slide_no, latex)
                    if key not in seen:
                        seen.add(key)
                        items.append(EnrichedMathItem(latex=latex, page_no=slide_no, anchor_text=""))
    except Exception as exc:  # noqa: BLE001
        logger.debug("OOXML 公式直提跳过: {}", exc)
    return items


def extract_ooxml_omath_latex(raw_bytes: bytes) -> list[str]:
    """扫描 OOXML 文档内含复杂结构的 ``<m:oMath>`` 公式并转写为去重保序的 LaTeX 列表。"""
    formulas: list[str] = []
    seen: set[str] = set()
    for item in extract_ooxml_omath_items(raw_bytes):
        if item.latex not in seen:
            seen.add(item.latex)
            formulas.append(item.latex)
    return formulas


__all__ = [
    "EnrichedChartItem",
    "EnrichedMathItem",
    "extract_ooxml_chart_items",
    "extract_ooxml_chart_tables",
    "extract_ooxml_omath_items",
    "extract_ooxml_omath_latex",
]
