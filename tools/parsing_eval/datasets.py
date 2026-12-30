# -*- coding: utf-8 -*-
"""公开学术评测集（OmniDocBench / HRDoc / READoc）拉取与标准真值转换器（零业务依赖）。"""

from __future__ import annotations

import hashlib
import json
import re
import time
from pathlib import Path
from typing import Any

import httpx
from bs4 import BeautifulSoup, Tag

from tools.parsing_eval.schema import EvalHeadingNode, GroundTruthSpec

_OMNIDOC_JSON_URL = "https://huggingface.co/datasets/Quivr/OmniDocBench/resolve/main/OmniDocBench.json"
_OMNIDOC_PDF_BASE = "https://huggingface.co/datasets/Quivr/OmniDocBench/resolve/main/ori_pdfs"

_HRDOC_CASES: tuple[tuple[str, str], ...] = (
    ("ACL_2020.acl-main.1", "https://aclanthology.org/2020.acl-main.1.pdf"),
    ("ACL_2020.acl-main.5", "https://aclanthology.org/2020.acl-main.5.pdf"),
    ("NAACL_2021.naacl-main.2", "https://aclanthology.org/2021.naacl-main.2.pdf"),
    ("NAACL_2021.naacl-main.12", "https://aclanthology.org/2021.naacl-main.12.pdf"),
)
_HRDOC_JSON_BASES: tuple[str, ...] = (
    "https://raw.githubusercontent.com/jfma-USTC/HRDoc/main/examples/HRDS",
    "https://raw.githubusercontent.com/jfma-USTC/HRDoc/master/examples/HRDS",
)

_READOC_GITHUB_IDS: tuple[str, ...] = ("100181", "100190149", "100425035", "10075815")
_READOC_ARXIV_IDS: tuple[str, ...] = ("0706.0028", "0707.1301")

_MD_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")
_MD_TABLE_SEP_RE = re.compile(r"^\s*\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?\s*$")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _download_atomic(client: httpx.Client, url: str, target_path: Path, *, expected_sha256: str = "", retries: int = 3) -> str:
    """幂等原子下载单文件（含瞬时断连重试，先写 .tmp 再替换），返回文件 SHA-256。"""
    if target_path.exists() and target_path.stat().st_size > 0:
        cur_sha = _sha256_file(target_path)
        if not expected_sha256 or cur_sha == expected_sha256:
            return cur_sha
    target_path.parent.mkdir(parents=True, exist_ok=True)
    last_exc: Exception | None = None
    for attempt in range(max(1, retries)):
        try:
            resp = client.get(url)
            resp.raise_for_status()
            tmp = target_path.with_suffix(target_path.suffix + ".tmp")
            tmp.write_bytes(resp.content)
            tmp.replace(target_path)
            return _sha256_file(target_path)
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(0.8 * (attempt + 1))
    if last_exc is not None:
        raise last_exc
    return _sha256_file(target_path)


def _select_omnidoc_entries(all_entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """从 OmniDocBench.json 确定性筛选 12 页代表性样本（4 中文合并表 + 4 中文多标题 + 4 英文复合表/多栏）。"""
    zh_tables: list[dict[str, Any]] = []
    zh_titles: list[dict[str, Any]] = []
    en_tables: list[dict[str, Any]] = []

    for item in all_entries:
        pinfo = item.get("page_info") or {}
        img_path = str(pinfo.get("image_path") or "")
        if not img_path:
            continue
        attr = pinfo.get("page_attribute") or {}
        lang = str(attr.get("language") or "").lower()
        dets = [d for d in (item.get("layout_dets") or []) if not d.get("ignore")]
        tables = [d for d in dets if d.get("category_type") == "table" and str(d.get("html") or "").strip()]
        titles = [d for d in dets if d.get("category_type") == "title" and str(d.get("text") or "").strip()]
        has_span = any(("rowspan" in str(t.get("html") or "") or "colspan" in str(t.get("html") or "")) for t in tables)

        is_zh = "chinese" in lang or "zh" in lang
        is_en = "english" in lang or lang == "en"

        if is_zh and tables and has_span and len(dets) >= 4:
            zh_tables.append(item)
        elif is_zh and len(titles) >= 2 and len(dets) >= 5:
            zh_titles.append(item)
        elif is_en and tables and len(titles) >= 1 and len(dets) >= 5:
            en_tables.append(item)

    zh_tables.sort(key=lambda x: str((x.get("page_info") or {}).get("image_path") or ""))
    zh_titles.sort(key=lambda x: str((x.get("page_info") or {}).get("image_path") or ""))
    en_tables.sort(key=lambda x: str((x.get("page_info") or {}).get("image_path") or ""))

    picked: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    for bucket, quota in ((zh_tables, 4), (zh_titles, 4), (en_tables, 4)):
        count = 0
        for item in bucket:
            ip = str((item.get("page_info") or {}).get("image_path") or "")
            if ip in seen_paths:
                continue
            seen_paths.add(ip)
            picked.append(item)
            count += 1
            if count >= quota:
                break
    return picked


def _convert_omnidoc_entry(entry: dict[str, Any], *, pdf_rel_path: str) -> GroundTruthSpec:
    """将单页 OmniDocBench 标注转换为中立 ``GroundTruthSpec``。"""
    pinfo = entry.get("page_info") or {}
    img_path = str(pinfo.get("image_path") or "")
    pdf_name = img_path.rsplit(".", 1)[0] + ".pdf"
    stem = img_path.rsplit(".", 1)[0]
    dets = [d for d in (entry.get("layout_dets") or []) if not d.get("ignore")]
    dets_sorted = sorted(dets, key=lambda d: (d.get("order") is None, int(d.get("order") or 999999), int(d.get("anno_id") or 0)))

    text_parts: list[str] = []
    headings: list[EvalHeadingNode] = []
    tables_html: list[str] = []
    banned_noise: list[str] = []

    for det in dets_sorted:
        cat = str(det.get("category_type") or "")
        txt = str(det.get("text") or "").strip()
        if cat == "title" and txt:
            headings.append(EvalHeadingNode(level=1, title=txt, page_no=1))
            text_parts.append(txt)
        elif cat == "table":
            tbl_html = str(det.get("html") or "").strip()
            if tbl_html:
                tables_html.append(tbl_html)
                soup = BeautifulSoup(tbl_html, "lxml")
                cell_txt = soup.get_text(" ", strip=True)
                if cell_txt:
                    text_parts.append(cell_txt)
        elif cat in {"header", "footer", "page_number"}:
            if len(txt) >= 6:
                banned_noise.append(txt)
        elif cat in {"text_block", "list_group", "figure_caption", "table_caption", "reference", "code_txt"} and txt:
            text_parts.append(txt)

    stem_hash = hashlib.sha256(stem.encode("utf-8")).hexdigest()[:8]
    doc_id = f"omnidoc_{stem[:32]}_{stem_hash}"
    return GroundTruthSpec(
        doc_id=doc_id,
        source_path=pdf_rel_path,
        dataset="omnidocbench",
        filename=pdf_name,
        expected_text="\n".join(text_parts),
        expected_outline=headings if headings else None,
        expected_tables_html=tables_html if tables_html else None,
        must_not_contain=banned_noise[:5],
        expect_exact_bbox=True,
        meta={
            "source_repo": "Quivr/OmniDocBench",
            "page_attribute": dict(pinfo.get("page_attribute") or {}),
        },
    )


def _convert_hrdoc_json(case_id: str, items: list[dict[str, Any]], *, pdf_rel_path: str) -> GroundTruthSpec:
    """将 HRDoc 行级层级标注 JSON 转换为带多级目录树的 ``GroundTruthSpec``。"""
    sec_level_map = {"title": 1, "sec1": 1, "sec2": 2, "sec3": 3, "secx": 4}
    headings: list[EvalHeadingNode] = []
    body_lines: list[str] = []

    for item in items:
        cls_name = str(item.get("class") or "").lower()
        txt = str(item.get("text") or "").strip()
        page_no = int(item.get("page", 0)) + 1
        if not txt:
            continue
        if cls_name in sec_level_map:
            headings.append(EvalHeadingNode(level=sec_level_map[cls_name], title=txt, page_no=page_no))
            body_lines.append(txt)
        elif cls_name in {"fstline", "para", "opara", "tabcap", "figcap"}:
            body_lines.append(txt)

    return GroundTruthSpec(
        doc_id=f"hrdoc_{case_id}",
        source_path=pdf_rel_path,
        dataset="hrdoc",
        filename=f"{case_id}.pdf",
        expected_text="\n".join(body_lines),
        expected_outline=headings,
        expect_exact_bbox=True,
        meta={"source_repo": "jfma-USTC/HRDoc", "unit_count": len(items)},
    )


def _markdown_table_to_html(lines: list[str]) -> str:
    """将简单 Markdown 管道表格转换为标准 HTML ``<table>`` 以便统一计算 TEDS。"""
    rows: list[list[str]] = []
    for idx, raw_line in enumerate(lines):
        if idx == 1 and _MD_TABLE_SEP_RE.match(raw_line):
            continue
        stripped = raw_line.strip().strip("|")
        cells = [cell.strip() for cell in stripped.split("|")]
        if cells:
            rows.append(cells)
    if not rows:
        return ""
    tr_parts = ["<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows]
    return "<table>" + "".join(tr_parts) + "</table>"


def _convert_readoc_markdown(doc_id: str, md_text: str, *, pdf_rel_path: str, subset_kind: str) -> GroundTruthSpec:
    """将 READoc 多页真值 Markdown 解析为多级目录树 + 正文 + HTML 表格真值。"""
    headings: list[EvalHeadingNode] = []
    plain_lines: list[str] = []

    # 先提取内嵌 HTML <table>
    soup = BeautifulSoup(md_text, "lxml")
    tables_html: list[str] = [str(tbl) for tbl in soup.find_all("table") if isinstance(tbl, Tag)]

    in_code_fence = False
    md_lines = md_text.splitlines()
    idx = 0
    while idx < len(md_lines):
        line = md_lines[idx]
        stripped = line.strip()
        if stripped.startswith("```"):
            in_code_fence = not in_code_fence
            idx += 1
            continue
        if not in_code_fence:
            m = _MD_HEADING_RE.match(stripped)
            if m:
                lvl = len(m.group(1))
                title = m.group(2).strip()
                if title:
                    headings.append(EvalHeadingNode(level=lvl, title=title, page_no=1))
                    plain_lines.append(title)
                idx += 1
                continue
            # 检测管道表
            if "|" in stripped and idx + 1 < len(md_lines) and _MD_TABLE_SEP_RE.match(md_lines[idx + 1]):
                tbl_lines = [line, md_lines[idx + 1]]
                idx += 2
                while idx < len(md_lines) and "|" in md_lines[idx] and md_lines[idx].strip():
                    tbl_lines.append(md_lines[idx])
                    idx += 1
                html_tbl = _markdown_table_to_html(tbl_lines)
                if html_tbl:
                    tables_html.append(html_tbl)
                continue
        if stripped:
            plain_lines.append(stripped)
        idx += 1

    return GroundTruthSpec(
        doc_id=f"readoc_{subset_kind}_{doc_id}",
        source_path=pdf_rel_path,
        dataset="readoc",
        filename=f"{doc_id}.pdf",
        expected_text="\n".join(plain_lines),
        expected_outline=headings if headings else None,
        expected_tables_html=tables_html if tables_html else None,
        expect_exact_bbox=True,
        meta={"source_repo": "lazyc/READoc", "subset": subset_kind},
    )


def fetch_academic_datasets(
    out_dir: Path,
    *,
    tracked_manifest_path: Path | None = None,
    timeout_seconds: float = 45.0,
) -> dict[str, Any]:
    """下载并转换 22 份学术真值 PDF（12 OmniDocBench + 4 HRDoc + 6 READoc）到 ``out_dir``。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    gt_specs: list[GroundTruthSpec] = []
    sample_index_records: list[dict[str, Any]] = []

    with httpx.Client(follow_redirects=True, timeout=timeout_seconds, limits=httpx.Limits(max_keepalive_connections=4, max_connections=8)) as client:
        # 1. OmniDocBench (12 页：8 中文 + 4 英文)
        omni_cache = out_dir / ".omnidoc_meta.json"
        _download_atomic(client, _OMNIDOC_JSON_URL, omni_cache)
        omni_all: list[dict[str, Any]] = json.loads(omni_cache.read_text(encoding="utf-8"))
        omni_selected = _select_omnidoc_entries(omni_all)
        omni_dir = out_dir / "omnidocbench"
        omni_dir.mkdir(parents=True, exist_ok=True)

        for entry in omni_selected:
            pinfo = entry.get("page_info") or {}
            img_path = str(pinfo.get("image_path") or "")
            pdf_name = img_path.rsplit(".", 1)[0] + ".pdf"
            pdf_path = omni_dir / pdf_name
            sha = _download_atomic(client, f"{_OMNIDOC_PDF_BASE}/{pdf_name}", pdf_path)
            rel_path = str(pdf_path.relative_to(out_dir))
            spec = _convert_omnidoc_entry(entry, pdf_rel_path=rel_path)
            spec.meta["sha256"] = sha
            gt_specs.append(spec)
            sample_index_records.append(
                {
                    "doc_id": spec.doc_id,
                    "dataset": "omnidocbench",
                    "pdf_url": f"{_OMNIDOC_PDF_BASE}/{pdf_name}",
                    "sha256": sha,
                    "headings": len(spec.expected_outline or []),
                    "tables": len(spec.expected_tables_html or []),
                },
            )

        # 2. HRDoc (4 份多页带父子目录树论文 PDF)
        hr_dir = out_dir / "hrdoc"
        hr_dir.mkdir(parents=True, exist_ok=True)
        for case_id, pdf_url in _HRDOC_CASES:
            json_path = hr_dir / f"{case_id}.json"
            last_err: Exception | None = None
            for base in _HRDOC_JSON_BASES:
                try:
                    _download_atomic(client, f"{base}/{case_id}.json", json_path)
                    last_err = None
                    break
                except httpx.HTTPError as exc:
                    last_err = exc
            if last_err is not None:
                raise last_err
            pdf_path = hr_dir / f"{case_id}.pdf"
            sha = _download_atomic(client, pdf_url, pdf_path)
            items = json.loads(json_path.read_text(encoding="utf-8"))
            spec = _convert_hrdoc_json(case_id, items, pdf_rel_path=str(pdf_path.relative_to(out_dir)))
            spec.meta["sha256"] = sha
            gt_specs.append(spec)
            sample_index_records.append(
                {
                    "doc_id": spec.doc_id,
                    "dataset": "hrdoc",
                    "pdf_url": pdf_url,
                    "sha256": sha,
                    "headings": len(spec.expected_outline or []),
                    "tables": 0,
                },
            )

        # 3. READoc (6 份多页带多级 #/##/### 目录树技术文档与论文 PDF)
        rd_dir = out_dir / "readoc"
        rd_dir.mkdir(parents=True, exist_ok=True)
        readoc_targets: list[tuple[str, str, str, str]] = [
            (
                doc_id,
                "github",
                f"https://huggingface.co/datasets/lazyc/READoc/resolve/main/github_ground_truth/{doc_id}.md",
                f"https://huggingface.co/datasets/youdotcom/readoc-github-pdfs/resolve/main/{doc_id}.pdf",
            )
            for doc_id in _READOC_GITHUB_IDS
        ] + [
            (
                doc_id,
                "arxiv",
                f"https://huggingface.co/datasets/lazyc/READoc/resolve/main/arxiv_ground_truth/{doc_id}.md",
                f"https://huggingface.co/datasets/youdotcom/readoc-arxiv-pdfs/resolve/main/{doc_id}.pdf",
            )
            for doc_id in _READOC_ARXIV_IDS
        ]

        for doc_id, subset_kind, md_url, pdf_url in readoc_targets:
            md_path = rd_dir / f"{subset_kind}_{doc_id}.md"
            pdf_path = rd_dir / f"{subset_kind}_{doc_id}.pdf"
            _download_atomic(client, md_url, md_path)
            sha = _download_atomic(client, pdf_url, pdf_path)
            md_text = md_path.read_text(encoding="utf-8", errors="replace")
            spec = _convert_readoc_markdown(
                doc_id,
                md_text,
                pdf_rel_path=str(pdf_path.relative_to(out_dir)),
                subset_kind=subset_kind,
            )
            spec.meta["sha256"] = sha
            gt_specs.append(spec)
            sample_index_records.append(
                {
                    "doc_id": spec.doc_id,
                    "dataset": "readoc",
                    "pdf_url": pdf_url,
                    "sha256": sha,
                    "headings": len(spec.expected_outline or []),
                    "tables": len(spec.expected_tables_html or []),
                },
            )

    manifest_payload = {
        "schema_version": "parsing_eval_manifest/v1",
        "total_samples": len(gt_specs),
        "samples": [spec.to_dict() for spec in gt_specs],
    }
    manifest_path = out_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    omni_cache_file = out_dir / ".omnidoc_meta.json"
    if omni_cache_file.exists():
        omni_cache_file.unlink()

    if tracked_manifest_path is not None:
        tracked_manifest_path.parent.mkdir(parents=True, exist_ok=True)
        tracked_manifest_path.write_text(
            json.dumps(
                {
                    "schema_version": "academic_sample_index/v1",
                    "total_samples": len(sample_index_records),
                    "samples": sample_index_records,
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

    return manifest_payload


def load_manifest_specs(manifest_path: Path) -> list[tuple[Path, GroundTruthSpec]]:
    """加载 ``manifest.json`` 中的全部样本文档路径与真值规格。"""
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    base_dir = manifest_path.parent
    results: list[tuple[Path, GroundTruthSpec]] = []
    for item in raw.get("samples") or []:
        spec = GroundTruthSpec.from_dict(item)
        src_path = Path(spec.source_path)
        if not src_path.is_absolute():
            src_path = (base_dir / src_path).resolve()
        results.append((src_path, spec))
    return results


def discover_local_corpus(directory: Path) -> list[tuple[Path, GroundTruthSpec]]:
    """扫描本地目录顶层的支持文档（自动跳过子目录与隐藏评测产物目录）。"""
    supported_exts = {
        ".pdf",
        ".ofd",
        ".doc",
        ".docx",
        ".ppt",
        ".pptx",
        ".xls",
        ".xlsx",
        ".xlsb",
        ".ods",
        ".csv",
        ".md",
        ".html",
        ".htm",
        ".txt",
        ".png",
        ".jpg",
        ".jpeg",
        ".tif",
        ".tiff",
        ".webp",
    }
    found: list[tuple[Path, GroundTruthSpec]] = []
    for path in sorted(directory.iterdir()):
        if not path.is_file() or path.name.startswith("."):
            continue
        if path.suffix.lower() not in supported_exts:
            continue
        doc_id = f"local_{path.stem[:48]}"
        spec = GroundTruthSpec(
            doc_id=doc_id,
            source_path=str(path),
            dataset="user_local",
            filename=path.name,
        )
        found.append((path, spec))
    return found
