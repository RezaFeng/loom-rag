# -*- coding: utf-8 -*-
"""人类可读三件套快照导出（outline.txt / tables.html / chunks.md）与精确回归比对器。"""

from __future__ import annotations

import difflib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from tools.parsing_eval.schema import CanonicalParseOutput

_SAFE_DIR_RE = re.compile(r"[^A-Za-z0-9\u4e00-\u9fff._-]+")
_SNAPSHOT_FILES = ("outline.txt", "tables.html", "chunks.md")


@dataclass(slots=True)
class SnapshotDiffReport:
    """两个快照目录的逐文件比对结果。"""

    is_identical: bool
    changed_docs: list[str] = field(default_factory=list)
    missing_in_candidate: list[str] = field(default_factory=list)
    extra_in_candidate: list[str] = field(default_factory=list)
    file_diffs: dict[str, str] = field(default_factory=dict)

    def to_text(self, *, max_lines: int = 400) -> str:
        """生成可直接阅读的统一 Diff 摘要文本。"""
        if self.is_identical:
            return "SNAPSHOT PARITY: IDENTICAL (0 diffs)\n"
        lines: list[str] = [
            f"SNAPSHOT PARITY: CHANGED (changed={len(self.changed_docs)}, missing={len(self.missing_in_candidate)}, extra={len(self.extra_in_candidate)})",
        ]
        if self.missing_in_candidate:
            lines.append(f"Missing in candidate: {', '.join(self.missing_in_candidate)}")
        if self.extra_in_candidate:
            lines.append(f"Extra in candidate: {', '.join(self.extra_in_candidate)}")
        for rel_path, diff_text in sorted(self.file_diffs.items()):
            lines.append(f"=== {rel_path} ===")
            lines.extend(diff_text.splitlines())
            if len(lines) >= max_lines:
                lines.append(f"... (truncated at {max_lines} lines)")
                break
        return "\n".join(lines) + "\n"


def sanitize_doc_dir_name(doc_id: str) -> str:
    """将 doc_id 规范化为安全且确定性的目录名。"""
    cleaned = _SAFE_DIR_RE.sub("_", (doc_id or "doc").strip()).strip("._")
    return cleaned[:120] or "doc"


def render_outline_snapshot(output: CanonicalParseOutput) -> str:
    """渲染缩进目录树文本快照 ``outline.txt``。"""
    if not output.outline:
        return "(no headings)\n"
    lines: list[str] = []
    for node in output.outline:
        indent = "  " * max(0, node.level - 1)
        title_clean = " ".join(node.title.split())
        lines.append(f"{indent}L{node.level} [p.{node.page_no}] {title_clean}")
    return "\n".join(lines) + "\n"


def render_tables_snapshot(output: CanonicalParseOutput) -> str:
    """渲染规范化 HTML 表格快照 ``tables.html``。"""
    if not output.tables:
        return "<!-- no tables -->\n"
    blocks: list[str] = []
    for idx, tbl in enumerate(output.tables):
        title_attr = f" title={tbl.title!r}" if tbl.title else ""
        blocks.append(f"<!-- table #{idx:03d} page={tbl.page_no} rows={tbl.rows} cols={tbl.cols}{title_attr} -->")
        blocks.append(tbl.html.strip())
    return "\n\n".join(blocks) + "\n"


def render_chunks_snapshot(output: CanonicalParseOutput) -> str:
    """渲染带元信息头的切块流快照 ``chunks.md``。"""
    if not output.chunks:
        return "(no chunks)\n"
    sections: list[str] = []
    for chk in output.chunks:
        bbox_str = f"[{chk.bbox[0]},{chk.bbox[1]},{chk.bbox[2]},{chk.bbox[3]}]"
        header = (
            f"### #{chk.index:04d} | tokens={chk.token_count} | p.{chk.page_start} | {chk.precision} | bbox={bbox_str} | path={chk.heading_path or '(root)'}"
        )
        body = (chk.raw_text or chk.text).strip()
        sections.append(f"{header}\n{body}")
    return "\n\n---\n\n".join(sections) + "\n"


def write_canonical_snapshots(output: CanonicalParseOutput, root_dir: Path) -> dict[str, Path]:
    """将单文档解析结果确定性写入 ``<root_dir>/<doc_id>/{outline.txt,tables.html,chunks.md,meta.json}``。"""
    doc_dir = root_dir / sanitize_doc_dir_name(output.doc_id)
    doc_dir.mkdir(parents=True, exist_ok=True)

    outline_path = doc_dir / "outline.txt"
    tables_path = doc_dir / "tables.html"
    chunks_path = doc_dir / "chunks.md"
    meta_path = doc_dir / "meta.json"

    outline_path.write_text(render_outline_snapshot(output), encoding="utf-8")
    tables_path.write_text(render_tables_snapshot(output), encoding="utf-8")
    chunks_path.write_text(render_chunks_snapshot(output), encoding="utf-8")

    # meta.json 仅保存确定性结构统计，不包含易波动的耗时毫秒数，确保快照目录可用于严格比对
    meta_payload = {
        "doc_id": output.doc_id,
        "filename": output.filename,
        "detected_format": output.detected_format,
        "page_count": output.page_count,
        "heading_count": len(output.outline),
        "table_count": len(output.tables),
        "chunk_count": len(output.chunks),
        "warnings": sorted(output.warnings),
    }
    meta_path.write_text(json.dumps(meta_payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    return {
        "outline": outline_path,
        "tables": tables_path,
        "chunks": chunks_path,
        "meta": meta_path,
    }


def compare_snapshot_dirs(baseline_dir: Path, candidate_dir: Path) -> SnapshotDiffReport:
    """对基线与候选快照目录执行逐文档、逐文件精确比对，输出统一 Diff。"""
    base_docs = {p.name for p in baseline_dir.iterdir() if p.is_dir()} if baseline_dir.exists() else set()
    cand_docs = {p.name for p in candidate_dir.iterdir() if p.is_dir()} if candidate_dir.exists() else set()

    missing = sorted(base_docs - cand_docs)
    extra = sorted(cand_docs - base_docs)
    common = sorted(base_docs & cand_docs)

    changed_docs: list[str] = []
    file_diffs: dict[str, str] = {}

    for doc_name in common:
        doc_changed = False
        for fname in _SNAPSHOT_FILES:
            b_file = baseline_dir / doc_name / fname
            c_file = candidate_dir / doc_name / fname
            b_text = b_file.read_text(encoding="utf-8") if b_file.exists() else ""
            c_text = c_file.read_text(encoding="utf-8") if c_file.exists() else ""
            if b_text != c_text:
                doc_changed = True
                diff_iter = difflib.unified_diff(
                    b_text.splitlines(keepends=True),
                    c_text.splitlines(keepends=True),
                    fromfile=f"baseline/{doc_name}/{fname}",
                    tofile=f"candidate/{doc_name}/{fname}",
                    n=2,
                )
                file_diffs[f"{doc_name}/{fname}"] = "".join(diff_iter)
        if doc_changed:
            changed_docs.append(doc_name)

    is_identical = not (missing or extra or changed_docs)
    return SnapshotDiffReport(
        is_identical=is_identical,
        changed_docs=changed_docs,
        missing_in_candidate=missing,
        extra_in_candidate=extra,
        file_diffs=file_diffs,
    )
