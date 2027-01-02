"""Dataset-agnostic 6-category OCR error attribution, HTML table TEDS, and 3-view/source-page metrics.

Decomposes OCR residuals into six orthogonal physical/structural buckets without any
dataset-name or sample-ID conditional logic:

  1. ``furniture_leakage_chars``: header/footer/margin furniture leaked into body blocks
  2. ``duplicate_detection_chars``: extra characters from overlapping or repeated detections
  3. ``missed_detection_chars``: ground-truth body segments absent from predictions
  4. ``recognition_cer_chars``: edit distance within aligned (gt, pred) body pairs
  5. ``reading_order_inversions``: inversion count, Kendall rate, and ``delta_1_ned``
  6. ``table_structure_teds_loss``: ``1 - TEDS_struct`` and content loss from HTML table TED

Also provides separated three-view metrics (``body_only_1_ned``, ``all_content_1_ned``,
``table_teds``, ``table_teds_struct``), source-page grouping (``group_by_source_page_id``),
and strict completion gating (``assert_complete_ocr_run``).
"""

from __future__ import annotations

import argparse
import html
import json
import math
import re
import sys
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
_TABLE_HTML_RE = re.compile(r"<table\b[^>]*>.*?</table>", re.IGNORECASE | re.DOTALL)
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[。！？.!?;；])\s*")
_PAGE_NUMBER_RE = re.compile(
    r"^(?:page\s*\d+(?:\s*(?:of|/)\s*\d+)?|[-—–·•~]*\s*\d{1,4}\s*[-—–·•~]*|第\s*\d+\s*页(?:\s*共\s*\d+\s*页)?)$",
    re.IGNORECASE,
)

FURNITURE_BLOCK_KINDS: frozenset[str] = frozenset(
    {"furniture", "header", "footer", "page_number", "page_header", "page_footer", "abandon"},
)
TABLE_BLOCK_KINDS: frozenset[str] = frozenset({"table"})


def assert_complete_ocr_run(
    expected_pages: int,
    processed_pages: int,
    error_count: int,
    done_marker_path: Path | str,
    *,
    failure_manifest_path: Path | str | None = None,
    error_details: Sequence[Mapping[str, Any]] = (),
    suite_name: str = "",
) -> int:
    """Enforce zero-error, full-page completion before writing ``DONE``; exit non-zero on failure.

    When ``error_count > 0`` or ``processed_pages != expected_pages`` (or ``expected_pages < 0``):
    removes any stale ``done_marker_path``, writes structured failure details to
    ``failure_manifest_path`` (default ``<done_marker_path>.failed.json``), and raises
    ``SystemExit(1)``. On full zero-error completion, removes any stale failure manifest,
    writes ``done_marker_path``, and returns ``0``.
    """
    done_path = Path(done_marker_path)
    fail_path = Path(failure_manifest_path) if failure_manifest_path is not None else done_path.with_name(f"{done_path.name}.failed.json")

    exp = int(expected_pages)
    proc = int(processed_pages)
    errs = int(error_count)
    if errs > 0 or proc != exp or exp < 0:
        if done_path.exists():
            done_path.unlink()
        payload: dict[str, Any] = {
            "status": "FAILED",
            "suite": suite_name,
            "expected_pages": exp,
            "processed_pages": proc,
            "missing_pages": max(0, exp - proc),
            "error_count": errs,
            "errors": [dict(item) for item in error_details],
        }
        fail_path.parent.mkdir(parents=True, exist_ok=True)
        fail_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        raise SystemExit(1)

    if fail_path.exists():
        fail_path.unlink()
    done_path.parent.mkdir(parents=True, exist_ok=True)
    done_payload = {
        "status": "OK",
        "suite": suite_name,
        "expected_pages": exp,
        "processed_pages": proc,
        "error_count": 0,
    }
    done_path.write_text(json.dumps(done_payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return 0


def normalize_ocr_text(text: str) -> str:
    """Unescape HTML, strip tags, collapse whitespace, and lowercase for OCR metrics."""
    cleaned = html.unescape(text or "")
    cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    return _WHITESPACE_RE.sub("", cleaned).lower()


def levenshtein_distance(a: str, b: str) -> int:
    """Compute exact Levenshtein distance via rapidfuzz (when installed) or Myers bit-parallel DP."""
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)

    try:
        from rapidfuzz.distance import Levenshtein  # type: ignore[import-not-found]

        return int(Levenshtein.distance(a, b))
    except ImportError:
        pass

    start = 0
    min_len = min(len(a), len(b))
    while start < min_len and a[start] == b[start]:
        start += 1
    end_a = len(a)
    end_b = len(b)
    while end_a > start and end_b > start and a[end_a - 1] == b[end_b - 1]:
        end_a -= 1
        end_b -= 1
    a = a[start:end_a]
    b = b[start:end_b]
    if not a:
        return len(b)
    if not b:
        return len(a)

    if len(a) > len(b):
        a, b = b, a
    m = len(a)
    peq: dict[str, int] = {}
    for idx, ch in enumerate(a):
        peq[ch] = peq.get(ch, 0) | (1 << idx)

    mask = (1 << m) - 1
    high_bit = 1 << (m - 1)
    pv = mask
    mv = 0
    score = m

    for ch in b:
        eq = peq.get(ch, 0)
        xv = eq | mv
        xh = ((((eq & pv) + pv) ^ pv) | eq) & mask
        ph = mv | (~(xh | pv) & mask)
        mh = pv & xh
        if ph & high_bit:
            score += 1
        elif mh & high_bit:
            score -= 1
        ph = ((ph << 1) | 1) & mask
        mh = (mh << 1) & mask
        pv = mh | (~(xv | ph) & mask)
        mv = ph & xv
    return score


def normalized_edit_similarity(gt: str, pred: str) -> float:
    """Compute normalized edit similarity ``1 - NED`` on normalized strings."""
    return _norm_edit_sim_pre(normalize_ocr_text(gt), normalize_ocr_text(pred))


def _norm_edit_sim_pre(norm_a: str, norm_b: str) -> float:
    """Compute normalized edit similarity on already-normalized strings."""
    if not norm_a and not norm_b:
        return 1.0
    if not norm_a or not norm_b:
        return 0.0
    return max(0.0, 1.0 - levenshtein_distance(norm_a, norm_b) / max(len(norm_a), len(norm_b)))


def _ngram_overlap_stats(norm_a: str, norm_b: str, n: int = 2) -> tuple[float, float, float]:
    """Return ``(ngram_f1, containment_min, recall_of_a)`` using character bigrams (unigrams if short)."""
    if not norm_a or not norm_b:
        return 0.0, 0.0, 0.0
    if len(norm_a) < n or len(norm_b) < n:
        ca = Counter(norm_a)
        cb = Counter(norm_b)
        len_a, len_b = len(norm_a), len(norm_b)
    else:
        ca = Counter(norm_a[i : i + n] for i in range(len(norm_a) - n + 1))
        cb = Counter(norm_b[i : i + n] for i in range(len(norm_b) - n + 1))
        len_a = len(norm_a) - n + 1
        len_b = len(norm_b) - n + 1
    inter = sum((ca & cb).values())
    return (2.0 * inter) / (len_a + len_b), inter / min(len_a, len_b), inter / len_a


def extract_html_tables(text: str) -> list[str]:
    """Extract all ``<table>...</table>`` fragments from a text or HTML string."""
    return [m.group(0) for m in _TABLE_HTML_RE.finditer(text)] if text else []


def strip_html_tables(text: str) -> str:
    """Remove ``<table>...</table>`` fragments from a text or HTML string."""
    return _TABLE_HTML_RE.sub("\n", text).strip() if text else ""


# ---------- HTML Table Tree Edit Distance (Canonical TEDS) ----------


@dataclass
class _TableNode:
    """Ordered labeled DOM node for canonical HTML table tree edit distance."""

    tag: str
    colspan: int = 1
    rowspan: int = 1
    text: str = ""
    children: list[_TableNode] = field(default_factory=list)


def _parse_span_attr(raw: str | None) -> int:
    """Parse HTML rowspan/colspan attribute into a positive integer clamped to ``[1, 128]``."""
    if raw is None:
        return 1
    try:
        return max(1, min(int(str(raw).strip()), 128))
    except ValueError:
        return 1


class _CanonicalTableHTMLParser(HTMLParser):
    """Stdlib HTML parser constructing a canonical ``table -> tr -> td(colspan, rowspan)`` tree."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root: _TableNode | None = None
        self._table_stack: list[_TableNode] = []
        self._row_stack: list[_TableNode] = []
        self._cell_stack: list[tuple[_TableNode, list[str]]] = []

    def _ensure_table(self) -> _TableNode:
        if not self._table_stack:
            node = _TableNode(tag="table")
            if self.root is None:
                self.root = node
            elif self._cell_stack:
                self._cell_stack[-1][0].children.append(node)
            self._table_stack.append(node)
        return self._table_stack[-1]

    def _ensure_row(self) -> _TableNode:
        tbl = self._ensure_table()
        if not self._row_stack or self._row_stack[-1] not in tbl.children:
            row = _TableNode(tag="tr")
            tbl.children.append(row)
            self._row_stack.append(row)
        return self._row_stack[-1]

    def _close_cell(self) -> None:
        if self._cell_stack:
            cell, chunks = self._cell_stack.pop()
            cell.text = normalize_ocr_text(" ".join(chunks))

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        low = tag.lower()
        attr_map = {k.lower(): v for k, v in attrs}
        if low == "table":
            node = _TableNode(tag="table")
            if self.root is None:
                self.root = node
            elif self._cell_stack:
                self._cell_stack[-1][0].children.append(node)
            else:
                return
            self._table_stack.append(node)
        elif low == "tr":
            self._close_cell()
            tbl = self._ensure_table()
            if self._row_stack and self._row_stack[-1] in tbl.children:
                self._row_stack.pop()
            row = _TableNode(tag="tr")
            tbl.children.append(row)
            self._row_stack.append(row)
        elif low in {"td", "th"}:
            self._close_cell()
            row = self._ensure_row()
            cell = _TableNode(
                tag="td",
                colspan=_parse_span_attr(attr_map.get("colspan")),
                rowspan=_parse_span_attr(attr_map.get("rowspan")),
            )
            row.children.append(cell)
            self._cell_stack.append((cell, []))
        elif low == "br" and self._cell_stack:
            self._cell_stack[-1][1].append(" ")

    def handle_endtag(self, tag: str) -> None:
        low = tag.lower()
        if low in {"td", "th"}:
            self._close_cell()
        elif low == "tr":
            self._close_cell()
            if self._row_stack:
                self._row_stack.pop()
        elif low == "table":
            self._close_cell()
            if self._table_stack:
                closing = self._table_stack.pop()
                while self._row_stack and self._row_stack[-1] in closing.children:
                    self._row_stack.pop()

    def handle_data(self, data: str) -> None:
        if self._cell_stack and data:
            self._cell_stack[-1][1].append(data)

    def finalize(self) -> _TableNode | None:
        while self._cell_stack:
            self._close_cell()
        if self.root is None:
            return None
        _prune_empty_rows(self.root)
        return self.root if self.root.children else None


def _prune_empty_rows(node: _TableNode) -> None:
    """Drop degenerate ``<tr>`` nodes containing zero cells."""
    kept: list[_TableNode] = []
    for child in node.children:
        _prune_empty_rows(child)
        if child.tag == "tr" and not child.children:
            continue
        kept.append(child)
    node.children = kept


def _parse_html_table_tree(table_html: str) -> _TableNode | None:
    """Parse canonical HTML table markup into a ``_TableNode`` tree."""
    raw = (table_html or "").strip()
    if not raw:
        return None
    low = raw.lower()
    if "<table" not in low and "<tr" not in low and "<td" not in low and "<th" not in low:
        return None
    parser = _CanonicalTableHTMLParser()
    parser.feed(raw)
    parser.close()
    return parser.finalize()


def _index_postorder(root: _TableNode) -> tuple[list[_TableNode], list[int], list[int]]:
    """Return 1-indexed postorder nodes, leftmost-leaf indices, and sorted keyroots."""
    nodes: list[_TableNode] = [_TableNode(tag="")]
    leftmost: list[int] = [0]

    def _visit(node: _TableNode) -> int:
        first_left = 0
        for idx, child in enumerate(node.children):
            child_left = _visit(child)
            if idx == 0:
                first_left = child_left
        post_idx = len(nodes)
        nodes.append(node)
        lm = post_idx if not node.children else first_left
        leftmost.append(lm)
        return lm

    _visit(root)
    max_for_leftmost: dict[int, int] = {}
    for idx in range(1, len(nodes)):
        max_for_leftmost[leftmost[idx]] = idx
    return nodes, leftmost, sorted(max_for_leftmost.values())


def _cell_rename_cost_struct(a: _TableNode, b: _TableNode) -> float:
    """Structure-only node rename cost: tag, colspan, and rowspan must all match."""
    return 0.0 if (a.tag == b.tag and a.colspan == b.colspan and a.rowspan == b.rowspan) else 1.0


def _cell_rename_cost_full(a: _TableNode, b: _TableNode) -> float:
    """Full TEDS node rename cost: structural mismatch costs 1.0, cell text uses normalized Levenshtein."""
    if a.tag != b.tag or a.colspan != b.colspan or a.rowspan != b.rowspan:
        return 1.0
    if a.tag != "td":
        return 0.0
    if not a.text and not b.text:
        return 0.0
    if not a.text or not b.text:
        return 1.0
    return levenshtein_distance(a.text, b.text) / max(len(a.text), len(b.text))


def _zhang_shasha_ted(
    tree1: _TableNode,
    tree2: _TableNode,
    rename_cost_fn: Callable[[_TableNode, _TableNode], float],
) -> tuple[float, int, int]:
    """Compute exact Zhang-Shasha ordered tree edit distance between two HTML table trees."""
    nodes1, l1, kr1 = _index_postorder(tree1)
    nodes2, l2, kr2 = _index_postorder(tree2)
    n1 = len(nodes1) - 1
    n2 = len(nodes2) - 1
    td: list[list[float]] = [[0.0] * (n2 + 1) for _ in range(n1 + 1)]

    for i in kr1:
        li = l1[i]
        m = i - li + 1
        for j in kr2:
            lj = l2[j]
            n = j - lj + 1
            fd: list[list[float]] = [[0.0] * (n + 1) for _ in range(m + 1)]
            for p in range(1, m + 1):
                fd[p][0] = fd[p - 1][0] + 1.0
            for q in range(1, n + 1):
                fd[0][q] = fd[0][q - 1] + 1.0

            for p in range(1, m + 1):
                i1 = li + p - 1
                l1_i1 = l1[i1]
                node1 = nodes1[i1]
                fd_p = fd[p]
                fd_pm1 = fd[p - 1]
                for q in range(1, n + 1):
                    j1 = lj + q - 1
                    l2_j1 = l2[j1]
                    del_cost = fd_pm1[q] + 1.0
                    ins_cost = fd_p[q - 1] + 1.0
                    if l1_i1 == li and l2_j1 == lj:
                        sub_cost = fd_pm1[q - 1] + rename_cost_fn(node1, nodes2[j1])
                        val = min(del_cost, ins_cost, sub_cost)
                        fd_p[q] = val
                        td[i1][j1] = val
                    else:
                        sub_cost = fd[l1_i1 - li][l2_j1 - lj] + td[i1][j1]
                        fd_p[q] = min(del_cost, ins_cost, sub_cost)
    return td[n1][n2], n1, n2


def compute_html_table_teds(gt_html: str, pred_html: str) -> dict[str, float]:
    """Compute canonical ``teds_full`` and structure-only ``teds_struct`` for two HTML tables."""
    gt_tree = _parse_html_table_tree(gt_html)
    pred_tree = _parse_html_table_tree(pred_html)
    if gt_tree is None and pred_tree is None:
        return {"teds_full": 1.0, "teds_struct": 1.0}
    if gt_tree is None or pred_tree is None:
        return {"teds_full": 0.0, "teds_struct": 0.0}

    dist_struct, n1, n2 = _zhang_shasha_ted(gt_tree, pred_tree, _cell_rename_cost_struct)
    dist_full, _, _ = _zhang_shasha_ted(gt_tree, pred_tree, _cell_rename_cost_full)
    denom = float(max(1, n1, n2))
    return {
        "teds_full": round(max(0.0, min(1.0, 1.0 - dist_full / denom)), 6),
        "teds_struct": round(max(0.0, min(1.0, 1.0 - dist_struct / denom)), 6),
    }


def evaluate_table_set_teds(gt_tables: Sequence[str], pred_tables: Sequence[str]) -> tuple[float, float, int]:
    """Match ground-truth and predicted HTML tables 1-to-1 by max ``teds_full`` over ``max(|GT|, |Pred|)``."""
    gt_clean = [t for t in gt_tables if _parse_html_table_tree(t) is not None]
    pred_clean = [t for t in pred_tables if _parse_html_table_tree(t) is not None]
    total_slots = max(len(gt_clean), len(pred_clean))
    if total_slots == 0:
        return 1.0, 1.0, 0
    if not gt_clean or not pred_clean:
        return 0.0, 0.0, total_slots

    pair_scores: list[tuple[float, float, int, int]] = []
    for gi, gt_tbl in enumerate(gt_clean):
        for pi, pred_tbl in enumerate(pred_clean):
            sc = compute_html_table_teds(gt_tbl, pred_tbl)
            pair_scores.append((sc["teds_full"], sc["teds_struct"], gi, pi))
    pair_scores.sort(key=lambda item: (-item[0], -item[1], item[2], item[3]))

    used_g: set[int] = set()
    used_p: set[int] = set()
    full_sum = 0.0
    struct_sum = 0.0
    for full_sc, struct_sc, gi, pi in pair_scores:
        if gi in used_g or pi in used_p:
            continue
        used_g.add(gi)
        used_p.add(pi)
        full_sum += full_sc
        struct_sum += struct_sc
    return round(full_sum / total_slots, 6), round(struct_sum / total_slots, 6), total_slots


# ---------- 6-Category Dataset-Agnostic OCR Error Attribution ----------


@dataclass(frozen=True)
class _PredBlock:
    """Normalized internal representation of one non-failed predicted body/furniture block."""

    kind: str
    text: str
    norm_text: str
    bbox: tuple[float, float, float, float] | None


@dataclass(frozen=True)
class _GtSegment:
    """One ground-truth body segment with character start offset in normalized GT body."""

    text: str
    norm_text: str
    start_offset: int


@dataclass(frozen=True)
class OcrErrorAttribution:
    """Six-category orthogonal decomposition of OCR errors for one page/sample."""

    furniture_leakage_chars: int
    duplicate_detection_chars: int
    missed_detection_chars: int
    recognition_cer_chars: int
    reading_order_inversions: int
    reading_order_delta_1_ned: float
    reading_order_kendall_rate: float
    table_structure_teds_loss: float
    table_content_teds_loss: float
    table_teds_full: float
    table_teds_struct: float
    gt_body_chars: int
    pred_body_chars: int
    matched_segments: int
    total_gt_segments: int
    raw_body_1_ned: float
    reordered_body_1_ned: float
    gt_table_count: int
    pred_table_count: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize all attribution fields to a flat JSON-compatible dict."""
        return {
            "furniture_leakage_chars": self.furniture_leakage_chars,
            "duplicate_detection_chars": self.duplicate_detection_chars,
            "missed_detection_chars": self.missed_detection_chars,
            "recognition_cer_chars": self.recognition_cer_chars,
            "reading_order_inversions": self.reading_order_inversions,
            "reading_order_delta_1_ned": round(self.reading_order_delta_1_ned, 6),
            "reading_order_kendall_rate": round(self.reading_order_kendall_rate, 6),
            "table_structure_teds_loss": round(self.table_structure_teds_loss, 6),
            "table_content_teds_loss": round(self.table_content_teds_loss, 6),
            "table_teds_full": round(self.table_teds_full, 6),
            "table_teds_struct": round(self.table_teds_struct, 6),
            "gt_body_chars": self.gt_body_chars,
            "pred_body_chars": self.pred_body_chars,
            "matched_segments": self.matched_segments,
            "total_gt_segments": self.total_gt_segments,
            "raw_body_1_ned": round(self.raw_body_1_ned, 6),
            "reordered_body_1_ned": round(self.reordered_body_1_ned, 6),
            "gt_table_count": self.gt_table_count,
            "pred_table_count": self.pred_table_count,
        }


def _split_body_segments(text: str) -> list[_GtSegment]:
    """Split ground-truth body text into natural line/sentence segments with char offsets."""
    raw_lines = [ln.strip() for ln in re.split(r"[\r\n]+", text or "") if ln.strip()]
    raw_segments: list[str] = []
    for ln in raw_lines:
        if len(normalize_ocr_text(ln)) > 160:
            sub = [s.strip() for s in _SENTENCE_SPLIT_RE.split(ln) if s.strip()]
            raw_segments.extend(sub if len(sub) > 1 else [ln])
        else:
            raw_segments.append(ln)

    segments: list[_GtSegment] = []
    cursor = 0
    for seg in raw_segments:
        norm = normalize_ocr_text(seg)
        if not norm:
            continue
        segments.append(_GtSegment(text=seg, norm_text=norm, start_offset=cursor))
        cursor += len(norm)
    return segments


def _extract_raw_bbox(raw_bbox: Any) -> tuple[float, float, float, float] | None:
    """Validate and convert an optional 4-element bbox into ``(x0, y0, x1, y1)``."""
    if not isinstance(raw_bbox, (list, tuple)) or len(raw_bbox) != 4:
        return None
    try:
        x0, y0, x1, y1 = (float(v) for v in raw_bbox)
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(v) for v in (x0, y0, x1, y1)) or x1 <= x0 or y1 <= y0:
        return None
    return (x0, y0, x1, y1)


def _normalize_pred_blocks(pred_blocks: Sequence[Any]) -> tuple[list[_PredBlock], list[str]]:
    """Normalize predicted block dicts/objects into ``_PredBlock`` plus extracted table HTMLs."""
    parsed: list[tuple[str, str, tuple[float, float, float, float] | None, str, bool]] = []
    max_x = 0.0
    max_y = 0.0

    for blk in pred_blocks:
        if isinstance(blk, Mapping):
            kind = str(blk.get("kind") or "paragraph").strip().lower()
            text = str(blk.get("text") or "")
            bbox = _extract_raw_bbox(blk.get("bbox"))
            raw_html = str(blk.get("html") or "")
            failed = bool(blk.get("failed", False))
        else:
            kind = str(getattr(blk, "kind", "paragraph") or "paragraph").strip().lower()
            text = str(getattr(blk, "text", "") or "")
            bbox = _extract_raw_bbox(getattr(blk, "bbox", None))
            raw_html = str(getattr(blk, "html", "") or "")
            failed = bool(getattr(blk, "failed", False))

        if bbox is not None:
            max_x = max(max_x, bbox[2])
            max_y = max(max_y, bbox[3])
        parsed.append((kind, text, bbox, raw_html, failed))

    scale_x = 1.0 if max_x <= 1.0 else (1000.0 if max_x <= 1000.0 else max_x)
    scale_y = 1.0 if max_y <= 1.0 else (1000.0 if max_y <= 1000.0 else max_y)

    blocks: list[_PredBlock] = []
    inferred_tables: list[str] = []
    for kind, text, bbox, raw_html, failed in parsed:
        if failed:
            continue
        if kind in TABLE_BLOCK_KINDS:
            if raw_html.strip():
                inferred_tables.append(raw_html.strip())
            continue
        norm_bbox = (
            (
                max(0.0, min(1.0, bbox[0] / scale_x)),
                max(0.0, min(1.0, bbox[1] / scale_y)),
                max(0.0, min(1.0, bbox[2] / scale_x)),
                max(0.0, min(1.0, bbox[3] / scale_y)),
            )
            if bbox is not None
            else None
        )
        norm_txt = normalize_ocr_text(text)
        if not norm_txt:
            continue
        blocks.append(_PredBlock(kind=kind, text=text.strip(), norm_text=norm_txt, bbox=norm_bbox))
    return blocks, inferred_tables


def _in_furniture_margin_band(bbox: tuple[float, float, float, float], norm_len: int) -> bool:
    """Return True if a normalized ``[0, 1]`` bbox lies in a header, footer, or narrow margin band."""
    x0, y0, x1, y1 = bbox
    height = y1 - y0
    if y1 <= 0.09 or (y0 <= 0.06 and y1 <= 0.12 and height <= 0.065):
        return True
    if y0 >= 0.91 or (y1 >= 0.94 and y0 >= 0.88 and height <= 0.065):
        return True
    return bool((x1 <= 0.07 or x0 >= 0.93) and norm_len <= 24)


def _matches_furniture_text(blk: _PredBlock, furn_segments: Sequence[_GtSegment], furn_norm: str) -> bool:
    """Return True when ``blk`` matches explicit ground-truth furniture text."""
    if not furn_norm:
        return False
    if blk.norm_text in furn_norm:
        return True
    for fseg in furn_segments:
        f1, cont, _ = _ngram_overlap_stats(fseg.norm_text, blk.norm_text)
        if max(_norm_edit_sim_pre(fseg.norm_text, blk.norm_text), f1, cont) >= 0.60:
            return True
    return False


def _filter_furniture_leakage(
    pred_blocks: Sequence[_PredBlock],
    gt_segments: Sequence[_GtSegment],
    gt_body_norm: str,
    gt_furniture_text: str,
) -> tuple[list[_PredBlock], int]:
    """Identify body-layer blocks leaked from header/footer/margin furniture."""
    furn_segments = _split_body_segments(gt_furniture_text) if gt_furniture_text else []
    furn_norm = normalize_ocr_text(gt_furniture_text) if gt_furniture_text else ""

    active_blocks = [blk for blk in pred_blocks if blk.kind not in FURNITURE_BLOCK_KINDS]
    classified: list[tuple[_PredBlock, bool, bool, bool]] = []
    for blk in active_blocks:
        matches_gt_furn = _matches_furniture_text(blk, furn_segments, furn_norm)
        is_page_num = bool(_PAGE_NUMBER_RE.match(blk.text.strip()))
        in_margin = blk.bbox is not None and _in_furniture_margin_band(blk.bbox, len(blk.norm_text))
        classified.append((blk, matches_gt_furn, is_page_num, in_margin))

    interior_blocks = [blk for blk, m_furn, is_pnum, in_m in classified if not (m_furn or is_pnum or in_m)]
    interior_norm = "".join(blk.norm_text for blk in interior_blocks)

    uncovered_gt_segments = [
        seg
        for seg in gt_segments
        if seg.norm_text not in interior_norm and not any(_norm_edit_sim_pre(seg.norm_text, iblk.norm_text) >= 0.55 for iblk in interior_blocks)
    ]

    kept: list[_PredBlock] = []
    leaked_chars = 0
    kept_margin_norm_parts: list[str] = []

    for blk, matches_gt_furn, is_page_num, in_margin in classified:
        if not (matches_gt_furn or is_page_num or in_margin):
            kept.append(blk)
            continue

        covered_norm = interior_norm + "".join(kept_margin_norm_parts)
        gt_occ = gt_body_norm.count(blk.norm_text) if gt_body_norm else 0
        covered_occ = covered_norm.count(blk.norm_text) if covered_norm else 0

        if matches_gt_furn or is_page_num:
            # Explicit furniture or standalone page number already covered in body (or not matching any uncovered segment) is leakage.
            if covered_occ >= gt_occ or not any(_norm_edit_sim_pre(seg.norm_text, blk.norm_text) >= 0.65 for seg in uncovered_gt_segments):
                leaked_chars += len(blk.norm_text)
            else:
                kept.append(blk)
                kept_margin_norm_parts.append(blk.norm_text)
            continue

        # Margin-band only (not explicit furniture and not a standalone page number): keep only if genuine uncovered body content.
        matches_uncovered_seg = any(_norm_edit_sim_pre(seg.norm_text, blk.norm_text) >= 0.55 for seg in uncovered_gt_segments)
        covers_missing_long_span = len(blk.norm_text) >= 8 and covered_occ < gt_occ
        if matches_uncovered_seg or covers_missing_long_span:
            kept.append(blk)
            kept_margin_norm_parts.append(blk.norm_text)
        else:
            leaked_chars += len(blk.norm_text)

    return kept, leaked_chars


def _bbox_overlap_metrics(b1: tuple[float, float, float, float], b2: tuple[float, float, float, float]) -> tuple[float, float, float]:
    """Return ``(iou, iomin, vertical_overlap_min)`` for two normalized bboxes."""
    iw = max(0.0, min(b1[2], b2[2]) - max(b1[0], b2[0]))
    ih = max(0.0, min(b1[3], b2[3]) - max(b1[1], b2[1]))
    inter = iw * ih
    if inter <= 0.0:
        return 0.0, 0.0, 0.0
    a1 = max(1e-9, (b1[2] - b1[0]) * (b1[3] - b1[1]))
    a2 = max(1e-9, (b2[2] - b2[0]) * (b2[3] - b2[1]))
    min_h = min(max(1e-9, b1[3] - b1[1]), max(1e-9, b2[3] - b2[1]))
    return inter / max(1e-9, a1 + a2 - inter), inter / min(a1, a2), ih / min_h


def _strip_intra_block_repeats(norm_text: str, gt_body_norm: str, *, min_gram: int = 8) -> tuple[str, int]:
    """Detect and strip consecutive repeated n-grams exceeding ground-truth multiplicity."""
    if len(norm_text) < min_gram * 2:
        return norm_text, 0
    dup_chars = 0
    idx = 0
    n = len(norm_text)
    cleaned: list[str] = []
    while idx < n:
        matched_len = 0
        max_l = (n - idx) // 2
        if max_l >= min_gram:
            for length in range(max_l, min_gram - 1, -1):
                seg = norm_text[idx : idx + length]
                if seg == norm_text[idx + length : idx + 2 * length]:
                    gt_count = gt_body_norm.count(seg) if gt_body_norm else 0
                    if norm_text.count(seg) > max(1, gt_count):
                        matched_len = length
                        break
        if matched_len > 0:
            cleaned.append(norm_text[idx : idx + matched_len])
            dup_chars += matched_len
            idx += 2 * matched_len
        else:
            cleaned.append(norm_text[idx])
            idx += 1
    return "".join(cleaned), dup_chars


def _filter_duplicate_detections(body_blocks: Sequence[_PredBlock], gt_body_norm: str) -> tuple[list[_PredBlock], int]:
    """Remove spatially overlapping or adjacent duplicate detections and count excess characters."""
    kept: list[_PredBlock] = []
    dup_chars = 0
    seen_text_counts: Counter[str] = Counter()

    for blk in body_blocks:
        is_dup = False
        if blk.bbox is not None:
            for prev_idx, prev in enumerate(kept):
                if prev.bbox is None:
                    continue
                iou, iomin, v_ov = _bbox_overlap_metrics(prev.bbox, blk.bbox)
                if iou >= 0.45 or (iomin >= 0.70 and v_ov >= 0.60):
                    f1, cont, _ = _ngram_overlap_stats(prev.norm_text, blk.norm_text)
                    if max(_norm_edit_sim_pre(prev.norm_text, blk.norm_text), f1, cont) >= 0.55:
                        if len(blk.norm_text) > len(prev.norm_text):
                            dup_chars += len(prev.norm_text)
                            kept[prev_idx] = blk
                        else:
                            dup_chars += len(blk.norm_text)
                        is_dup = True
                        break
        if is_dup:
            continue

        if kept:
            for prev in reversed(kept[-2:]):
                if min(len(prev.norm_text), len(blk.norm_text)) < 4:
                    continue
                f1, cont, _ = _ngram_overlap_stats(prev.norm_text, blk.norm_text)
                sim = _norm_edit_sim_pre(prev.norm_text, blk.norm_text)
                if sim >= 0.80 or (cont >= 0.85 and f1 >= 0.75):
                    shorter = blk.norm_text if len(blk.norm_text) <= len(prev.norm_text) else prev.norm_text
                    gt_occ = gt_body_norm.count(shorter) if gt_body_norm else 0
                    if seen_text_counts[shorter] + 1 > max(1, gt_occ):
                        dup_chars += len(blk.norm_text)
                        is_dup = True
                        break
        if is_dup:
            continue

        effective_norm = blk.norm_text
        effective_text = blk.text
        if kept and len(kept[-1].norm_text) >= 6 and len(effective_norm) >= 6:
            prev_norm = kept[-1].norm_text
            overlap_len = 0
            for cand_len in range(min(len(prev_norm), len(effective_norm)), 5, -1):
                if prev_norm.endswith(effective_norm[:cand_len]):
                    frag = effective_norm[:cand_len]
                    if (gt_body_norm.count(frag) if gt_body_norm else 0) < 2:
                        overlap_len = cand_len
                        break
            if overlap_len > 0:
                dup_chars += overlap_len
                effective_norm = effective_norm[overlap_len:]
                if not effective_norm:
                    continue

        cleaned_norm, intra_dup = _strip_intra_block_repeats(effective_norm, gt_body_norm)
        dup_chars += intra_dup
        if cleaned_norm != blk.norm_text:
            effective_text = cleaned_norm

        kept.append(_PredBlock(kind=blk.kind, text=effective_text, norm_text=cleaned_norm, bbox=blk.bbox))
        seen_text_counts[cleaned_norm] += 1
    return kept, dup_chars


def _find_best_substring_offset(needle: str, haystack: str) -> tuple[int, float]:
    """Locate approximate start offset and similarity of ``needle`` inside ``haystack``."""
    if not needle or not haystack:
        return -1, 0.0
    exact = haystack.find(needle)
    if exact >= 0:
        return exact, 1.0
    n_len = len(needle)
    h_len = len(haystack)
    if n_len >= h_len:
        return 0, _norm_edit_sim_pre(needle, haystack)

    step = max(1, n_len // 6)
    best_pos = -1
    best_sim = 0.0
    needle_counter = Counter(needle)
    for pos in range(0, h_len - n_len + 1, step):
        window = haystack[pos : pos + n_len]
        quick_ratio = sum((needle_counter & Counter(window)).values()) / n_len
        if quick_ratio < best_sim * 0.8 and quick_ratio < 0.35:
            continue
        sim = _norm_edit_sim_pre(needle, window)
        if sim > best_sim:
            best_sim = sim
            best_pos = pos
    return best_pos, best_sim


def _align_segments_and_score(
    gt_segments: Sequence[_GtSegment],
    pred_blocks: Sequence[_PredBlock],
) -> tuple[int, int, int, list[tuple[int, int]]]:
    """Align GT segments and deduplicated pred blocks independently of global reading order."""
    if not gt_segments:
        return 0, 0, 0, []
    if not pred_blocks:
        return sum(len(seg.norm_text) for seg in gt_segments), 0, 0, []

    candidates: list[tuple[float, float, int, int]] = []
    for gi, gseg in enumerate(gt_segments):
        for pi, pblk in enumerate(pred_blocks):
            f1, cont, _ = _ngram_overlap_stats(gseg.norm_text, pblk.norm_text)
            if f1 < 0.15 and cont < 0.30 and len(gseg.norm_text) >= 6:
                continue
            sim = _norm_edit_sim_pre(gseg.norm_text, pblk.norm_text)
            if sim >= 0.45 or (f1 >= 0.50 and sim >= 0.30):
                candidates.append((sim, f1, gi, pi))

    candidates.sort(key=lambda item: (-item[0], -item[1], item[2], item[3]))
    matched_gt_to_preds: dict[int, list[int]] = {}
    matched_pred_to_gts: dict[int, list[int]] = {}
    for _sim, _f1, gi, pi in candidates:
        if gi not in matched_gt_to_preds and pi not in matched_pred_to_gts:
            matched_gt_to_preds[gi] = [pi]
            matched_pred_to_gts[pi] = [gi]

    # Attach split prediction fragments (1-to-many)
    for pi in range(len(pred_blocks)):
        if pi in matched_pred_to_gts:
            continue
        pblk = pred_blocks[pi]
        best_gi = -1
        best_gain = 0
        for gi, gseg in enumerate(gt_segments):
            if len(pblk.norm_text) > len(gseg.norm_text) * 1.1:
                continue
            if _ngram_overlap_stats(gseg.norm_text, pblk.norm_text)[1] < 0.50:
                continue
            existing_pis = matched_gt_to_preds.get(gi, [])
            if not existing_pis:
                pos, sub_sim = _find_best_substring_offset(pblk.norm_text, gseg.norm_text)
                if pos >= 0 and sub_sim >= 0.70 and len(pblk.norm_text) > best_gain:
                    best_gain = len(pblk.norm_text)
                    best_gi = gi
                continue
            old_ord = sorted(existing_pis, key=lambda idx: _find_best_substring_offset(pred_blocks[idx].norm_text, gseg.norm_text)[0])
            new_ord = sorted([*existing_pis, pi], key=lambda idx: _find_best_substring_offset(pred_blocks[idx].norm_text, gseg.norm_text)[0])
            gain = levenshtein_distance(gseg.norm_text, "".join(pred_blocks[i].norm_text for i in old_ord)) - levenshtein_distance(
                gseg.norm_text,
                "".join(pred_blocks[i].norm_text for i in new_ord),
            )
            if gain > max(best_gain, max(1, len(pblk.norm_text) // 4)):
                best_gain = gain
                best_gi = gi
        if best_gi >= 0:
            matched_gt_to_preds.setdefault(best_gi, []).append(pi)
            matched_pred_to_gts.setdefault(pi, []).append(best_gi)

    # Attach merged GT segments (many-to-1) only when joining genuinely reduces edit distance
    for gi in range(len(gt_segments)):
        if gi in matched_gt_to_preds:
            continue
        gseg = gt_segments[gi]
        best_pi = -1
        best_gain = 0
        for pi, pblk in enumerate(pred_blocks):
            if len(pblk.norm_text) < len(gseg.norm_text) * 0.75:
                continue
            _, cont, rec_g = _ngram_overlap_stats(gseg.norm_text, pblk.norm_text)
            if rec_g < 0.50 and cont < 0.50:
                continue
            existing_gis = matched_pred_to_gts.get(pi, [])
            if not existing_gis:
                pos, sub_sim = _find_best_substring_offset(gseg.norm_text, pblk.norm_text)
                if pos >= 0 and sub_sim >= 0.65 and len(gseg.norm_text) > best_gain:
                    best_gain = len(gseg.norm_text)
                    best_pi = pi
                continue
            old_joined = "".join(gt_segments[idx].norm_text for idx in sorted(existing_gis))
            new_joined = "".join(gt_segments[idx].norm_text for idx in sorted([*existing_gis, gi]))
            gain = levenshtein_distance(old_joined, pblk.norm_text) - levenshtein_distance(new_joined, pblk.norm_text)
            if gain > max(best_gain, max(1, len(gseg.norm_text) // 4)):
                best_gain = gain
                best_pi = pi
        if best_pi >= 0:
            matched_gt_to_preds.setdefault(gi, []).append(best_pi)
            matched_pred_to_gts.setdefault(best_pi, []).append(gi)

    missed_chars = sum(len(gt_segments[gi].norm_text) for gi in range(len(gt_segments)) if gi not in matched_gt_to_preds)

    visited_g: set[int] = set()
    cer_chars = 0
    for gi in sorted(matched_gt_to_preds.keys()):
        if gi in visited_g:
            continue
        comp_g: set[int] = set()
        comp_p: set[int] = set()
        stack_g = [gi]
        while stack_g:
            cur_g = stack_g.pop()
            if cur_g in comp_g:
                continue
            comp_g.add(cur_g)
            for p_idx in matched_gt_to_preds.get(cur_g, []):
                if p_idx not in comp_p:
                    comp_p.add(p_idx)
                    stack_g.extend(next_g for next_g in matched_pred_to_gts.get(p_idx, []) if next_g not in comp_g)
        visited_g.update(comp_g)
        gt_joined = "".join(gt_segments[idx].norm_text for idx in sorted(comp_g))
        if len(comp_p) == 1:
            pred_joined = pred_blocks[next(iter(comp_p))].norm_text
        else:
            ordered_p = sorted(comp_p, key=lambda idx: _find_best_substring_offset(pred_blocks[idx].norm_text, gt_joined)[0])
            pred_joined = "".join(pred_blocks[idx].norm_text for idx in ordered_p)
        cer_chars += levenshtein_distance(gt_joined, pred_joined)

    pred_anchors: list[tuple[int, int]] = []
    for pi, pblk in enumerate(pred_blocks):
        if pi in matched_pred_to_gts:
            gseg = gt_segments[min(matched_pred_to_gts[pi])]
            local_pos, _ = _find_best_substring_offset(pblk.norm_text, gseg.norm_text)
            pred_anchors.append((pi, gseg.start_offset + max(0, local_pos)))

    return missed_chars, cer_chars, len(matched_gt_to_preds), pred_anchors


def _count_inversions(values: Sequence[int]) -> tuple[int, float]:
    """Count pairwise inversions and Kendall inversion rate in ``[0.0, 1.0]``."""
    n = len(values)
    total_pairs = n * (n - 1) // 2
    if total_pairs == 0:
        return 0, 0.0
    inversions = sum(1 for i in range(n) for j in range(i + 1, n) if values[i] > values[j])
    return inversions, inversions / total_pairs


def attribute_ocr_errors(
    gt_body_text: str,
    pred_blocks: Sequence[Any],
    *,
    gt_tables: Sequence[str] = (),
    pred_tables: Sequence[str] = (),
    gt_furniture_text: str = "",
) -> OcrErrorAttribution:
    """Decompose OCR error residuals for a single page into six orthogonal categories."""
    gt_segments = _split_body_segments(gt_body_text)
    gt_body_norm = "".join(seg.norm_text for seg in gt_segments)

    all_pred_blocks, inferred_pred_tables = _normalize_pred_blocks(pred_blocks)
    effective_pred_tables = list(pred_tables) if pred_tables else inferred_pred_tables

    non_furniture_blocks, furniture_leakage_chars = _filter_furniture_leakage(
        all_pred_blocks,
        gt_segments,
        gt_body_norm,
        gt_furniture_text,
    )
    dedup_blocks, duplicate_detection_chars = _filter_duplicate_detections(non_furniture_blocks, gt_body_norm)
    missed_chars, cer_chars, matched_gt_count, pred_anchors = _align_segments_and_score(
        gt_segments,
        dedup_blocks,
    )

    anchor_map = dict(pred_anchors)
    inversions, kendall_rate = _count_inversions([offset for _pi, offset in pred_anchors])
    raw_pred_body = "\n".join(blk.text for blk in dedup_blocks)
    reordered_pred_body = "\n".join(blk.text for _idx, blk in sorted(enumerate(dedup_blocks), key=lambda item: (anchor_map.get(item[0], sys.maxsize), item[0])))
    raw_body_1_ned = normalized_edit_similarity(gt_body_text, raw_pred_body)
    reordered_body_1_ned = normalized_edit_similarity(gt_body_text, reordered_pred_body)
    reading_order_delta = max(0.0, reordered_body_1_ned - raw_body_1_ned)

    teds_full, teds_struct, evaluated_tables = evaluate_table_set_teds(gt_tables, effective_pred_tables)
    table_struct_loss = 0.0 if evaluated_tables == 0 else max(0.0, 1.0 - teds_struct)
    table_content_loss = 0.0 if evaluated_tables == 0 else max(0.0, teds_struct - teds_full)

    return OcrErrorAttribution(
        furniture_leakage_chars=furniture_leakage_chars,
        duplicate_detection_chars=duplicate_detection_chars,
        missed_detection_chars=missed_chars,
        recognition_cer_chars=cer_chars,
        reading_order_inversions=inversions,
        reading_order_delta_1_ned=round(reading_order_delta, 6),
        reading_order_kendall_rate=round(kendall_rate, 6),
        table_structure_teds_loss=round(table_struct_loss, 6),
        table_content_teds_loss=round(table_content_loss, 6),
        table_teds_full=round(teds_full, 6),
        table_teds_struct=round(teds_struct, 6),
        gt_body_chars=len(gt_body_norm),
        pred_body_chars=sum(len(blk.norm_text) for blk in dedup_blocks),
        matched_segments=matched_gt_count,
        total_gt_segments=len(gt_segments),
        raw_body_1_ned=round(raw_body_1_ned, 6),
        reordered_body_1_ned=round(reordered_body_1_ned, 6),
        gt_table_count=len([t for t in gt_tables if _parse_html_table_tree(t) is not None]),
        pred_table_count=len([t for t in effective_pred_tables if _parse_html_table_tree(t) is not None]),
    )


def aggregate_ocr_attributions(attributions: Sequence[OcrErrorAttribution]) -> dict[str, Any]:
    """Aggregate per-page ``OcrErrorAttribution`` records into cohort totals, rates, and means."""
    n = len(attributions)
    if n == 0:
        return {
            "num_samples": 0,
            "total_gt_body_chars": 0,
            "furniture_leakage_chars": 0,
            "duplicate_detection_chars": 0,
            "missed_detection_chars": 0,
            "recognition_cer_chars": 0,
            "reading_order_inversions": 0,
            "mean_reading_order_delta_1_ned": 0.0,
            "mean_reading_order_kendall_rate": 0.0,
            "table_samples": 0,
            "mean_table_teds_full": None,
            "mean_table_teds_struct": None,
            "mean_table_structure_teds_loss": 0.0,
            "mean_table_content_teds_loss": 0.0,
            "rates_per_gt_char": {
                "furniture_leakage": 0.0,
                "duplicate_detection": 0.0,
                "missed_detection": 0.0,
                "recognition_cer": 0.0,
            },
            "dominant_error_bucket": "none",
        }

    total_gt = sum(a.gt_body_chars for a in attributions)
    denom = float(max(1, total_gt))
    tot_furn = sum(a.furniture_leakage_chars for a in attributions)
    tot_dup = sum(a.duplicate_detection_chars for a in attributions)
    tot_miss = sum(a.missed_detection_chars for a in attributions)
    tot_cer = sum(a.recognition_cer_chars for a in attributions)
    tot_inv = sum(a.reading_order_inversions for a in attributions)
    mean_ro_delta = sum(a.reading_order_delta_1_ned for a in attributions) / n
    mean_ro_kendall = sum(a.reading_order_kendall_rate for a in attributions) / n

    table_items = [a for a in attributions if a.gt_table_count > 0 or a.pred_table_count > 0]
    mean_teds_full = round(sum(a.table_teds_full for a in table_items) / len(table_items), 6) if table_items else None
    mean_teds_struct = round(sum(a.table_teds_struct for a in table_items) / len(table_items), 6) if table_items else None
    mean_tbl_struct_loss = round(sum(a.table_structure_teds_loss for a in table_items) / len(table_items), 6) if table_items else 0.0
    mean_tbl_content_loss = round(sum(a.table_content_teds_loss for a in table_items) / len(table_items), 6) if table_items else 0.0

    severity = {
        "furniture_leakage_chars": tot_furn / denom,
        "duplicate_detection_chars": tot_dup / denom,
        "missed_detection_chars": tot_miss / denom,
        "recognition_cer_chars": tot_cer / denom,
        "reading_order_inversions": mean_ro_delta if mean_ro_delta > 0.0 else mean_ro_kendall,
        "table_structure_teds_loss": mean_tbl_struct_loss,
    }
    max_bucket, max_val = max(severity.items(), key=lambda item: item[1])
    return {
        "num_samples": n,
        "total_gt_body_chars": total_gt,
        "furniture_leakage_chars": tot_furn,
        "duplicate_detection_chars": tot_dup,
        "missed_detection_chars": tot_miss,
        "recognition_cer_chars": tot_cer,
        "reading_order_inversions": tot_inv,
        "mean_reading_order_delta_1_ned": round(mean_ro_delta, 6),
        "mean_reading_order_kendall_rate": round(mean_ro_kendall, 6),
        "table_samples": len(table_items),
        "mean_table_teds_full": mean_teds_full,
        "mean_table_teds_struct": mean_teds_struct,
        "mean_table_structure_teds_loss": mean_tbl_struct_loss,
        "mean_table_content_teds_loss": mean_tbl_content_loss,
        "rates_per_gt_char": {
            "furniture_leakage": round(tot_furn / denom, 6),
            "duplicate_detection": round(tot_dup / denom, 6),
            "missed_detection": round(tot_miss / denom, 6),
            "recognition_cer": round(tot_cer / denom, 6),
        },
        "dominant_error_bucket": max_bucket if max_val > 0.0 else "none",
    }


# ---------- Three-View Metrics & Source-Page Grouping ----------


def compute_three_view_ocr_metrics(
    *,
    gt_body_text: str,
    pred_body_text: str,
    gt_all_content_text: str,
    pred_all_content_text: str,
    gt_tables: Sequence[str] = (),
    pred_tables: Sequence[str] = (),
) -> dict[str, Any]:
    """Compute separated body-only 1-NED, all-content 1-NED, and HTML table TEDS metrics."""
    teds_full, teds_struct, eval_tables = evaluate_table_set_teds(gt_tables, pred_tables)
    return {
        "body_only_1_ned": round(normalized_edit_similarity(gt_body_text, pred_body_text), 4),
        "all_content_1_ned": round(normalized_edit_similarity(gt_all_content_text, pred_all_content_text), 4),
        "table_teds": round(teds_full, 4) if eval_tables > 0 else None,
        "table_teds_struct": round(teds_struct, 4) if eval_tables > 0 else None,
        "evaluated_table_slots": eval_tables,
    }


def group_by_source_page_id(
    records: Sequence[Mapping[str, Any]],
    *,
    metric_keys: Sequence[str] = ("body_only_1_ned", "all_content_1_ned", "char_f1", "table_teds", "table_teds_struct"),
) -> dict[str, Any]:
    """Group multi-variant page records by ``source_page_id`` with mean, worst, and paired flags."""
    buckets: dict[str, list[Mapping[str, Any]]] = {}
    for idx, rec in enumerate(records):
        raw_sid = rec.get("source_page_id")
        if raw_sid is not None and str(raw_sid).strip():
            sid = str(raw_sid).strip()
        elif rec.get("img_path"):
            sid = Path(str(rec["img_path"])).stem
        else:
            sid = f"page_{idx}"
        buckets.setdefault(sid, []).append(rec)

    groups: dict[str, dict[str, Any]] = {}
    for sid in sorted(buckets.keys()):
        items = buckets[sid]
        mean_map: dict[str, float] = {}
        worst_map: dict[str, float] = {}
        for mk in metric_keys:
            vals = [float(it[mk]) for it in items if isinstance(it.get(mk), (int, float)) and not isinstance(it.get(mk), bool) and math.isfinite(float(it[mk]))]
            if vals:
                mean_map[mk] = round(sum(vals) / len(vals), 4)
                worst_map[mk] = round(min(vals), 4)
        groups[sid] = {
            "count": len(items),
            "is_paired_diagnostic": len(items) > 1,
            "categories": sorted({str(it["category"]) for it in items if it.get("category")}),
            "mean": mean_map,
            "worst": worst_map,
        }

    macro_mean = {
        mk: round(sum(g["mean"][mk] for g in groups.values() if mk in g["mean"]) / sum(1 for g in groups.values() if mk in g["mean"]), 4)
        for mk in metric_keys
        if any(mk in g["mean"] for g in groups.values())
    }
    macro_worst = {
        mk: round(sum(g["worst"][mk] for g in groups.values() if mk in g["worst"]) / sum(1 for g in groups.values() if mk in g["worst"]), 4)
        for mk in metric_keys
        if any(mk in g["worst"] for g in groups.values())
    }
    paired_group_count = sum(1 for g in groups.values() if g["is_paired_diagnostic"])
    return {
        "total_samples": len(records),
        "unique_source_pages": len(groups),
        "paired_diagnostic": paired_group_count > 0,
        "paired_group_count": paired_group_count,
        "max_variants_per_source": max((g["count"] for g in groups.values()), default=0),
        "macro_mean": macro_mean,
        "macro_worst": macro_worst,
        "groups": groups,
    }


def _load_cli_samples(path: Path) -> list[dict[str, Any]]:
    """Load evaluation sample dicts from a JSON list or JSONL file."""
    raw_text = path.read_text(encoding="utf-8").strip()
    if not raw_text:
        return []
    if path.suffix.lower() == ".jsonl":
        return [json.loads(line) for line in raw_text.splitlines() if line.strip()]
    parsed = json.loads(raw_text)
    if not isinstance(parsed, list):
        raise ValueError(f"Expected JSON list in {path}")
    return [dict(item) for item in parsed]


def main(argv: Sequence[str] | None = None) -> int:
    """Run dataset-agnostic 6-category OCR error attribution over a JSON/JSONL file."""
    parser = argparse.ArgumentParser(description="Dataset-agnostic 6-category OCR error attribution CLI.")
    parser.add_argument("--input", required=True, help="Input JSON list or JSONL file of OCR samples.")
    parser.add_argument("--output", default="", help="Optional output JSON file path (defaults to stdout).")
    args = parser.parse_args(list(argv) if argv is not None else None)

    samples = _load_cli_samples(Path(args.input))
    attributions: list[OcrErrorAttribution] = []
    sample_outputs: list[dict[str, Any]] = []
    for idx, sample in enumerate(samples):
        attr = attribute_ocr_errors(
            str(sample.get("gt_body_text") or ""),
            sample.get("pred_blocks") or [],
            gt_tables=sample.get("gt_tables") or (),
            pred_tables=sample.get("pred_tables") or (),
            gt_furniture_text=str(sample.get("gt_furniture_text") or ""),
        )
        attributions.append(attr)
        row_out = {"index": idx, **attr.to_dict()}
        if sample.get("source_page_id"):
            row_out["source_page_id"] = str(sample["source_page_id"])
        sample_outputs.append(row_out)

    rendered = json.dumps({"summary": aggregate_ocr_attributions(attributions), "samples": sample_outputs}, indent=2, ensure_ascii=False)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered + "\n", encoding="utf-8")
    else:
        sys.stdout.write(rendered + "\n")
    return 0


__all__ = [
    "FURNITURE_BLOCK_KINDS",
    "TABLE_BLOCK_KINDS",
    "OcrErrorAttribution",
    "aggregate_ocr_attributions",
    "assert_complete_ocr_run",
    "attribute_ocr_errors",
    "compute_html_table_teds",
    "compute_three_view_ocr_metrics",
    "evaluate_table_set_teds",
    "extract_html_tables",
    "group_by_source_page_id",
    "levenshtein_distance",
    "normalize_ocr_text",
    "normalized_edit_similarity",
    "strip_html_tables",
]


if __name__ == "__main__":
    raise SystemExit(main())
