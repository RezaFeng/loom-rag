# -*- coding: utf-8 -*-
"""四维纯代码确定性文档解析算分器（零业务依赖、零大模型调用）。

提供：
1. 文本保真与阅读顺序（``normalized_edit_similarity``、乱码与噪声检查）
2. 目录树层级准确率（标题 P/R/F1 + Zhang-Shasha 有序树编辑距离 ``outline_teds``）
3. 复杂 HTML 表格还原度（``table_teds_struct`` 与 ``table_teds_full``，保留 ``rowspan``/``colspan``）
4. 切块与溯源契约分（原子条款完整率、路径覆盖、非整页假框占比、Token 分布健康度）
"""

from __future__ import annotations

import difflib
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from bs4 import BeautifulSoup, Tag

from tools.parsing_eval.schema import (
    CanonicalParseOutput,
    DocumentEvalScore,
    EvalHeadingNode,
    GroundTruthSpec,
    SuiteEvalReport,
)

_WHITESPACE_RE = re.compile(r"\s+")
_PUNCT_STRIP_RE = re.compile(r"[\s\u3000·•.,;:!?，。；：！？()（）\[\]【】《》\"'“”‘’\-—–_/\\]+")
_GARBLED_CID_RE = re.compile(r"\(cid:\d+\)")
_FULL_PAGE_BBOX = (0, 0, 1000, 1000)

_MAX_EXACT_DP_CHARS = 1_200
_MAX_TREE_NODES = 160
_TOKEN_UNIT_RE = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_]+|[^\s]")


@dataclass(slots=True)
class OrderedTreeNode:
    """通用有序树节点，用于目录树与 HTML 表格的 Zhang-Shasha 编辑距离计算。"""

    tag: str
    text: str = ""
    attrs: tuple[tuple[str, str], ...] = ()
    children: list[OrderedTreeNode] = field(default_factory=list)


def normalize_text(text: str) -> str:
    """规范化文本空白符，用于稳定字符级对比。"""
    return _WHITESPACE_RE.sub(" ", (text or "").strip())


def normalize_heading_key(title: str) -> str:
    """规范化标题文本用于跨格式精确匹配（忽略标点、空白与大小写差异）。"""
    return _PUNCT_STRIP_RE.sub("", (title or "").strip().lower())


def _levenshtein_distance(a: str, b: str) -> int:
    """空间优化 O(min(N, M)) Wagner-Fischer 编辑距离。"""
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)
    if len(a) < len(b):
        a, b = b, a
    prev = list(range(len(b) + 1))
    for i, ch_a in enumerate(a, start=1):
        curr = [i] * (len(b) + 1)
        for j, ch_b in enumerate(b, start=1):
            cost = 0 if ch_a == ch_b else 1
            curr[j] = min(
                prev[j] + 1,
                curr[j - 1] + 1,
                prev[j - 1] + cost,
            )
        prev = curr
    return prev[-1]


def normalized_edit_similarity(pred: str, target: str) -> float:
    """计算归一化编辑相似度（1.0 - NED），长文本自动切换词元级序列比对防止 O(N^2) 卡顿。"""
    p = normalize_text(pred)
    t = normalize_text(target)
    if not p and not t:
        return 1.0
    if not p or not t:
        return 0.0
    max_len = max(len(p), len(t))
    if max_len <= _MAX_EXACT_DP_CHARS:
        dist = _levenshtein_distance(p, t)
        return max(0.0, 1.0 - dist / max_len)
    # 长文档按词元/单汉字切分为线性窗口块比对，避免 O(N^2) 字符级回溯超时
    tok_p = _TOKEN_UNIT_RE.findall(p)
    tok_t = _TOKEN_UNIT_RE.findall(t)
    if not tok_p or not tok_t:
        return 0.0
    window = 400
    if max(len(tok_p), len(tok_t)) <= 2_000:
        return float(difflib.SequenceMatcher(None, tok_p, tok_t, autojunk=True).ratio())
    n_blocks = max(1, (max(len(tok_p), len(tok_t)) + window - 1) // window)
    step_p = max(1, len(tok_p) // n_blocks)
    step_t = max(1, len(tok_t) // n_blocks)
    sims: list[float] = []
    for idx in range(n_blocks):
        seg_p = tok_p[idx * step_p : (idx + 1) * step_p if idx + 1 < n_blocks else len(tok_p)]
        seg_t = tok_t[idx * step_t : (idx + 1) * step_t if idx + 1 < n_blocks else len(tok_t)]
        sims.append(float(difflib.SequenceMatcher(None, seg_p, seg_t, autojunk=True).ratio()))
    return sum(sims) / len(sims)


def _postorder_index(
    root: OrderedTreeNode,
) -> tuple[list[OrderedTreeNode], list[int], list[int]]:
    """对有序树执行后序遍历，返回节点表、每节点最左叶后序索引与关键根节点集合。"""
    nodes: list[OrderedTreeNode] = []
    leftmost: list[int] = []

    def _dfs(node: OrderedTreeNode) -> int:
        if not node.children:
            idx = len(nodes)
            nodes.append(node)
            leftmost.append(idx)
            return idx
        first_leaf = _dfs(node.children[0])
        for child in node.children[1:]:
            _dfs(child)
        idx = len(nodes)
        nodes.append(node)
        leftmost.append(first_leaf)
        return first_leaf

    _dfs(root)
    last_for_leaf: dict[int, int] = {leaf: idx for idx, leaf in enumerate(leftmost)}
    keyroots = sorted(last_for_leaf.values())
    return nodes, leftmost, keyroots


def zhang_shasha_tree_distance(
    tree_a: OrderedTreeNode,
    tree_b: OrderedTreeNode,
    *,
    replace_cost: Callable[[OrderedTreeNode, OrderedTreeNode], float],
) -> tuple[float, int, int]:
    """计算两棵有序树的 Zhang-Shasha 树编辑距离，返回 ``(distance, size_a, size_b)``。"""
    nodes_a, l_a, kr_a = _postorder_index(tree_a)
    nodes_b, l_b, kr_b = _postorder_index(tree_b)
    n_a = len(nodes_a)
    n_b = len(nodes_b)
    if n_a == 0 and n_b == 0:
        return 0.0, 0, 0
    if n_a == 0:
        return float(n_b), 0, n_b
    if n_b == 0:
        return float(n_a), n_a, 0

    treedist: list[list[float]] = [[0.0] * n_b for _ in range(n_a)]

    for i in kr_a:
        li = l_a[i]
        m = i - li + 1
        for j in kr_b:
            lj = l_b[j]
            n = j - lj + 1
            fd: list[list[float]] = [[0.0] * (n + 1) for _ in range(m + 1)]
            for r in range(1, m + 1):
                fd[r][0] = fd[r - 1][0] + 1.0
            for c in range(1, n + 1):
                fd[0][c] = fd[0][c - 1] + 1.0
            for r in range(1, m + 1):
                di = li + r - 1
                ldi = l_a[di]
                for c in range(1, n + 1):
                    dj = lj + c - 1
                    ldj = l_b[dj]
                    if ldi == li and ldj == lj:
                        sub_cost = replace_cost(nodes_a[di], nodes_b[dj])
                        val = min(
                            fd[r - 1][c] + 1.0,
                            fd[r][c - 1] + 1.0,
                            fd[r - 1][c - 1] + sub_cost,
                        )
                        fd[r][c] = val
                        treedist[di][dj] = val
                    else:
                        r_prev = ldi - li
                        c_prev = ldj - lj
                        fd[r][c] = min(
                            fd[r - 1][c] + 1.0,
                            fd[r][c - 1] + 1.0,
                            fd[r_prev][c_prev] + treedist[di][dj],
                        )

    return treedist[n_a - 1][n_b - 1], n_a, n_b


def _build_outline_tree(headings: Sequence[EvalHeadingNode], *, max_nodes: int = _MAX_TREE_NODES) -> OrderedTreeNode:
    """按标题 level 栈将扁平目录序列构造成有序层级树。"""
    root = OrderedTreeNode(tag="ROOT")
    stack: list[tuple[int, OrderedTreeNode]] = [(0, root)]
    count = 1
    for item in headings:
        if count >= max_nodes:
            break
        key = normalize_heading_key(item.title)
        if not key:
            continue
        lvl = max(1, int(item.level))
        while len(stack) > 1 and stack[-1][0] >= lvl:
            stack.pop()
        node = OrderedTreeNode(tag=f"H{min(lvl, 6)}", text=key)
        stack[-1][1].children.append(node)
        stack.append((lvl, node))
        count += 1
    return root


def _heading_replace_cost(node_a: OrderedTreeNode, node_b: OrderedTreeNode) -> float:
    """目录树节点替换代价：同文本同级为 0，同文本跨级 0.25，不同文本按 1-NED 计费。"""
    if node_a.tag == "ROOT" and node_b.tag == "ROOT":
        return 0.0
    if node_a.tag == "ROOT" or node_b.tag == "ROOT":
        return 1.0
    text_sim = normalized_edit_similarity(node_a.text, node_b.text)
    if text_sim >= 0.999:
        return 0.0 if node_a.tag == node_b.tag else 0.25
    level_penalty = 0.0 if node_a.tag == node_b.tag else 0.15
    return min(1.0, (1.0 - text_sim) + level_penalty)


def evaluate_outline(
    pred_outline: Sequence[EvalHeadingNode],
    gt_outline: Sequence[EvalHeadingNode],
) -> dict[str, float]:
    """计算目录树标题 Precision、Recall、F1 与有序树编辑距离相似度 ``outline_teds``。"""
    pred_keys = [normalize_heading_key(h.title) for h in pred_outline if normalize_heading_key(h.title)]
    gt_keys = [normalize_heading_key(h.title) for h in gt_outline if normalize_heading_key(h.title)]

    if not pred_keys and not gt_keys:
        return {"precision": 1.0, "recall": 1.0, "f1": 1.0, "teds": 1.0}
    if not pred_keys or not gt_keys:
        return {"precision": 0.0, "recall": 0.0, "f1": 0.0, "teds": 0.0}

    used_gt: set[int] = set()
    matched = 0
    for pk in pred_keys:
        best_idx = -1
        best_sim = 0.0
        for idx, gk in enumerate(gt_keys):
            if idx in used_gt:
                continue
            if pk == gk:
                best_idx = idx
                best_sim = 1.0
                break
            sim = min(len(pk), len(gk)) / max(len(pk), len(gk)) if (pk in gk or gk in pk) else normalized_edit_similarity(pk, gk)
            if sim > best_sim:
                best_sim = sim
                best_idx = idx
        if best_idx >= 0 and best_sim >= 0.80:
            used_gt.add(best_idx)
            matched += 1

    precision = matched / len(pred_keys)
    recall = matched / len(gt_keys)
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    tree_pred = _build_outline_tree(pred_outline)
    tree_gt = _build_outline_tree(gt_outline)
    dist, size_p, size_g = zhang_shasha_tree_distance(tree_pred, tree_gt, replace_cost=_heading_replace_cost)
    denom = max(size_p, size_g, 1)
    teds = max(0.0, 1.0 - dist / denom)

    return {
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "teds": round(teds, 4),
    }


def _parse_html_table_tree(html: str, *, max_nodes: int = _MAX_TREE_NODES) -> tuple[OrderedTreeNode, bool]:
    """将 HTML ``<table>`` 规范化为 ``table -> tr -> td(rowspan, colspan)`` 有序树。"""
    soup = BeautifulSoup(html or "", "lxml")
    table_tag = soup.find("table")
    root = OrderedTreeNode(tag="table")
    if not isinstance(table_tag, Tag):
        return root, False

    truncated = False
    node_budget = max_nodes - 1
    for tr in table_tag.find_all("tr"):
        if not isinstance(tr, Tag):
            continue
        if node_budget <= 1:
            truncated = True
            break
        row_node = OrderedTreeNode(tag="tr")
        node_budget -= 1
        for cell in tr.find_all(["td", "th"], recursive=False):
            if not isinstance(cell, Tag):
                continue
            if node_budget <= 0:
                truncated = True
                break
            rowspan_raw = str(cell.get("rowspan") or "1").strip()
            colspan_raw = str(cell.get("colspan") or "1").strip()
            rowspan = rowspan_raw if rowspan_raw.isdigit() and int(rowspan_raw) > 1 else "1"
            colspan = colspan_raw if colspan_raw.isdigit() and int(colspan_raw) > 1 else "1"
            cell_text = normalize_text(cell.get_text(" ", strip=True))
            row_node.children.append(
                OrderedTreeNode(
                    tag="td",
                    text=cell_text,
                    attrs=(("rowspan", rowspan), ("colspan", colspan)),
                ),
            )
            node_budget -= 1
        if row_node.children:
            root.children.append(row_node)
    return root, truncated


def _table_struct_replace_cost(node_a: OrderedTreeNode, node_b: OrderedTreeNode) -> float:
    """表格纯结构替换代价：标签不同为 1.0，单元格 ``rowspan``/``colspan`` 不一致按 0.5/1.0 惩罚。"""
    if node_a.tag != node_b.tag:
        return 1.0
    if node_a.tag != "td":
        return 0.0
    if node_a.attrs == node_b.attrs:
        return 0.0
    return 0.75


def _table_full_replace_cost(node_a: OrderedTreeNode, node_b: OrderedTreeNode) -> float:
    """表格结构+内容替换代价：合并跨度不匹配惩罚 + 单元格归一化文本编辑距离。"""
    if node_a.tag != node_b.tag:
        return 1.0
    if node_a.tag != "td":
        return 0.0
    span_penalty = 0.0 if node_a.attrs == node_b.attrs else 0.5
    text_cost = 1.0 - normalized_edit_similarity(node_a.text, node_b.text)
    return min(1.0, span_penalty + (1.0 - span_penalty) * text_cost)


def compute_table_teds_pair(pred_html: str, gt_html: str) -> tuple[float, float, bool]:
    """计算单对 HTML 表格的 ``(teds_struct, teds_full, truncated)``。"""
    tree_p, trunc_p = _parse_html_table_tree(pred_html)
    tree_g, trunc_g = _parse_html_table_tree(gt_html)
    if not tree_p.children and not tree_g.children:
        return 1.0, 1.0, trunc_p or trunc_g
    if not tree_p.children or not tree_g.children:
        return 0.0, 0.0, trunc_p or trunc_g

    dist_s, size_p, size_g = zhang_shasha_tree_distance(tree_p, tree_g, replace_cost=_table_struct_replace_cost)
    dist_f, _, _ = zhang_shasha_tree_distance(tree_p, tree_g, replace_cost=_table_full_replace_cost)
    denom = max(size_p, size_g, 1)
    return (
        round(max(0.0, 1.0 - dist_s / denom), 4),
        round(max(0.0, 1.0 - dist_f / denom), 4),
        trunc_p or trunc_g,
    )


def evaluate_tables(
    pred_tables_html: Sequence[str],
    gt_tables_html: Sequence[str],
) -> dict[str, Any]:
    """贪心配对文档内多张预测表与真值表，返回平均 ``teds_struct`` 与 ``teds_full``。"""
    if not pred_tables_html and not gt_tables_html:
        return {"teds_struct": 1.0, "teds_full": 1.0, "truncated": False, "matched_pairs": 0}
    if not pred_tables_html or not gt_tables_html:
        return {"teds_struct": 0.0, "teds_full": 0.0, "truncated": False, "matched_pairs": 0}

    used_pred: set[int] = set()
    struct_scores: list[float] = []
    full_scores: list[float] = []
    any_truncated = False

    for gt_html in gt_tables_html:
        best_idx = -1
        best_s = -1.0
        best_f = -1.0
        best_trunc = False
        for idx, pred_html in enumerate(pred_tables_html):
            if idx in used_pred:
                continue
            s_score, f_score, trunc = compute_table_teds_pair(pred_html, gt_html)
            if (f_score, s_score) > (best_f, best_s):
                best_idx = idx
                best_s = s_score
                best_f = f_score
                best_trunc = trunc
        if best_idx >= 0:
            used_pred.add(best_idx)
            struct_scores.append(best_s)
            full_scores.append(best_f)
            any_truncated = any_truncated or best_trunc
        else:
            struct_scores.append(0.0)
            full_scores.append(0.0)

    # 额外冗余表（多拆碎表）计入分母惩罚
    denom = max(len(gt_tables_html), len(pred_tables_html))
    return {
        "teds_struct": round(sum(struct_scores) / denom, 4),
        "teds_full": round(sum(full_scores) / denom, 4),
        "truncated": any_truncated,
        "matched_pairs": len(used_pred),
    }


def evaluate_document(
    output: CanonicalParseOutput,
    gt: GroundTruthSpec | None = None,
    *,
    elapsed_ms: float = 0.0,
) -> DocumentEvalScore:
    """对单篇文档的中立解析输出执行四维确定性算分。"""
    dataset = gt.dataset if gt is not None else "local"
    full_text = output.full_text or "\n".join(chk.raw_text for chk in output.chunks)
    garbled_hits = len(_GARBLED_CID_RE.findall(full_text)) + full_text.count("\ufffd")

    text_ned: float | None = None
    probe_recall: float | None = None
    noise_clean_rate: float | None = None
    outline_p: float | None = None
    outline_r: float | None = None
    outline_f1: float | None = None
    outline_teds: float | None = None
    table_s: float | None = None
    table_f: float | None = None
    atomic_intact_rate: float | None = None
    details: dict[str, Any] = {}

    norm_full_compact = _WHITESPACE_RE.sub("", full_text)

    if gt is not None:
        if gt.expected_text is not None:
            raw_ned = normalized_edit_similarity(full_text, gt.expected_text)
            garbled_penalty = min(0.25, garbled_hits * 0.02)
            text_ned = round(max(0.0, raw_ned - garbled_penalty), 4)
        if gt.must_contain_probes:
            hits = sum(1 for probe in gt.must_contain_probes if _WHITESPACE_RE.sub("", probe) in norm_full_compact)
            probe_recall = round(hits / len(gt.must_contain_probes), 4)
        if gt.must_not_contain:
            clean = sum(1 for banned in gt.must_not_contain if _WHITESPACE_RE.sub("", banned) not in norm_full_compact)
            noise_clean_rate = round(clean / len(gt.must_not_contain), 4)
        if gt.expected_outline is not None:
            out_res = evaluate_outline(output.outline, gt.expected_outline)
            outline_p = out_res["precision"]
            outline_r = out_res["recall"]
            outline_f1 = out_res["f1"]
            outline_teds = out_res["teds"]
        if gt.expected_tables_html is not None:
            pred_htmls = [tbl.html for tbl in output.tables if tbl.html.strip()]
            tbl_res = evaluate_tables(pred_htmls, gt.expected_tables_html)
            table_s = float(tbl_res["teds_struct"])
            table_f = float(tbl_res["teds_full"])
            details["table_truncated"] = bool(tbl_res["truncated"])
            details["table_matched_pairs"] = int(tbl_res["matched_pairs"])
        if gt.atomic_chunk_probes:
            intact = 0
            for probe in gt.atomic_chunk_probes:
                probe_compact = _WHITESPACE_RE.sub("", probe)
                if any(probe_compact in _WHITESPACE_RE.sub("", chk.raw_text or chk.text) for chk in output.chunks):
                    intact += 1
            atomic_intact_rate = round(intact / len(gt.atomic_chunk_probes), 4)

    # 切块与溯源契约分（无 GT 时同样可测结构健康度）
    if output.chunks:
        non_fake_bbox = sum(1 for chk in output.chunks if tuple(chk.bbox) != _FULL_PAGE_BBOX and chk.precision != "page_anchor")
        exact_bbox_ratio = round(non_fake_bbox / len(output.chunks), 4)
        with_heading_path = sum(1 for chk in output.chunks if chk.heading_path.strip())
        heading_path_ratio = round(with_heading_path / len(output.chunks), 4)
        healthy_tokens = sum(1 for chk in output.chunks if 8 <= chk.token_count <= 1_600)
        healthy_token_ratio = round(healthy_tokens / len(output.chunks), 4)
    else:
        exact_bbox_ratio = 0.0
        heading_path_ratio = 0.0
        healthy_token_ratio = 0.0

    # 综合切块契约分：有原子探针时按权重纳入，PDF/视觉期待精确框时惩罚假框
    components: list[float] = [healthy_token_ratio]
    if output.outline:
        components.append(heading_path_ratio)
    if atomic_intact_rate is not None:
        components.append(atomic_intact_rate)
    if gt is not None and gt.expect_exact_bbox:
        components.append(exact_bbox_ratio)
    chunk_contract_score = round(sum(components) / len(components), 4) if components else 0.0

    return DocumentEvalScore(
        doc_id=output.doc_id,
        dataset=dataset,
        filename=output.filename,
        detected_format=output.detected_format,
        elapsed_ms=round(elapsed_ms, 2),
        page_count=output.page_count,
        heading_count=len(output.outline),
        table_count=len(output.tables),
        chunk_count=len(output.chunks),
        text_ned=text_ned,
        probe_recall=probe_recall,
        noise_clean_rate=noise_clean_rate,
        garbled_hits=garbled_hits,
        outline_precision=outline_p,
        outline_recall=outline_r,
        outline_f1=outline_f1,
        outline_teds=outline_teds,
        table_teds_struct=table_s,
        table_teds_full=table_f,
        chunk_contract_score=chunk_contract_score,
        atomic_probe_intact_rate=atomic_intact_rate,
        exact_bbox_ratio=exact_bbox_ratio,
        heading_path_ratio=heading_path_ratio,
        healthy_token_ratio=healthy_token_ratio,
        warnings_count=len(output.warnings),
        details=details,
    )


def _mean_optional(values: Sequence[float | None]) -> float | None:
    valid = [v for v in values if v is not None]
    if not valid:
        return None
    return round(sum(valid) / len(valid), 4)


def aggregate_suite_report(
    adapter_name: str,
    scores: Sequence[DocumentEvalScore],
    *,
    total_elapsed_ms: float,
) -> SuiteEvalReport:
    """按全量与分数据集汇总评测报告。"""

    def _summarize(group: Sequence[DocumentEvalScore]) -> dict[str, float | int | None]:
        ok = [d for d in group if d.error is None]
        return {
            "docs": len(group),
            "succeeded": len(ok),
            "failed": len(group) - len(ok),
            "avg_elapsed_ms": round(sum(d.elapsed_ms for d in ok) / len(ok), 2) if ok else 0.0,
            "avg_text_ned": _mean_optional([d.text_ned for d in ok]),
            "avg_probe_recall": _mean_optional([d.probe_recall for d in ok]),
            "avg_outline_f1": _mean_optional([d.outline_f1 for d in ok]),
            "avg_outline_teds": _mean_optional([d.outline_teds for d in ok]),
            "avg_table_teds_struct": _mean_optional([d.table_teds_struct for d in ok]),
            "avg_table_teds_full": _mean_optional([d.table_teds_full for d in ok]),
            "avg_chunk_contract": _mean_optional([d.chunk_contract_score for d in ok]),
            "total_garbled_hits": sum(d.garbled_hits for d in ok),
            "total_headings": sum(d.heading_count for d in ok),
            "total_tables": sum(d.table_count for d in ok),
            "total_chunks": sum(d.chunk_count for d in ok),
        }

    by_ds_buckets: dict[str, list[DocumentEvalScore]] = {}
    for item in scores:
        by_ds_buckets.setdefault(item.dataset, []).append(item)

    succeeded = sum(1 for item in scores if item.error is None)
    return SuiteEvalReport(
        adapter_name=adapter_name,
        total_docs=len(scores),
        succeeded_docs=succeeded,
        failed_docs=len(scores) - succeeded,
        total_elapsed_ms=round(total_elapsed_ms, 2),
        summary=_summarize(scores),
        by_dataset={ds: _summarize(items) for ds, items in sorted(by_ds_buckets.items())},
        documents=list(scores),
    )
