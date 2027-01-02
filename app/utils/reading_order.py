# -*- coding: utf-8 -*-
"""通用非 Guillotine 版面拓扑阅读序求解器（递归 XY-Cut + 硬/软偏序图 + Tarjan SCC 消环）。

本模块仅依赖 Python 标准库，严格遵守 ``app.utils`` 零上层耦合边界。
输出强制满足四项不变量：元素 100% 守恒、零重复、严格无环、输入排列完全不变。
"""

from __future__ import annotations

import heapq
import statistics
from collections.abc import Sequence
from dataclasses import dataclass

_EXACT_SCC_LIMIT = 7
_MIN_VERTICAL_GUTTER = 12
_MIN_MULTICOLUMN_WIDTH = 180
_HARD_X_OVERLAP_RATIO = 0.25
_WIDE_HEADING_RATIO = 0.55


@dataclass(frozen=True, slots=True)
class OrderableBlock:
    """可参与阅读序求解的不可变二维区域节点（归一化 ``[0, 1000]`` 坐标）。"""

    block_id: str
    bbox: tuple[int, int, int, int]
    kind: str = "paragraph"
    is_atomic: bool = False


@dataclass(frozen=True, slots=True)
class ReadingOrderDiagnostics:
    """拓扑阅读序求解统计与冲突消解诊断信息。"""

    xy_cut_splits: int = 0
    dag_subproblems: int = 0
    scc_conflicts: int = 0
    hard_cycle_fallback: bool = False
    soft_edges_broken: int = 0


@dataclass(frozen=True, slots=True)
class _NormNode:
    """经过坐标规整与规范键预排序后的内部节点表示。"""

    orig: OrderableBlock
    x0: int
    y0: int
    x1: int
    y1: int
    w: int
    h: int
    cx: float
    cy: float
    canon_key: tuple[int, int, int, int, str, bool, str]


@dataclass(slots=True)
class _MutableDiag:
    """求解过程中累加的可变诊断计数器。"""

    xy_cut_splits: int = 0
    dag_subproblems: int = 0
    scc_conflicts: int = 0
    hard_cycle_fallback: bool = False
    soft_edges_broken: int = 0

    def freeze(self) -> ReadingOrderDiagnostics:
        """冻结为不可变 ``ReadingOrderDiagnostics``。"""
        return ReadingOrderDiagnostics(
            xy_cut_splits=self.xy_cut_splits,
            dag_subproblems=self.dag_subproblems,
            scc_conflicts=self.scc_conflicts,
            hard_cycle_fallback=self.hard_cycle_fallback,
            soft_edges_broken=self.soft_edges_broken,
        )


def _normalize_node(block: OrderableBlock) -> _NormNode:
    """将 ``OrderableBlock`` 坐标规整为有序矩形并生成排列无关规范键。"""
    rx0, ry0, rx1, ry1 = int(block.bbox[0]), int(block.bbox[1]), int(block.bbox[2]), int(block.bbox[3])
    x0, x1 = (rx0, rx1) if rx0 <= rx1 else (rx1, rx0)
    y0, y1 = (ry0, ry1) if ry0 <= ry1 else (ry1, ry0)
    w = max(1, x1 - x0)
    h = max(1, y1 - y0)
    return _NormNode(
        orig=block,
        x0=x0,
        y0=y0,
        x1=x1,
        y1=y1,
        w=w,
        h=h,
        cx=(x0 + x1) / 2.0,
        cy=(y0 + y1) / 2.0,
        canon_key=(y0, x0, y1, x1, block.kind, block.is_atomic, block.block_id),
    )


def _compute_visual_band_keys(nodes: Sequence[_NormNode]) -> list[tuple[int, int, int, int, int, str, bool, str]]:
    """按容忍轻微 Y 抖动的视觉水平行带计算节点稳定排序键 ``(band_idx, x0, y0, ...)``。"""
    n = len(nodes)
    if n == 0:
        return []
    order = sorted(range(n), key=lambda i: (nodes[i].cy, nodes[i].x0, nodes[i].canon_key))
    bands: list[dict[str, object]] = []
    for idx in order:
        nd = nodes[idx]
        if bands:
            cur = bands[-1]
            ref_h = float(cur["ref_h"])  # type: ignore[arg-type]
            ref_cy = float(cur["ref_cy"])  # type: ignore[arg-type]
            if abs(nd.cy - ref_cy) <= 0.5 * min(ref_h, float(nd.h)):
                members: list[int] = cur["members"]  # type: ignore[assignment]
                members.append(idx)
                cnt = len(members)
                sum_cy = float(cur["sum_cy"]) + nd.cy  # type: ignore[arg-type]
                sum_h = float(cur["sum_h"]) + float(nd.h)  # type: ignore[arg-type]
                cur["sum_cy"] = sum_cy
                cur["sum_h"] = sum_h
                cur["ref_cy"] = sum_cy / cnt
                cur["ref_h"] = sum_h / cnt
                continue
        bands.append(
            {
                "members": [idx],
                "sum_cy": nd.cy,
                "sum_h": float(nd.h),
                "ref_cy": nd.cy,
                "ref_h": float(nd.h),
            },
        )
    bands.sort(key=lambda b: float(b["ref_cy"]))  # type: ignore[arg-type]
    band_keys: list[tuple[int, int, int, int, int, str, bool, str]] = [(0, 0, 0, 0, 0, "", False, "") for _ in range(n)]
    for b_idx, band in enumerate(bands):
        for idx in band["members"]:  # type: ignore[attr-defined]
            nd = nodes[idx]
            band_keys[idx] = (b_idx, nd.x0, nd.y0, nd.y1, nd.x1, nd.orig.kind, nd.orig.is_atomic, nd.orig.block_id)
    return band_keys


def _find_clean_gaps(intervals: list[tuple[int, int]]) -> list[tuple[int, int, int]]:
    """合并投影区间并返回全部不切割任何块的干净间隙 ``(gap_width, gap_start, gap_end)``。"""
    if len(intervals) < 2:
        return []
    ordered = sorted(intervals)
    merged: list[list[int]] = [[ordered[0][0], ordered[0][1]]]
    for lo, hi in ordered[1:]:
        if lo < merged[-1][1]:
            if hi > merged[-1][1]:
                merged[-1][1] = hi
        else:
            merged.append([lo, hi])
    if len(merged) < 2:
        return []
    return [(merged[i + 1][0] - merged[i][1], merged[i][1], merged[i + 1][0]) for i in range(len(merged) - 1)]


def _count_vertical_bands(nodes: Sequence[_NormNode]) -> int:
    """估算子集合内的非重叠垂直行带数。"""
    if not nodes:
        return 0
    intervals = sorted((nd.y0, nd.y1) for nd in nodes)
    bands = 1
    cur_end = intervals[0][1]
    for y0, y1 in intervals[1:]:
        if y0 >= cur_end:
            bands += 1
            cur_end = y1
        elif y1 > cur_end:
            cur_end = y1
    return bands


def _horizontal_cut_severs_multicolumn_flow(
    nodes: Sequence[_NormNode],
    h_gap_tuple: tuple[int, int, int],
    *,
    v_min_gap: int,
    median_h: float,
) -> bool:
    """判定候选水平切口是否腰斩紧邻上下连续分栏区共享的合法垂直中缝。

    从水平切口向正上方（按 ``-nd.y1``）与正下方（按 ``+nd.y0``）执行几何前沿扫描，
    遇到首个侵入候选垂直中缝的跨缝/通栏阻断块即停止该侧扩展；若四象限均非空且满足合法正文多栏几何约束
    （非大断层、``min_col_w >= _MIN_MULTICOLUMN_WIDTH`` 且 ``v_gap <= min_col_w``），则判定该水平切口切断纵向列流。
    """
    h_gap, h_start, h_end = h_gap_tuple
    above_all = [nd for nd in nodes if nd.y1 <= h_start]
    below_all = [nd for nd in nodes if nd.y0 >= h_end]
    if not above_all or not below_all:
        return False

    above_scan = sorted(above_all, key=lambda nd: (-nd.y1, nd.canon_key))
    below_scan = sorted(below_all, key=lambda nd: (nd.y0, nd.canon_key))
    v_starts = sorted({nd.x1 for nd in nodes})
    ref_h = min(median_h, 60.0)

    for v_start in v_starts:
        v_probe_end = v_start + v_min_gap

        above_left: list[_NormNode] = []
        above_right: list[_NormNode] = []
        for nd in above_scan:
            if nd.x1 <= v_start:
                above_left.append(nd)
            elif nd.x0 >= v_probe_end:
                above_right.append(nd)
            else:
                break
        if not above_left or not above_right:
            continue

        below_left: list[_NormNode] = []
        below_right: list[_NormNode] = []
        for nd in below_scan:
            if nd.x1 <= v_start:
                below_left.append(nd)
            elif nd.x0 >= v_probe_end:
                below_right.append(nd)
            else:
                break
        if not below_left or not below_right:
            continue

        left_all = above_left + below_left
        right_all = above_right + below_right
        actual_v_start = max(nd.x1 for nd in left_all)
        actual_v_end = min(nd.x0 for nd in right_all)
        actual_v_gap = actual_v_end - actual_v_start
        if actual_v_gap < v_min_gap:
            continue
        if any(nd.x1 > actual_v_start and nd.x0 < actual_v_end for nd in (*left_all, *right_all)):
            continue

        left_w = actual_v_start - min(nd.x0 for nd in left_all)
        right_w = max(nd.x1 for nd in right_all) - actual_v_end
        min_col_w = min(left_w, right_w)
        if min_col_w < _MIN_MULTICOLUMN_WIDTH or actual_v_gap > min_col_w:
            continue

        is_major_h_break = h_gap >= max(60.0, 1.8 * ref_h) and h_gap >= actual_v_gap
        if not is_major_h_break:
            return True
    return False


def _select_xy_cut(nodes: list[_NormNode]) -> tuple[str, list[list[_NormNode]]] | None:
    """尝试寻找不切割任何块且不腰斩多栏纵向列流的干净水平或垂直 XY-Cut 分割；无法切分时返回 ``None``。"""
    if len(nodes) < 2:
        return None

    median_h = float(statistics.median(nd.h for nd in nodes))
    v_min_gap = max(_MIN_VERTICAL_GUTTER, min(24, round(0.40 * median_h)))

    h_gaps_all = _find_clean_gaps([(nd.y0, nd.y1) for nd in nodes])
    safe_h_gaps = [g for g in h_gaps_all if not _horizontal_cut_severs_multicolumn_flow(nodes, g, v_min_gap=v_min_gap, median_h=median_h)]
    v_gaps_all = _find_clean_gaps([(nd.x0, nd.x1) for nd in nodes])
    v_gaps = [g for g in v_gaps_all if g[0] >= v_min_gap]

    best_h = max(safe_h_gaps, key=lambda g: (g[0], -g[1])) if safe_h_gaps else None
    best_v = max(v_gaps, key=lambda g: (g[0], -g[1])) if v_gaps else None

    if best_h is None and best_v is None:
        return None

    chosen_axis: str
    if best_h is not None and best_v is None:
        chosen_axis = "h"
    elif best_v is not None and best_h is None:
        chosen_axis = "v"
    else:
        assert_h = best_h
        assert_v = best_v
        if assert_h is None or assert_v is None:
            return None
        h_gap = assert_h[0]
        v_gap, v_start, v_end = assert_v
        v_mid = (v_start + v_end) / 2.0
        left_nodes = [nd for nd in nodes if nd.x1 <= v_mid]
        right_nodes = [nd for nd in nodes if nd.x0 >= v_mid]
        if left_nodes and right_nodes:
            left_w = max(nd.x1 for nd in left_nodes) - min(nd.x0 for nd in left_nodes)
            right_w = max(nd.x1 for nd in right_nodes) - min(nd.x0 for nd in right_nodes)
            min_col_w = min(left_w, right_w)
            multi_band = _count_vertical_bands(left_nodes) >= 2 or _count_vertical_bands(right_nodes) >= 2
            is_genuine_multicolumn = multi_band and min_col_w >= _MIN_MULTICOLUMN_WIDTH and v_gap <= min_col_w
            ref_h = min(median_h, 60.0)
            is_major_h_break = h_gap >= max(60.0, 1.8 * ref_h) and h_gap >= v_gap
            chosen_axis = "v" if (is_genuine_multicolumn and not is_major_h_break) else "h"
        else:
            chosen_axis = "h"

    if chosen_axis == "h" and best_h is not None:
        _, h_start, h_end = best_h
        cut_y = (h_start + h_end) / 2.0
        top_part: list[_NormNode] = []
        bot_part: list[_NormNode] = []
        for nd in nodes:
            if h_end > h_start:
                if nd.y1 <= h_start:
                    top_part.append(nd)
                elif nd.y0 >= h_end:
                    bot_part.append(nd)
            elif nd.y1 <= cut_y and not (nd.y0 == cut_y and nd.y1 == cut_y):
                top_part.append(nd)
            elif nd.y0 >= cut_y:
                bot_part.append(nd)
        if top_part and bot_part and (len(top_part) + len(bot_part) == len(nodes)):
            return ("h", [top_part, bot_part])
    if chosen_axis == "v" and best_v is not None:
        _, v_start, v_end = best_v
        left_part = [nd for nd in nodes if nd.x1 <= v_start]
        right_part = [nd for nd in nodes if nd.x0 >= v_end]
        if left_part and right_part and (len(left_part) + len(right_part) == len(nodes)):
            return ("v", [left_part, right_part])
    return None


def _tarjan_scc(n: int, adj: list[list[int]]) -> list[list[int]]:
    """对 ``0..n-1`` 有向图执行确定性 Tarjan 强连通分量分解。"""
    index_counter = 0
    indices = [-1] * n
    lowlink = [0] * n
    on_stack = [False] * n
    stack: list[int] = []
    sccs: list[list[int]] = []

    for start in range(n):
        if indices[start] != -1:
            continue
        call_stack: list[tuple[int, int]] = [(start, 0)]
        indices[start] = lowlink[start] = index_counter
        index_counter += 1
        stack.append(start)
        on_stack[start] = True

        while call_stack:
            u, edge_idx = call_stack[-1]
            neighbors = adj[u]
            if edge_idx < len(neighbors):
                call_stack[-1] = (u, edge_idx + 1)
                v = neighbors[edge_idx]
                if indices[v] == -1:
                    indices[v] = lowlink[v] = index_counter
                    index_counter += 1
                    stack.append(v)
                    on_stack[v] = True
                    call_stack.append((v, 0))
                elif on_stack[v] and indices[v] < lowlink[u]:
                    lowlink[u] = indices[v]
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    if lowlink[u] < lowlink[parent]:
                        lowlink[parent] = lowlink[u]
                if lowlink[u] == indices[u]:
                    comp: list[int] = []
                    while True:
                        member = stack.pop()
                        on_stack[member] = False
                        comp.append(member)
                        if member == u:
                            break
                    comp.sort()
                    sccs.append(comp)
    return sccs


def _kahn_toposort(
    subset: Sequence[int],
    edges: dict[int, set[int]],
    node_keys: Sequence[tuple[object, ...]],
) -> list[int] | None:
    """在子集上执行最小堆 Kahn 拓扑排序（按键破平）；存在环时返回 ``None``。"""
    sub_set = set(subset)
    indeg: dict[int, int] = dict.fromkeys(subset, 0)
    local_adj: dict[int, list[int]] = {u: [] for u in subset}
    for u in subset:
        for v in edges.get(u, ()):
            if v in sub_set and v != u:
                local_adj[u].append(v)
                indeg[v] += 1

    heap: list[tuple[tuple[object, ...], int]] = [(node_keys[u], u) for u in subset if indeg[u] == 0]
    heapq.heapify(heap)
    result: list[int] = []
    while heap:
        _, u = heapq.heappop(heap)
        result.append(u)
        for v in local_adj[u]:
            indeg[v] -= 1
            if indeg[v] == 0:
                heapq.heappush(heap, (node_keys[v], v))
    return result if len(result) == len(subset) else None


def _solve_scc_exact(
    comp: list[int],
    hard_adj: dict[int, set[int]],
    soft_weights: dict[tuple[int, int], float],
    band_keys: Sequence[tuple[object, ...]],
) -> tuple[list[int], int] | None:
    """对规模 ``<= 7`` 的非平凡 SCC 枚举硬边合法拓扑扩展，精确求解最小软边违约序。"""
    comp_set = set(comp)
    m = len(comp)
    hard_preds: dict[int, set[int]] = {u: set() for u in comp}
    for u in comp:
        for v in hard_adj.get(u, ()):
            if v in comp_set and v != u:
                hard_preds[v].add(u)

    local_soft = [(u, v, w) for (u, v), w in soft_weights.items() if u in comp_set and v in comp_set and u != v]
    ordered_comp = sorted(comp, key=lambda u: band_keys[u])
    best_order: list[int] | None = None
    best_cost: float = float("inf")
    best_violated: int = 0
    best_key_seq: tuple[tuple[object, ...], ...] = ()

    placed: list[int] = []
    placed_set: set[int] = set()

    def _backtrack(cur_cost: float, cur_violated: int) -> None:
        nonlocal best_order, best_cost, best_violated, best_key_seq
        if cur_cost > best_cost + 1e-12:
            return
        if len(placed) == m:
            key_seq = tuple(band_keys[u] for u in placed)
            if best_order is None or cur_cost < best_cost - 1e-12 or (abs(cur_cost - best_cost) <= 1e-12 and key_seq < best_key_seq):
                best_order = list(placed)
                best_cost = cur_cost
                best_violated = cur_violated
                best_key_seq = key_seq
            return

        for cand in ordered_comp:
            if cand in placed_set:
                continue
            if not hard_preds[cand].issubset(placed_set):
                continue
            # 放置 cand 时，所有尚未放置的节点 u 到 cand 的软边 (u -> cand) 被违约
            add_cost = 0.0
            add_violated = 0
            for u, v, w in local_soft:
                if v == cand and u not in placed_set:
                    add_cost += w
                    add_violated += 1
            placed.append(cand)
            placed_set.add(cand)
            _backtrack(cur_cost + add_cost, cur_violated + add_violated)
            placed_set.remove(cand)
            placed.pop()

    _backtrack(0.0, 0)
    if best_order is None:
        return None
    return best_order, best_violated


def _solve_scc_greedy(
    comp: list[int],
    hard_adj: dict[int, set[int]],
    soft_weights: dict[tuple[int, int], float],
    band_keys: Sequence[tuple[object, ...]],
    nodes: Sequence[_NormNode],
) -> tuple[list[int], int] | None:
    """对规模 ``> 7`` 的非平凡 SCC 确定性逐条剥离最弱软边直至无环，再按最小堆 Kahn 输出。"""
    comp_set = set(comp)
    if _kahn_toposort(comp, hard_adj, band_keys) is None:
        return None

    active_edges: dict[int, set[int]] = {u: {v for v in hard_adj.get(u, ()) if v in comp_set and v != u} for u in comp}
    removable_soft: list[tuple[float, tuple[int, int, int, int, str, bool, str], tuple[int, int, int, int, str, bool, str], int, int]] = []
    for (u, v), w in soft_weights.items():
        if u in comp_set and v in comp_set and u != v and v not in active_edges[u]:
            active_edges[u].add(v)
            removable_soft.append((w, nodes[u].canon_key, nodes[v].canon_key, u, v))

    removable_soft.sort()
    broken = 0
    for _, _, _, u, v in removable_soft:
        order = _kahn_toposort(comp, active_edges, band_keys)
        if order is not None:
            return order, broken
        active_edges[u].discard(v)
        broken += 1

    final_order = _kahn_toposort(comp, active_edges, band_keys)
    if final_order is None:
        return None
    return final_order, broken


def _solve_non_guillotine_dag(nodes: list[_NormNode], diag: _MutableDiag) -> list[_NormNode]:
    """对不可 XY-Cut 切分的非 Guillotine 子图构造硬/软偏序图，经 Tarjan SCC 确定性消环输出。"""
    n = len(nodes)
    if n <= 1:
        return list(nodes)

    diag.dag_subproblems += 1
    band_keys = _compute_visual_band_keys(nodes)
    region_w = max(1, max(nd.x1 for nd in nodes) - min(nd.x0 for nd in nodes))

    hard_adj: dict[int, set[int]] = {i: set() for i in range(n)}
    soft_weights: dict[tuple[int, int], float] = {}

    # 1. 构造硬边 E_hard：垂直正上方（水平重叠 >= 25%）或跨栏宽标题位于下方各栏上方
    for i in range(n):
        a = nodes[i]
        a_wide_heading = a.orig.kind == "heading" and a.w >= _WIDE_HEADING_RATIO * region_w
        for j in range(n):
            if i == j:
                continue
            b = nodes[j]
            eps_y = max(4, round(0.15 * min(a.h, b.h)))
            if a.y1 > b.y0 + eps_y:
                continue
            x_ov = max(0, min(a.x1, b.x1) - max(a.x0, b.x0))
            min_w = max(1, min(a.w, b.w))
            if (x_ov / min_w) >= _HARD_X_OVERLAP_RATIO or a_wide_heading:
                hard_adj[i].add(j)

    # 2. 构造软边 E_soft：左栏优先于右栏（无垂直覆盖硬冲突且存在空白河道或纵向重叠）
    for i in range(n):
        a = nodes[i]
        for j in range(n):
            if i == j or j in hard_adj[i] or i in hard_adj[j]:
                continue
            b = nodes[j]
            if a.x1 <= b.x0 + 4:
                gutter_w = max(0.0, float(b.x0 - a.x1))
                y_ov = max(0.0, float(min(a.y1, b.y1) - max(a.y0, b.y0)))
                min_h = max(1.0, float(min(a.h, b.h)))
                if y_ov > 0.0:
                    weight = 2.0 + 3.0 * (y_ov / min_h) + min(2.0, gutter_w / 50.0)
                    soft_weights[(i, j)] = weight
                elif a.y1 <= b.y0:
                    weight = 1.5 + min(1.5, gutter_w / 50.0)
                    soft_weights[(i, j)] = weight
                elif gutter_w >= _MIN_VERTICAL_GUTTER:
                    weight = 0.6 + min(1.0, gutter_w / 80.0)
                    soft_weights[(i, j)] = weight

    # 3. 合成有向图 G = (V, E_hard ∪ E_soft) 并执行 Tarjan SCC 分解
    combined_adj: list[list[int]] = [sorted(hard_adj[i] | {v for (u, v) in soft_weights if u == i}) for i in range(n)]
    sccs = _tarjan_scc(n, combined_adj)

    # 无环快路径：所有 SCC 大小为 1
    if all(len(comp) == 1 for comp in sccs):
        combined_sets = {i: set(combined_adj[i]) for i in range(n)}
        topo = _kahn_toposort(list(range(n)), combined_sets, band_keys)
        if topo is not None:
            return [nodes[idx] for idx in topo]

    # 4. 构造 SCC 缩点 DAG（保证无环）并逐个确定性求解非平凡 SCC 内部顺序
    node_to_scc: list[int] = [0] * n
    for scc_idx, comp in enumerate(sccs):
        for u in comp:
            node_to_scc[u] = scc_idx

    num_scc = len(sccs)
    cond_adj: dict[int, set[int]] = {s: set() for s in range(num_scc)}
    for u in range(n):
        su = node_to_scc[u]
        for v in combined_adj[u]:
            sv = node_to_scc[v]
            if su != sv:
                cond_adj[su].add(sv)

    scc_keys: list[tuple[object, ...]] = [min(band_keys[u] for u in comp) for comp in sccs]
    scc_order = _kahn_toposort(list(range(num_scc)), cond_adj, scc_keys)
    if scc_order is None:
        scc_order = sorted(range(num_scc), key=lambda s: scc_keys[s])

    final_indices: list[int] = []
    for scc_idx in scc_order:
        comp = sccs[scc_idx]
        if len(comp) == 1:
            final_indices.append(comp[0])
            continue
        diag.scc_conflicts += 1
        solved: tuple[list[int], int] | None
        if len(comp) <= _EXACT_SCC_LIMIT:
            solved = _solve_scc_exact(comp, hard_adj, soft_weights, band_keys)
        else:
            solved = _solve_scc_greedy(comp, hard_adj, soft_weights, band_keys, nodes)

        if solved is None:
            diag.hard_cycle_fallback = True
            final_indices.extend(sorted(comp, key=lambda u: band_keys[u]))
        else:
            comp_order, broken = solved
            diag.soft_edges_broken += broken
            final_indices.extend(comp_order)

    return [nodes[idx] for idx in final_indices]


def _recursive_order(nodes: list[_NormNode], diag: _MutableDiag) -> list[_NormNode]:
    """优先递归执行清晰空白 XY-Cut；不可切分时转入非 Guillotine DAG + Tarjan SCC 求解。"""
    if len(nodes) <= 1:
        return list(nodes)

    split = _select_xy_cut(nodes)
    if split is not None:
        _, parts = split
        diag.xy_cut_splits += 1
        ordered: list[_NormNode] = []
        for part in parts:
            ordered.extend(_recursive_order(part, diag))
        return ordered

    return _solve_non_guillotine_dag(nodes, diag)


def sort_blocks_topological_reading_order(
    blocks: Sequence[OrderableBlock],
) -> tuple[list[OrderableBlock], ReadingOrderDiagnostics]:
    """对页面二维区域块执行排列无关的分层 XY-Cut + Tarjan SCC 拓扑阅读序排序。

    Args:
        blocks: 待排序区域块序列（归一化 ``[0, 1000]`` 坐标）。

    Returns:
        ``(ordered_blocks, diagnostics)``，保证元素 100% 守恒、零重复、严格无环与输入排列不变。
    """
    if len(blocks) <= 1:
        return list(blocks), ReadingOrderDiagnostics()

    # 1. 空间规范化预排序，彻底消除输入排列顺序依赖
    norm_nodes = sorted((_normalize_node(blk) for blk in blocks), key=lambda nd: nd.canon_key)
    diag = _MutableDiag()
    ordered_nodes = _recursive_order(norm_nodes, diag)
    return [nd.orig for nd in ordered_nodes], diag.freeze()


__all__ = [
    "OrderableBlock",
    "ReadingOrderDiagnostics",
    "sort_blocks_topological_reading_order",
]
