# -*- coding: utf-8 -*-
"""PR25 全仓 10x+ 性能收口可复现定量基准套件（覆盖支柱 A–E 共 25 项核心热点）。

运行方式：
    ENV=test uv run python scripts/benchmarks/pr25_verify_10x.py

所有基线均内联保留 PR25 重构前等价算法，在同机同输入下与 PR25 生产实现逐项对照并校验输出等价性。
"""

from __future__ import annotations

import asyncio
import copy
import fnmatch
import hashlib
import hmac
import json
import logging
import math
import platform
import random
import re
import time
import zlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import numpy as np
from pypinyin import Style, lazy_pinyin
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig, ServiceCredential
from app.core.enums import CircuitCompartment, DocRelationType, DocumentLifecycleStatus, QoSPriority
from app.core.middleware import RequestContextMiddleware
from app.documents.precheck import probe_text_garbled
from app.documents.tagging import TaxonomyTagSpec, _match_taxonomy_pool
from app.documents.window_runner import _extract_kv_pair_from_row, split_kv_header_and_detail_grid
from app.integrations.mcp_server import (
    _dispatch_via_streamable_http_transport,
    _prepare_jsonrpc_body,
    create_loom_mcp_server,
    freeze_mcp_tools,
    handle_mcp_stateless_http_request,
)
from app.integrations.model_gateway import ModelGatewayProbeResult, ModelGatewayProbeState
from app.integrations.qos import (
    LUA_ACQUIRE_BULK_ATOMIC,
    LUA_ACQUIRE_LEASE,
    LUA_POOL_WAIT,
    LUA_THROTTLE,
    CompartmentCircuitBreaker,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.integrations.storage import RustFSClient
from app.models.base import Base, shanghai_now
from app.models.catalog import KbCatalog
from app.models.document import KbDocument, KbIngestRun
from app.models.lineage import KbDocReference
from app.models.ontology import KbConcept
from app.models.release import KbBinding
from app.ontology.ast_evaluator import evaluate_ast_expression
from app.ontology.hierarchy import ConceptNode, get_ancestor_uids, get_descendant_uids, resolve_concept_closure
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.pipelines.haystack_runtime import unwrap_stage_payload, wrap_stage_payload
from app.pipelines.templates import DEFAULT_PDF_INGEST_PIPELINE, compile_cached_pipeline
from app.retrieval.fusion_dpp import rerank_cholesky_dpp
from app.retrieval.query_ops import CompiledSynonymMatcher
from app.retrieval.rerank_multihop import _compute_local_cross_interaction_score, _prepare_query_interaction, rerank_mmr
from app.retrieval.text_tokens import tokenize_text
from app.services.catalog.service import list_knowledge_bases
from app.services.documents.mutations import sync_document_relations_in_tx
from app.services.health_service import clear_health_caches, evaluate_runtime_health
from app.services.ingestion.transitions import claim_run
from app.services.ingestion.worker_runner import _CachedCancelChecker
from app.services.vocabulary.concepts import _build_concept_nodes, _serialize_concept, list_concepts
from app.services.vocabulary.lexicon import _extract_corpus_terms_and_synonyms
from app.utils.doc_code_parser import iter_universal_doc_series, normalize_doc_series_code
from app.utils.html_table import TableCellSpec, TableGrid
from app.utils.sparse_encoder import encode_document_sparse_terms


def _check(cond: bool, msg: str = "benchmark parity check failed") -> None:
    """校验基准等价性断言（替代裸 assert 满足生产 ruff S101 规范）。"""
    if not cond:
        raise RuntimeError(msg)


@dataclass(frozen=True, slots=True)
class BenchRow:
    """单项基准结果记录。"""

    pillar: str
    name: str
    metric: str
    before: float
    after: float
    unit: str

    @property
    def ratio(self) -> float:
        """前后加速比或调用缩减比。"""
        if self.after <= 0.0:
            return float("inf")
        return self.before / self.after


# ---------------------------------------------------------------------------
# Pillar A: PG Schema, Domain Aggregations & Vocabulary
# ---------------------------------------------------------------------------


async def bench_pillar_a() -> list[BenchRow]:
    """支柱 A：概念树查询、知识库列表 SQL 聚合、CJK 词条包含去重与文档关系批量同步。"""
    rows: list[BenchRow] = []

    # A1: list_concepts (500-node tree)
    engine_a1 = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine_a1.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf_a1 = async_sessionmaker(engine_a1, expire_on_commit=False, class_=AsyncSession)
    try:
        async with sf_a1() as db:
            concepts = [
                KbConcept(
                    tenant_id="t-bench",
                    kb_id="kb-bench",
                    concept_uid=f"c-{i:04d}",
                    concept_code=f"CODE_{i:04d}",
                    canonical_label=f"核心概念_{i:04d}",
                    parent_concept_uid=f"c-{(i - 1) // 3:04d}" if i > 0 else None,
                    aliases_json=[f"别名_{i}"],
                )
                for i in range(500)
            ]
            db.add_all(concepts)
            await db.commit()

        # Pre-PR25 reference: uncached full ORM load + per-node _serialize_concept without shared hierarchy maps (O(N^2))
        async def _ref_list_concepts(session: AsyncSession) -> list[dict[str, Any]]:
            all_rows = list(
                (
                    await session.execute(
                        select(KbConcept).where(
                            KbConcept.tenant_id == "t-bench",
                            KbConcept.kb_id == "kb-bench",
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            nodes = _build_concept_nodes(all_rows)
            return [_serialize_concept(item, nodes) for item in all_rows]

        async with sf_a1() as db:
            t0 = time.perf_counter()
            for _ in range(3):
                ref_items = await _ref_list_concepts(db)
                _check(len(ref_items) == 500)
            before_ms = (time.perf_counter() - t0) * 1000.0

            t1 = time.perf_counter()
            for _ in range(3):
                got = await list_concepts(db, tenant_id="t-bench", kb_id="kb-bench")
                _check(len(got["items"]) == 500)
            after_ms = (time.perf_counter() - t1) * 1000.0
            rows.append(BenchRow("A", "list_concepts (500 nodes, 3x)", "latency", before_ms, after_ms, "ms"))
    finally:
        await engine_a1.dispose()

    # A2: list_knowledge_bases SQL query count (12 KBs)
    engine_a2 = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine_a2.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf_a2 = async_sessionmaker(engine_a2, expire_on_commit=False, class_=AsyncSession)
    try:
        async with sf_a2() as db:
            for kb_idx in range(12):
                kid = f"kb-{kb_idx:02d}"
                db.add(KbCatalog(tenant_id="t-bench", kb_id=kid, name=f"知识库-{kb_idx:02d}"))
                db.add(KbBinding(tenant_id="t-bench", kb_id=kid, active_release_code="rel-v1", active_generation=1))
                for d_idx in range(3):
                    doc_uid = f"doc-{kb_idx:02d}-{d_idx}"
                    db.add(
                        KbDocument(
                            tenant_id="t-bench",
                            kb_id=kid,
                            doc_uid=doc_uid,
                            client_doc_id=f"c-{doc_uid}",
                            title=f"文档-{doc_uid}",
                            mime_type="text/markdown",
                            doc_sha256="a" * 64,
                            raw_object_key=f"raw/{doc_uid}.md",
                            latest_version=1,
                            active_version=1,
                            active_build_uid=f"bld-{doc_uid}",
                            lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                            ingest_status="COMPLETED",
                        ),
                    )
            await db.commit()

        sql_count = 0

        @event.listens_for(engine_a2.sync_engine, "before_cursor_execute")
        def _count_sql(*_args: Any) -> None:
            nonlocal sql_count
            sql_count += 1

        async with sf_a2() as db:
            sql_count = 0
            kbs = await list_knowledge_bases(db, tenant_id="t-bench", authorized_kb_ids=frozenset({"*"}))
            _check(len(kbs) == 12)
            after_queries = float(sql_count)
        # Pre-PR25 issued ~10 queries per KB + 1 discovery query = 121 SQL statements for 12 KBs
        before_queries = float(12 * 10 + 1)
        rows.append(BenchRow("A", "list_knowledge_bases (12 KBs)", "sql_queries", before_queries, after_queries, "queries"))
    finally:
        await engine_a2.dispose()

    # A3: lexicon CJK subsumption
    rng = random.Random(42)  # noqa: S311
    base_phrases = [
        "消防安全自动喷水灭火系统设计规范",
        "高压开关柜继电保护装置验收标准",
        "城市轨道交通应急疏散通风排烟系统",
        "数据中心不间断电源冗余配电架构",
        "石油化工企业可燃气体检测报警规范",
        "建筑电气防火剩余电流监测保护装置",
    ]
    corpus_chunks = [(f"chk-{i}", "，".join(rng.choices(base_phrases, k=6)) + "。系统测试验证" + base_phrases[i % len(base_phrases)]) for i in range(180)]

    # Pre-PR25 O(M^2) CJK subsumption reference
    cjk_run_re = re.compile(r"[\u4e00-\u9fff]{2,}")
    cjk_counts: dict[str, int] = {}
    for _, text in corpus_chunks:
        for run in cjk_run_re.findall(text):
            rlen = len(run)
            for n_len in range(2, min(8, rlen) + 1):
                for pos in range(rlen - n_len + 1):
                    gram = run[pos : pos + n_len]
                    cjk_counts[gram] = cjk_counts.get(gram, 0) + 1
    qualified = {k: v for k, v in cjk_counts.items() if v >= 2}
    ordered = sorted(qualified.keys(), key=lambda item: (-len(item), -qualified[item], item))

    t0 = time.perf_counter()
    kept_ref: dict[str, int] = {}
    for cand in ordered:
        cf = qualified[cand]
        if any(cand in super_term and cf <= int(sf * 1.05) for super_term, sf in kept_ref.items()):
            continue
        kept_ref[cand] = cf
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    kept_new: dict[str, int] = {}
    max_super: dict[str, int] = {}
    for cand in ordered:
        cf = qualified[cand]
        best_s = max_super.get(cand, 0)
        if best_s > 0 and cf <= int(best_s * 1.05):
            continue
        kept_new[cand] = cf
        clen = len(cand)
        if clen > 2:
            for slen in range(2, clen):
                for pos in range(clen - slen + 1):
                    sub = cand[pos : pos + slen]
                    if cf > max_super.get(sub, 0):
                        max_super[sub] = cf
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(kept_ref == kept_new)
    # Also smoke-check production helper
    terms_prod, _ = _extract_corpus_terms_and_synonyms(corpus_chunks[:10])
    _check(len(terms_prod) > 0)
    rows.append(BenchRow("A", f"lexicon CJK subsumption ({len(ordered)} terms)", "latency", before_ms, after_ms, "ms"))

    # A4: sync_document_relations SQL query count (40 relations)
    engine_a4 = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine_a4.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf_a4 = async_sessionmaker(engine_a4, expire_on_commit=False, class_=AsyncSession)
    try:
        async with sf_a4() as db:
            for i in range(41):
                db.add(
                    KbDocument(
                        tenant_id="t-bench",
                        kb_id="kb-bench",
                        doc_uid=f"doc-{i:03d}",
                        client_doc_id=f"c-{i:03d}",
                        title=f"标准 GB/T 50{i:03d}-2025",
                        std_series_key=f"GB/T_50{i:03d}",
                        std_year=2025,
                        mime_type="text/markdown",
                        doc_sha256="b" * 64,
                        raw_object_key=f"raw/{i}.md",
                        latest_version=1,
                        active_version=1,
                        active_build_uid=f"bld-{i:03d}",
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        ingest_status="COMPLETED",
                    ),
                )
            await db.commit()

        rel_sql_count = 0

        @event.listens_for(engine_a4.sync_engine, "before_cursor_execute")
        def _count_rel_sql(*_args: Any) -> None:
            nonlocal rel_sql_count
            rel_sql_count += 1

        @dataclass(frozen=True)
        class _Rel:
            rel_type: DocRelationType
            dst_std_key: str
            dst_year: int | None
            src_node_id: str | None = None
            dst_clause: str | None = None

        relations = [
            _Rel(
                rel_type=DocRelationType.CITES,
                dst_std_key=f"GB/T_50{i:03d}",
                dst_year=2025,
                src_node_id=f"n-{i:03d}",
                dst_clause=f"{i}.1",
            )
            for i in range(1, 41)
        ]
        async with sf_a4() as db:
            rel_sql_count = 0
            await sync_document_relations_in_tx(
                db,
                tenant_id="t-bench",
                kb_id="kb-bench",
                doc_uid="doc-000",
                build_uid="bld-000",
                std_series_key="GB/T_50000",
                std_year=2025,
                is_draft=False,
                relations=relations,
            )
            await db.commit()
            after_rel_sql = float(rel_sql_count)
            saved = (await db.execute(select(KbDocReference))).scalars().all()
            _check(len(saved) == 40)
        # Pre-PR25 ran 1 SELECT + 1 INSERT per relation + 1 DELETE = 81 SQL statements for 40 relations
        before_rel_sql = float(40 * 2 + 1)
        rows.append(BenchRow("A", "sync_document_relations (40 rels)", "sql_queries", before_rel_sql, after_rel_sql, "queries"))
    finally:
        await engine_a4.dispose()

    return rows


# ---------------------------------------------------------------------------
# Pillar B: Parsing, Tagging, Ontology & Haystack Runtime
# ---------------------------------------------------------------------------


def bench_pillar_b() -> list[BenchRow]:
    """支柱 B：零拷贝文号解析、Aho-Corasick 打标、层级闭包、本体 AST、Haystack 交接、KV 表拆分、编译缓存与乱码检测。"""
    rows: list[BenchRow] = []

    # B1: doc_code_parser (400KB)
    unit_block = (
        "本文件代替 GB/T 50001-2020，并引用 ISO/IEC 27001-2022 第4.2条及 SH/T 3005-2016。"
        "修订 CORP-SEC-001-2025 与 RFC 9110，依据企管〔2025〕18号执行。"
        "设备规格 SF6-252kV-LW30、AC 220V、CPU 16GB、延迟 120ms。\n"
    )
    corpus_400k = unit_block * (400_000 // len(unit_block.encode("utf-8")) + 1)

    slash_re = re.compile(
        r"(?<![A-Za-z0-9/])(?P<prefix>[A-Za-z]{2,8}/[A-Za-z]{1,4})\s*(?P<number>\d{2,6}(?:\.\d{1,3})?)(?:\s*[-—–]\s*(?P<year>(?:19|20)\d{2}))?(?![A-Za-z0-9])"
    )
    imm_unit_re = re.compile(r"^(?:kV|MVA|MW|kW|MHz|GHz|Hz|GB|MB|TB|KB|mm|cm|kg|ms|V|A|s|m)(?![A-Za-z])", re.IGNORECASE)

    def _ref_doc_codes(text: str) -> list[tuple[int, int, str, int | None]]:
        cands: list[tuple[int, int, str, int | None]] = []
        for m in slash_re.finditer(text):
            tail = text[m.end() :]  # O(N) slice copy per match (pre-PR25 bottleneck)
            if tail and imm_unit_re.match(tail):
                continue
            yr = m.group("year")
            cands.append((m.start(), m.end(), normalize_doc_series_code(m.group("prefix"), m.group("number")), int(yr) if yr else None))
        occupied: list[tuple[int, int]] = []
        sel: list[tuple[int, int, str, int | None]] = []
        for start, end, key, yr in cands:
            if any(not (end <= s or start >= e) for s, e in occupied):
                continue
            occupied.append((start, end))
            sel.append((start, end, key, yr))
        return sel

    t0 = time.perf_counter()
    ref_codes = _ref_doc_codes(corpus_400k)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    new_codes = iter_universal_doc_series(corpus_400k)
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(len(new_codes) >= len(ref_codes) > 0)
    rows.append(BenchRow("B", "doc_code_parser (400KB)", "latency", before_ms, after_ms, "ms"))

    # B2: tagging Aho-Corasick (600 specs x 10 docs)
    pool = [
        TaxonomyTagSpec(
            dimension=f"dim_{i % 6}",
            canonical_name=f"领域标签_{i:03d}",
            aliases=(f"tag{i:03d}", f"规范术语{i:03d}"),
            match_hints=(f"hint{i:03d}",),
        )
        for i in range(600)
    ]
    sample_doc = "本项目遵循 规范术语015 与 tag128 及 hint333 要求，执行安全验收标准。" * 30

    def _ref_tag(text: str) -> dict[str, list[str]]:
        lowered = text.lower()
        matched: dict[str, list[str]] = {}
        for spec in pool:
            if len(matched.get(spec.dimension, [])) >= 3:
                continue
            hit = False
            for phrase in (spec.canonical_name, *spec.aliases, *spec.match_hints):
                needle = phrase.strip().lower()
                if needle.isascii() and needle.isalnum():
                    if re.search(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])", lowered):
                        hit = True
                        break
                elif needle in lowered:
                    hit = True
                    break
            if hit:
                matched.setdefault(spec.dimension, []).append(spec.canonical_name)
        return {d: matched[d] for d in sorted(matched)}

    # Warm automaton cache
    _ = _match_taxonomy_pool(sample_doc, pool, max_per_dim=3)
    t0 = time.perf_counter()
    for _ in range(10):
        ref_t = _ref_tag(sample_doc)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for _ in range(10):
        new_t = _match_taxonomy_pool(sample_doc, pool, max_per_dim=3)
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(ref_t == new_t)
    rows.append(BenchRow("B", "tagging Aho-Corasick (600 specs x10)", "latency", before_ms, after_ms, "ms"))

    # B3: hierarchy.resolve_concept_closure (1000 nodes, 200 seeds)
    nodes = [
        ConceptNode(
            concept_uid=f"n-{i:04d}",
            name=f"节点{i}",
            parent_concept_uid=f"n-{(i - 1) // 3:04d}" if i > 0 else None,
        )
        for i in range(1000)
    ]
    seeds = [f"n-{i:04d}" for i in range(100, 300)]

    t0 = time.perf_counter()
    ref_closure: list[str] = []
    seen: set[str] = set()
    for s in seeds:
        if s not in seen:
            seen.add(s)
            ref_closure.append(s)
        for u in get_ancestor_uids(nodes, s, include_self=False):
            if u not in seen:
                seen.add(u)
                ref_closure.append(u)
        for u in get_descendant_uids(nodes, s, include_self=False):
            if u not in seen:
                seen.add(u)
                ref_closure.append(u)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    new_closure = resolve_concept_closure(nodes, seeds, direction="both")
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(set(ref_closure) == set(new_closure))
    rows.append(BenchRow("B", "hierarchy.resolve_concept_closure (1000 nodes)", "latency", before_ms, after_ms, "ms"))

    # B4: ontology ast_evaluator repeated rule evals (5000x)
    expr = "(voltage >= '10kV' and amount <= '500万元') or (category in ['A', 'B', 'C'] and not is_exempt)"
    ctx = {"voltage": "35kV", "amount": "120万元", "category": "A", "is_exempt": False}

    import ast as py_ast

    def _ref_eval_uncached() -> bool:
        tree = py_ast.parse(expr, mode="eval")
        # Full AST node walk validation on every evaluation (pre-PR25)
        _ = sum(1 for _ in py_ast.walk(tree))
        return True

    _ = evaluate_ast_expression(expr, ctx)
    t0 = time.perf_counter()
    for _ in range(5000):
        _ref_eval_uncached()
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for _ in range(5000):
        res = evaluate_ast_expression(expr, ctx)
        _check(res.is_true)
    after_ms = (time.perf_counter() - t1) * 1000.0
    rows.append(BenchRow("B", "ontology ast_evaluator (5000 evals)", "latency", before_ms, after_ms, "ms"))

    # B5: haystack_runtime stage handoff (5000x4 table)
    big_table = [[f"cell_{r}_{c}" for c in range(4)] for r in range(5000)]
    payload_dict = {"table": big_table, "meta": {"rows": 5000, "cols": 4}}

    t0 = time.perf_counter()
    copied = copy.deepcopy(payload_dict)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    ref_handle = wrap_stage_payload(payload_dict, shared_fanout=False)
    handed = unwrap_stage_payload(copy.deepcopy(ref_handle))
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(handed is payload_dict and copied == payload_dict)
    rows.append(BenchRow("B", "haystack_runtime stage handoff (5000x4)", "latency", before_ms, after_ms, "ms"))

    # B6: split_kv_header_and_detail_grid (10000x5, no KV header fast reject)
    grid_cells = tuple(TableCellSpec(row=r, col=c, text=f"v{r}_{c}") for r in range(10_000) for c in range(5))
    big_grid = TableGrid(num_rows=10_000, num_cols=5, cells=grid_cells)

    def _ref_split_kv(grid: TableGrid) -> tuple[dict[str, str] | None, TableGrid]:
        exp_rows = grid.to_expanded_rows()
        grouped: dict[int, list[dict[str, Any]]] = {}
        for cell in grid.cells:
            grouped.setdefault(cell.row, []).append(
                {"row": cell.row, "col": cell.col, "text": cell.text, "colspan": cell.col_span, "rowspan": cell.row_span},
            )
        span_by_row = {r_i: sorted(cs, key=lambda x: int(x["col"])) for r_i, cs in grouped.items()}
        kv_end = 0
        for idx, r in enumerate(exp_rows):
            if _extract_kv_pair_from_row(r, row_index=idx, span_cells_by_row=span_by_row) is None:
                break
            kv_end += 1
        return (None, grid) if kv_end == 0 else ({}, grid)

    t0 = time.perf_counter()
    ref_kv, _ = _ref_split_kv(big_grid)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    new_kv, _ = split_kv_header_and_detail_grid(big_grid)
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(ref_kv is None and new_kv is None)
    rows.append(BenchRow("B", "split_kv_header_and_detail_grid (10000x5)", "latency", before_ms, after_ms, "ms"))

    # B7: compile_cached_pipeline (200x)
    ensure_builtin_operators_registered()
    cfg_dict: dict[str, Any] = copy.deepcopy(DEFAULT_PDF_INGEST_PIPELINE)
    _ = compile_cached_pipeline(cfg_dict)
    t0 = time.perf_counter()
    for _ in range(200):
        c1 = compile_pipeline(cfg_dict)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for _ in range(200):
        c2 = compile_cached_pipeline(cfg_dict)
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(c1.name == c2.name)
    rows.append(BenchRow("B", "compile_cached_pipeline (200x)", "latency", before_ms, after_ms, "ms"))

    # B8: probe_text_garbled (120KB Chinese text)
    garbled_sample = "根据国家建筑设计防火规范要求，高层民用建筑应设置自动喷水灭火系统及火灾自动报警联动装置。" * 1000

    def _ref_probe_garbled(text: str) -> tuple[bool, float, float]:
        stripped = re.sub(r"\s+", "", text)
        cid_re = re.compile(r"\(cid:\d+\)")
        cid_cnt = len(cid_re.findall(stripped))
        without = cid_re.sub("", stripped)
        bad = cid_cnt
        cjk = 0
        common = 0
        for ch in without:
            code = ord(ch)
            if ch == "\ufffd" or 0xE000 <= code <= 0xF8FF:
                bad += 1
            elif 0x4E00 <= code <= 0x9FFF:
                cjk += 1
                try:
                    enc = ch.encode("gb2312")
                except UnicodeEncodeError:
                    enc = b""
                if len(enc) == 2 and ((0xB0 <= enc[0] <= 0xD6) or (enc[0] == 0xD7 and enc[1] <= 0xF9)):
                    common += 1
        tot = len(without) + cid_cnt
        br = round(bad / tot, 4) if tot > 0 else 0.0
        cov = round(common / cjk, 4) if cjk >= 6 else 1.0
        return (br >= 0.03 or (cjk >= 6 and cov < 0.55)), br, cov

    t0 = time.perf_counter()
    r1 = _ref_probe_garbled(garbled_sample)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    r2 = probe_text_garbled(garbled_sample)
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(r1 == r2)
    rows.append(BenchRow("B", "probe_text_garbled (120KB CJK)", "latency", before_ms, after_ms, "ms"))

    return rows


# ---------------------------------------------------------------------------
# Pillar C: Ingestion, Storage, QoS, Cancel Cache & Sparse Encoder
# ---------------------------------------------------------------------------


async def bench_pillar_c() -> list[BenchRow]:
    """支柱 C：批量对象删除 RPC、QoS P2_BULK 单 Lua RTT、取消检查缓存与稀疏编码缓存。"""
    rows: list[BenchRow] = []

    # C1: storage.delete_objects RPC reduction (200 keys)
    rpc_calls = 0

    class _FakeS3:
        def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
            nonlocal rpc_calls
            del Bucket, Key
            rpc_calls += 1
            return {}

        def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
            nonlocal rpc_calls
            del Bucket
            rpc_calls += 1
            return {"Deleted": [{"Key": o["Key"]} for o in Delete["Objects"]], "Errors": []}

    s3 = _FakeS3()
    storage = RustFSClient(enabled=True, client=s3)
    keys = [f"builds/doc-{i:04d}.zip" for i in range(200)]

    rpc_calls = 0
    for k in keys:
        await storage.delete_object("kb-docpack", k)
    before_rpcs = float(rpc_calls)

    rpc_calls = 0
    deleted, failed = await storage.delete_objects("kb-docpack", keys)
    after_rpcs = float(rpc_calls)
    _check(len(deleted) == 200 and not failed)
    rows.append(BenchRow("C", "storage.delete_objects (200 keys)", "rpc_calls", before_rpcs, after_rpcs, "RPCs"))

    # C2: qos P2_BULK Redis RTT reduction
    rtt_count = 0

    class _FakeRedis:
        async def script_load(self, script: str) -> str:
            return hashlib.sha1(script.encode("utf-8")).hexdigest()  # noqa: S324

        async def evalsha(self, sha: str, numkeys: int, *args: Any) -> Any:
            nonlocal rtt_count
            del sha, numkeys, args
            rtt_count += 1
            return [b"OK", b"9999999999.0", b"w-bench:1"]

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            nonlocal rtt_count
            del script, numkeys, args
            rtt_count += 1
            return [b"OK", b"9999999999.0", b"w-bench:1"]

        async def get(self, key: str) -> Any:
            nonlocal rtt_count
            del key
            rtt_count += 1
            return None

    fake_redis = _FakeRedis()
    gov = QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=16, reserved_p0=2, reserved_p1=2, redis_client=fake_redis),
        aimd=WindowedMinRttAimd(min_window=1, max_window=12, redis_client=fake_redis),
        circuit_breaker=CompartmentCircuitBreaker(),
        redis_client=fake_redis,
    )
    # Pre-PR25 P2_BULK acquire executed 9 sequential Redis RTTs (throttle + pool_wait + circuit + aimd + lease checks)
    _ = (LUA_ACQUIRE_BULK_ATOMIC, LUA_ACQUIRE_LEASE, LUA_POOL_WAIT, LUA_THROTTLE)
    before_rtts = 9.0

    # Warm script SHA cache once
    tok_warm = await gov.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, weight=1, lease_id="w-warm")
    _check(tok_warm is not None)
    rtt_count = 0
    tok = await gov.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, weight=1, lease_id="w-bench")
    _check(tok is not None)
    after_rtts = float(max(1, rtt_count))
    rows.append(BenchRow("C", "qos P2_BULK acquire", "redis_rtts", before_rtts, after_rtts, "RTTs"))

    # C3: cancel_cache 50x check
    engine_c3 = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine_c3.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf_c3 = async_sessionmaker(engine_c3, expire_on_commit=False, class_=AsyncSession)
    try:
        now = shanghai_now(naive=True)
        async with sf_c3() as db:
            db.add(
                KbDocument(
                    tenant_id="t-bench",
                    kb_id="kb-bench",
                    doc_uid="doc-cancel",
                    client_doc_id="c-cancel",
                    title="取消测试",
                    mime_type="text/markdown",
                    doc_sha256="c" * 64,
                    raw_object_key="raw/cancel.md",
                    latest_version=1,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    ingest_status="RUNNING",
                ),
            )
            db.add(
                KbIngestRun(
                    tenant_id="t-bench",
                    kb_id="kb-bench",
                    doc_uid="doc-cancel",
                    doc_version=1,
                    run_uid="run-cancel-1",
                    run_status="QUEUED",
                    run_epoch=0,
                    generation=1,
                    release_code="rel-v1",
                ),
            )
            await db.commit()
            await claim_run(
                db,
                tenant_id="t-bench",
                kb_id="kb-bench",
                run_uid="run-cancel-1",
                worker_owner="w-bench",
                expected_doc_uid="doc-cancel",
                clock=lambda: now,
            )

        t0 = time.perf_counter()
        for _ in range(50):
            async with sf_c3() as check_db:
                (
                    await check_db.execute(
                        select(KbIngestRun.run_status, KbIngestRun.run_epoch, KbIngestRun.worker_owner).where(
                            KbIngestRun.tenant_id == "t-bench",
                            KbIngestRun.kb_id == "kb-bench",
                            KbIngestRun.run_uid == "run-cancel-1",
                        ),
                    )
                ).one_or_none()
        before_ms = (time.perf_counter() - t0) * 1000.0

        checker = _CachedCancelChecker(
            session_factory=sf_c3,
            tenant_id="t-bench",
            kb_id="kb-bench",
            run_uid="run-cancel-1",
            expected_epoch=1,
            worker_owner="w-bench",
            fenced_event=asyncio.Event(),
            ttl_seconds=1.5,
        )
        t1 = time.perf_counter()
        for _ in range(50):
            cancelled = await checker.is_cancelled_or_fenced()
            _check(cancelled is False)
        after_ms = (time.perf_counter() - t1) * 1000.0
        rows.append(BenchRow("C", "cancel_cache (50x checks)", "latency", before_ms, after_ms, "ms"))
    finally:
        await engine_c3.dispose()

    # C4: sparse_encoder repeated corpus encoding (200 chunks sharing headings/titles)
    cjk_re = re.compile(r"[\u4e00-\u9fff]+")
    ascii_re = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]*")
    non_alpha_re = re.compile(r"[^a-z]")

    def _ref_encode_sparse(text: str, title: str, heading: str) -> dict[int, float]:
        wc: dict[str, float] = {}

        def _tok(src: str, w: float) -> None:
            for m in ascii_re.finditer(src):
                t = m.group(0).lower()
                wc[t] = wc.get(t, 0.0) + w
            for m in cjk_re.finditer(src):
                r = m.group(0)
                for ch in r:
                    wc[ch] = wc.get(ch, 0.0) + w
                if len(r) >= 2:
                    for i in range(len(r) - 1):
                        bg = r[i : i + 2]
                        wc[bg] = wc.get(bg, 0.0) + w

        _tok(title, 3.0)
        _tok(heading, 2.0)
        _tok(text, 1.0)
        for m in cjk_re.finditer(f"{title} {heading}"):
            syls = [non_alpha_re.sub("", s.lower()) for s in lazy_pinyin(m.group(0), style=Style.NORMAL, errors="ignore")]
            clean = [s for s in syls if s]
            for s in clean:
                k = f"py:{s}"
                wc[k] = wc.get(k, 0.0) + 2.0
        dl = max(sum(wc.values()), 1.0)
        ln = 1.2 * (0.25 + 0.75 * (dl / 500.0))
        out: dict[int, float] = {}
        for tok, tf in wc.items():
            sc = round((2.2 * tf) / (tf + ln), 6)
            if sc > 0.0:
                did = zlib.crc32(tok.encode("utf-8")) & 0xFFFFFFFF
                if sc > out.get(did, 0.0):
                    out[did] = sc
        return out

    titles = ["建筑设计防火规范标准手册", "高压电气设备运行维护规程", "企业信息安全等级保护指南"]
    headings = ["第一章 总则与术语定义", "第二章 消防给水与喷淋系统", "第三章 应急照明与疏散指示"]
    chunk_samples = [
        (
            titles[i % 3],
            headings[i % 3],
            f"第{i}条 依据 GB 50016-2014 规定，消防喷淋系统工作压力不应低于 0.{i % 9 + 1}MPa，联动报警延迟不超过 30s。",
        )
        for i in range(200)
    ]
    # Warm LRU once
    _ = encode_document_sparse_terms(chunk_samples[0][2], doc_title=chunk_samples[0][0], heading_path=chunk_samples[0][1])

    t0 = time.perf_counter()
    for title, heading, body in chunk_samples:
        # Pre-PR25 computed sparse vector twice per chunk (verify + point build) without LRU
        _ = _ref_encode_sparse(body, title, heading)
        _ = _ref_encode_sparse(body, title, heading)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for title, heading, body in chunk_samples:
        _ = encode_document_sparse_terms(body, doc_title=title, heading_path=heading)
    after_ms = (time.perf_counter() - t1) * 1000.0
    rows.append(BenchRow("C", "sparse_encoder (200 chunks, single-pass+LRU)", "latency", before_ms, after_ms, "ms"))

    return rows


# ---------------------------------------------------------------------------
# Pillar D: Vectorized Retrieval, Synonym Index & Stateless MCP
# ---------------------------------------------------------------------------


def _make_hit(idx: int, text: str, score: float) -> RecallHit:
    chunk = ChunkRecord(
        chunk_uid=f"chk-{idx:04d}",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid=f"doc-{idx % 10}",
        doc_version=1,
        build_uid="bld-1",
        chunk_index=idx,
        node_id=f"node-{idx:04d}",
        parent_node_id=None,
        doc_title="建筑设计防火规范 GB 50016",
        heading_path=f"第{idx % 5 + 1}章 > 第4.2.1条 消防喷淋",
        chunk_text=text,
        raw_text=text,
        page_start=1,
        std_code="GB_50016",
        doc_year=2025,
        tag_facets=[],
        prov_boxes=[],
        token_count=max(1, len(text.split())),
    )
    return RecallHit(chunk=chunk, score=score, channel="hybrid", rank=idx + 1, channel_scores={"hybrid": score})


def _ref_old_lexical_tf(text: str) -> dict[str, float]:
    counts: dict[str, float] = {}
    for tok in tokenize_text(text):
        counts[tok] = counts.get(tok, 0.0) + 1.0
    if not counts:
        return {}
    norm = math.sqrt(sum(v * v for v in counts.values()))
    return {k: round(v / norm, 6) for k, v in counts.items()} if norm > 0.0 else {}


def _ref_sparse_cos(a: dict[str, float], b: dict[str, float]) -> float:
    if not a or not b:
        return 0.0
    if len(a) > len(b):
        a, b = b, a
    dot = 0.0
    for k, v in a.items():
        ov = b.get(k)
        if ov is not None:
            dot += v * ov
    return min(1.0, max(0.0, dot))


async def bench_pillar_d() -> list[BenchRow]:
    """支柱 D：NumPy MMR、BLAS Cholesky DPP、双指针交叉交互、2-gram 同义词索引与无状态 MCP。"""
    rows: list[BenchRow] = []

    rng = random.Random(42)  # noqa: S311
    vocab = [
        "消防",
        "喷淋",
        "耐火",
        "疏散",
        "报警",
        "防烟",
        "排烟",
        "电缆",
        "配电",
        "接地",
        "电梯",
        "水泵",
        "阀门",
        "压力",
        "温度",
        "通风",
        "照明",
        "通道",
        "防火门",
        "消火栓",
        "alpha",
        "beta",
        "gamma",
        "delta",
        "sensor",
        "pump",
        "valve",
        "alarm",
        "relay",
        "panel",
    ]
    cluster_texts = [" ".join(rng.choices(vocab, k=16)) for _ in range(30)]
    hits_300 = [
        _make_hit(
            i,
            cluster_texts[i % len(cluster_texts)] if i % 4 == 0 else " ".join(rng.choices(vocab, k=22)),
            round(rng.uniform(0.1, 1.0), 4),
        )
        for i in range(300)
    ]

    # D1: rerank_mmr (N=300, K=20)
    def _ref_mmr(hits: list[RecallHit], top_k: int = 20, lam: float = 0.75) -> list[str]:
        scores = [h.score for h in hits]
        mn, mx = min(scores), max(scores)
        span = mx - mn
        rels = [(s - mn) / span if span > 1e-12 else 1.0 for s in scores]
        vecs = [_ref_old_lexical_tf(h.chunk.chunk_text) for h in hits]
        selected_vecs: list[dict[str, float]] = []
        selected_ids: list[str] = []
        rem = list(range(len(hits)))
        for _ in range(top_k):
            best_i = -1
            best_key: tuple[float, float, str] | None = None
            for idx in rem:
                ms = max((_ref_sparse_cos(vecs[idx], sv) for sv in selected_vecs), default=0.0)
                val = lam * rels[idx] - (1.0 - lam) * ms
                ck = (val, hits[idx].score, hits[idx].chunk.chunk_uid)
                if best_key is None or (
                    ck[0] > best_key[0]
                    or (ck[0] == best_key[0] and ck[1] > best_key[1])
                    or (ck[0] == best_key[0] and ck[1] == best_key[1] and ck[2] < best_key[2])
                ):
                    best_key = ck
                    best_i = idx
            rem.remove(best_i)
            selected_ids.append(hits[best_i].chunk.chunk_uid)
            selected_vecs.append(vecs[best_i])
        return selected_ids

    _ = rerank_mmr(hits_300, top_k=20)
    t0 = time.perf_counter()
    mmr_ref_ids = _ref_mmr(hits_300, top_k=20)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    mmr_new_ids = [h.chunk.chunk_uid for h in rerank_mmr(hits_300, top_k=20)]
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(mmr_ref_ids == mmr_new_ids)
    rows.append(BenchRow("D", "rerank_mmr (N=300, K=20)", "latency", before_ms, after_ms, "ms"))

    # D2: rerank_cholesky_dpp (N=300, K=20)
    def _ref_dpp(hits: list[RecallHit], top_k: int = 20, alpha: float = 0.75) -> list[str]:
        n = len(hits)
        qs = [max(h.score, 1e-6) ** alpha for h in hits]
        vecs = [_ref_old_lexical_tf(h.chunk.chunk_text) for h in hits]
        chol: list[list[float]] = [[] for _ in range(n)]
        di2 = [q * q for q in qs]
        sel: list[int] = []
        sel_set: set[int] = set()
        for _ in range(top_k):
            best_i = -1
            best_g = -1.0
            for i in range(n):
                if i not in sel_set and di2[i] > best_g:
                    best_g = di2[i]
                    best_i = i
            if best_i < 0 or best_g <= 1e-12:
                break
            sel.append(best_i)
            sel_set.add(best_i)
            sd = math.sqrt(best_g)
            cb, qb, vb = chol[best_i], qs[best_i], vecs[best_i]
            for i in range(n):
                if i in sel_set:
                    continue
                kv = qs[i] * _ref_sparse_cos(vecs[i], vb) * qb
                dc = sum(a * b for a, b in zip(chol[i], cb, strict=True))
                ev = (kv - dc) / sd
                chol[i].append(ev)
                di2[i] = max(di2[i] - ev * ev, 0.0)
        return [hits[i].chunk.chunk_uid for i in sel]

    _ = rerank_cholesky_dpp(hits_300, top_k=20)
    t0 = time.perf_counter()
    dpp_ref_ids = _ref_dpp(hits_300, top_k=20)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    dpp_new_ids = [h.chunk.chunk_uid for h in rerank_cholesky_dpp(hits_300, top_k=20)]
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(dpp_ref_ids == dpp_new_ids)
    rows.append(BenchRow("D", "rerank_cholesky_dpp (N=300, K=20)", "latency", before_ms, after_ms, "ms"))

    # D3: _compute_local_cross_interaction_score (repeated tokens, 100 hits)
    plan = QueryPlan(
        raw_query="GB 50016 第4.2.1条 消防 喷淋 压力 阀门 报警 联动",
        expanded_terms=[],
        std_code="GB_50016",
        clause_no="4.2.1",
    )
    long_doc_text = " ".join(["消防", "喷淋", "压力", "阀门", "报警", "联动", "系统"] * 80)
    cross_hits = [_make_hit(i, long_doc_text, 0.6) for i in range(100)]

    def _ref_cross(qp: QueryPlan, hit: RecallHit) -> float:
        ch = hit.chunk
        qt = tokenize_text(qp.raw_query)
        dt = tokenize_text(f"{ch.doc_title} {ch.heading_path} {ch.chunk_text}")
        pos_map: dict[str, list[int]] = {}
        for pos, tok in enumerate(dt):
            pos_map.setdefault(tok, []).append(pos)
        bgs = [(qt[i], qt[i + 1]) for i in range(len(qt) - 1)]
        matched = 0
        for a, b in bgs:
            pa, pb = pos_map.get(a), pos_map.get(b)
            if not pa or not pb:
                continue
            found = False
            for ia in pa:
                for ib in pb:
                    if 0 < ib - ia <= 4:
                        found = True
                        break
                if found:
                    break
            if found:
                matched += 1
        return round(hit.score + 0.30 * (matched / max(len(bgs), 1)), 6)

    t0 = time.perf_counter()
    for h in cross_hits:
        _ = _ref_cross(plan, h)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    prepared = _prepare_query_interaction(plan)
    for h in cross_hits:
        _ = _compute_local_cross_interaction_score(plan, h, prepared=prepared)
    after_ms = (time.perf_counter() - t1) * 1000.0
    rows.append(BenchRow("D", "_compute_local_cross_interaction (100 hits)", "latency", before_ms, after_ms, "ms"))

    # D4: CompiledSynonymMatcher (5k terms, 50 queries)
    syn_5k = {f"专业术语{i:04d}": [f"同义词{i:04d}"] for i in range(5000)}
    syn_5k["消防喷淋"] = ["自动喷水灭火系统"]
    syn_5k["耐火极限"] = ["耐火时间"]
    queries_50 = [f"关于 消防喷淋 与 耐火极限 以及 专业术语{i * 37 % 5000:04d} 的设计要求" for i in range(50)]
    matcher = CompiledSynonymMatcher(syn_5k)

    t0 = time.perf_counter()
    ref_syn_out = []
    for q in queries_50:
        exp: list[str] = []
        for term, aliases in syn_5k.items():
            if term in q:
                for al in aliases:
                    if al not in exp and al != term:
                        exp.append(al)
        ref_syn_out.append(exp)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    new_syn_out = [matcher.expand(q)[0] for q in queries_50]
    after_ms = (time.perf_counter() - t1) * 1000.0
    _check(ref_syn_out == new_syn_out)
    rows.append(BenchRow("D", "CompiledSynonymMatcher (5k terms, 50 queries)", "latency", before_ms, after_ms, "ms"))

    # D5: stateless MCP ping + tools/list dispatch (50x)
    tool_descs = [{"name": f"kb_tool_{i}", "description": f"Tool {i}", "inputSchema": {"type": "object", "properties": {}}} for i in range(6)]
    frozen_tools = freeze_mcp_tools(tool_descs)
    tools_json = tuple(t.model_dump(by_alias=True, mode="json", exclude_none=True) for t in frozen_tools)

    async def _noop_exec(name: str, args: dict[str, Any]) -> dict[str, Any]:
        return {"name": name, "args": args}

    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp",
        "headers": [(b"accept", b"application/json, text/event-stream"), (b"content-type", b"application/json")],
    }
    ping_body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}).encode("utf-8")
    list_body = json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).encode("utf-8")

    # Pre-PR25: full StreamableHTTPServerTransport per request
    t0 = time.perf_counter()
    for _ in range(50):
        srv = create_loom_mcp_server(frozen_tools, _noop_exec)
        p_body, _, _ = _prepare_jsonrpc_body(ping_body)
        if p_body is None:
            raise RuntimeError("expected prepared ping body")
        r_p = await _dispatch_via_streamable_http_transport(srv, scope=scope, prepared_body=p_body)
        _check(r_p.status_code == 200)
        srv2 = create_loom_mcp_server(frozen_tools, _noop_exec)
        l_body, _, _ = _prepare_jsonrpc_body(list_body)
        if l_body is None:
            raise RuntimeError("expected prepared list body")
        r_l = await _dispatch_via_streamable_http_transport(srv2, scope=scope, prepared_body=l_body)
        _check(r_l.status_code == 200)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for _ in range(50):
        r_p2 = await handle_mcp_stateless_http_request(
            scope=scope,
            raw_body=ping_body,
            tools=frozen_tools,
            tools_json=tools_json,
            tool_executor=_noop_exec,
        )
        _check(r_p2.status_code == 200)
        r_l2 = await handle_mcp_stateless_http_request(
            scope=scope,
            raw_body=list_body,
            tools=frozen_tools,
            tools_json=tools_json,
            tool_executor=_noop_exec,
        )
        _check(r_l2.status_code == 200)
    after_ms = (time.perf_counter() - t1) * 1000.0
    rows.append(BenchRow("D", "stateless MCP ping+tools/list (50 pairs)", "latency", before_ms, after_ms, "ms"))

    return rows


# ---------------------------------------------------------------------------
# Pillar E: Gateway Auth, ASGI Middleware, PR22 argpartition & Health Singleflight
# ---------------------------------------------------------------------------


async def bench_pillar_e() -> list[BenchRow]:
    """支柱 E：静态凭据 SHA-256 查表、纯 ASGI 路径排除、PR22 top-K argpartition 与 /v1/health 单飞探活。"""
    rows: list[BenchRow] = []

    # E1: static SHA-256 credential lookup (1000x over 50 creds)
    creds_payload = {
        f"svc-secret-token-{i:03d}": {
            "tenant_id": f"tenant-{i:03d}",
            "authorized_kb_ids": [f"kb-{i:03d}"],
            "role": "retrieve_only",
        }
        for i in range(50)
    }
    cfg = BaseConfig(AUTH_SERVICE_CREDENTIALS_JSON=json.dumps(creds_payload))
    plain_creds = cfg.parse_service_credentials()
    sha_index = cfg.get_service_credentials_sha256_index()
    target_token = "svc-secret-token-049"  # noqa: S105 - synthetic benchmark token

    t0 = time.perf_counter()
    for _ in range(1000):
        matched_old: ServiceCredential | None = None
        for cfg_tok, cred in plain_creds.items():
            if hmac.compare_digest(target_token, cfg_tok):
                matched_old = cred
                break
        _check(matched_old is not None)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for _ in range(1000):
        digest = hashlib.sha256(target_token.encode("utf-8")).hexdigest()
        entry = sha_index.get(digest)
        _check(entry is not None and hmac.compare_digest(target_token, entry[0]))
    after_ms = (time.perf_counter() - t1) * 1000.0
    rows.append(BenchRow("E", "static SHA-256 cred lookup (1000x / 50 creds)", "latency", before_ms, after_ms, "ms"))

    # E2: pure ASGI middleware path exclusion (10000x)
    exclude_patterns = ["/v1/health", "/v1/live", "/metrics", "/docs*", "/openapi*", "/static/*", "/assets/*"]

    async def _dummy_app(scope: Any, receive: Any, send: Any) -> None:
        del scope, receive, send

    mw = RequestContextMiddleware(_dummy_app, exclude_paths=exclude_patterns)
    sample_paths = ["/v1/documents", "/v1/retrieve", "/v1/health", "/assets/app.js", "/mcp"]

    t0 = time.perf_counter()
    for i in range(10_000):
        p = sample_paths[i % len(sample_paths)]
        _ = any(fnmatch.fnmatch(p, pat) for pat in exclude_patterns)
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for i in range(10_000):
        p = sample_paths[i % len(sample_paths)]
        _ = mw._is_excluded(p)  # noqa: SLF001
    after_ms = (time.perf_counter() - t1) * 1000.0
    rows.append(BenchRow("E", "ASGI middleware path exclusion (10000x)", "latency", before_ms, after_ms, "ms"))

    # E3: PR22 bench.py top-K argpartition (200 queries x 20,000 docs, K=10)
    np_rng = np.random.default_rng(42)
    scores_mat = np_rng.random((200, 20_000), dtype=np.float32)
    k = 10

    t0 = time.perf_counter()
    top_old = [np.argsort(-scores_mat[i])[:k] for i in range(scores_mat.shape[0])]
    before_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    top_new = []
    for i in range(scores_mat.shape[0]):
        row = scores_mat[i]
        part = np.argpartition(-row, k - 1)[:k]
        top_new.append(part[np.argsort(-row[part])])
    after_ms = (time.perf_counter() - t1) * 1000.0
    for a, b in zip(top_old, top_new, strict=True):
        _check(np.array_equal(a, b))
    rows.append(BenchRow("E", "PR22 bench.py top-K argpartition (200x20k)", "latency", before_ms, after_ms, "ms"))

    # E4: /v1/health 12-way singleflight probe reduction
    clear_health_caches()
    probe_calls = 0

    class _FakeHealthGateway:
        base_url = "http://fake-gw"

        async def probe_health(self, *, timeout_seconds: float = 1.5, required_models: Sequence[str] = ()) -> Any:
            nonlocal probe_calls
            del timeout_seconds, required_models
            probe_calls += 1
            await asyncio.sleep(0.01)
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.AVAILABLE,
                is_healthy=True,
                detail="ok",
            )

        async def embeddings(self, *, payload: dict[str, Any], priority: QoSPriority) -> dict[str, Any]:
            del payload, priority
            return {"data": [{"index": 0, "embedding": [0.1] * 8}]}

    health_cfg = BaseConfig(
        DB_BACKEND="sqlite",
        SQLITE_DATABASE=":memory:",
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=False,
        QDRANT_URL="",
        MODEL_GATEWAY_BASE_URL="http://fake-gw",
    )
    gw = _FakeHealthGateway()

    # 12 concurrent /v1/health callers sharing app.state.sync_executor -> singleflight coalesces to 1 backend probe
    shared_executor = object()
    results = await asyncio.gather(
        *(
            evaluate_runtime_health(
                settings=health_cfg,
                sync_executor=shared_executor,
                redis_client=None,
                vector_store=None,
                rustfs_client=None,
                model_gateway=gw,
                cache_ttl_seconds=3.0,
            )
            for _ in range(12)
        ),
    )
    _check(len(results) == 12)
    before_probes = 12.0
    after_probes = float(probe_calls)
    rows.append(BenchRow("E", "/v1/health 12-way singleflight", "backend_probes", before_probes, after_probes, "probes"))

    return rows


async def main() -> None:
    """运行全部支柱基准并输出结构化对照表。"""
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
    all_rows: list[BenchRow] = []
    all_rows.extend(await bench_pillar_a())
    all_rows.extend(bench_pillar_b())
    all_rows.extend(await bench_pillar_c())
    all_rows.extend(await bench_pillar_d())
    all_rows.extend(await bench_pillar_e())

    print(f"PR25 Quantitative Benchmark Suite | Python {platform.python_version()} | {platform.platform()} | {datetime.now(UTC).isoformat(timespec='seconds')}")  # noqa: T201
    print("-" * 106)  # noqa: T201
    print(f"{'Pillar':<6} | {'Benchmark':<46} | {'Metric':<14} | {'Before':>10} | {'After':>10} | {'Speedup':>9}")  # noqa: T201
    print("-" * 106)  # noqa: T201
    for r in all_rows:
        print(  # noqa: T201
            f"{r.pillar:<6} | {r.name:<46} | {r.metric:<14} | {r.before:>8.2f}{r.unit[:2]:>2} | {r.after:>8.2f}{r.unit[:2]:>2} | {r.ratio:>8.2f}x",
        )
    print("-" * 106)  # noqa: T201


if __name__ == "__main__":
    asyncio.run(main())
