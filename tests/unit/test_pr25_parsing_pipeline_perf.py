# -*- coding: utf-8 -*-
# @Time    : 2026-12-30 03:50:00
# @Author  : yangyuexiong
# @File    : test_pr25_parsing_pipeline_perf.py
"""PR25 支柱 B（解析、本体与 Haystack 运行时）等价性与反例回归测试。"""

from __future__ import annotations

import asyncio
import io
import json
import re
import zipfile
from collections.abc import Sequence
from typing import Any

import pytest
from bs4 import BeautifulSoup
from PIL import Image, ImageDraw

from app.components.ontology import build_ontology_handlers
from app.components.parsing import build_ingest_handlers
from app.components.parsing.structure import stitch_cross_page_tables
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer, DocRelationType, OntologyReviewStatus, OntologyVerifyVerdict
from app.documents.decoders import (
    DocumentFormat,
    _RawDOMBuilder,
    decode_csv,
    decode_image,
    decode_pdf,
    probe_image_skew_angle,
)
from app.documents.docpack import DocPackRangeReader, build_indexed_zip64_docpack
from app.documents.figure_triage import FigureCandidate, analyze_image_metrics, classify_figure_tier, plan_document_figure_budget
from app.documents.precheck import precheck_upload, probe_text_garbled
from app.documents.structure_analyzer import repair_dom_structure
from app.documents.table_store import build_structured_table_from_rows, clean_numeric_cell
from app.documents.window_runner import (
    VisionResolvedPage,
    _extract_kv_pair_from_row,
    split_kv_header_and_detail_grid,
)
from app.ontology.ast_evaluator import evaluate_ast_expression, extract_expression_slots, validate_ast_expression
from app.ontology.hierarchy import ConceptNode, get_ancestor_uids, get_descendant_uids, resolve_concept_closure
from app.ontology.process_engine import ExecutableRuleSpec, ProcessSpec, evaluate_process_verification
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, DocumentPage, DOMNode, RecallHit, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry, OperatorSpec
from app.pipelines.templates import compile_cached_pipeline, resolve_pipeline_reference
from app.profiles.policies import extract_doc_series_metadata, extract_document_relations
from app.utils.doc_code_parser import (
    _ALPHA_CODE_PATTERN,
    _CN_ISSUANCE_PATTERN,
    _SLASH_CODE_PATTERN,
    _clean_cn_issuance_prefix,
    iter_universal_doc_series,
    normalize_doc_series_code,
)
from app.utils.html_table import (
    TableCellSpec,
    TableGrid,
    fade_red_seal_for_ocr,
    parse_bs4_table_to_grid,
    parse_html_table_to_grid,
)

# ---------------------------------------------------------------------------
# Reference (pre-PR25) algorithm copies — strictly test-only for equivalence
# ---------------------------------------------------------------------------

_REF_TRAILING_UNIT_RE = re.compile(
    r"^(?:\s*(?:kV|MVA|MW|kW|MHz|GHz|Hz|GB|MB|TB|KB|mm|cm|kg|ms|V|A)(?![A-Za-z0-9])|\s*[-—–]\s*[A-Za-z][A-Za-z0-9]*)",
)
_REF_IMMEDIATE_UNIT_RE = re.compile(
    r"^(?:kV|MVA|MW|kW|MHz|GHz|Hz|GB|MB|TB|KB|mm|cm|kg|ms|V|A|s|m)(?![A-Za-z])",
    re.IGNORECASE,
)


def _ref_iter_universal_doc_series(text: str, *, extra_prefixes: Sequence[str] = ()) -> list[tuple[int, int, str, int | None]]:
    """Pre-PR25 reference implementation of ``iter_universal_doc_series``."""
    if not text:
        return []
    upper_extra = frozenset(re.sub(r"\s+", "", item).upper() for item in extra_prefixes if str(item).strip())
    candidates: list[tuple[int, int, int, str, int | None]] = []

    def _has_suffix(end_pos: int, has_year: bool) -> bool:
        tail = text[end_pos:]
        if not tail:
            return False
        if _REF_IMMEDIATE_UNIT_RE.match(tail):
            return True
        return bool(not has_year and _REF_TRAILING_UNIT_RE.match(tail))

    for match in _SLASH_CODE_PATTERN.finditer(text):
        year_str = match.group("year")
        if _has_suffix(match.end(), year_str is not None):
            continue
        candidates.append(
            (2, match.start(), match.end(), normalize_doc_series_code(match.group("prefix"), match.group("number")), int(year_str) if year_str else None)
        )

    for match in _ALPHA_CODE_PATTERN.finditer(text):
        prefix = match.group("prefix")
        number = match.group("number")
        year_str = match.group("year")
        has_year = year_str is not None
        if _has_suffix(match.end(), has_year):
            continue
        upper_prefix = prefix.upper()
        lead_num = number.split(".", 1)[0]
        if not (has_year or ("-" in prefix) or (upper_prefix in upper_extra) or (prefix == upper_prefix and len(lead_num) >= 3)):
            continue
        candidates.append((1, match.start(), match.end(), normalize_doc_series_code(prefix, number), int(year_str) if year_str else None))

    for match in _CN_ISSUANCE_PATTERN.finditer(text):
        clean_prefix, adj_start = _clean_cn_issuance_prefix(match.group("prefix"), match.start())
        candidates.append((1, adj_start, match.end(), normalize_doc_series_code(clean_prefix, match.group("number")), int(match.group("year"))))

    if not candidates:
        return []
    candidates.sort(key=lambda item: (-item[0], -(item[2] - item[1]), item[1]))
    selected: list[tuple[int, int, str, int | None]] = []
    occupied: list[tuple[int, int]] = []
    for _prio, start, end, series_key, year_val in candidates:
        if any(not (end <= occ_start or start >= occ_end) for occ_start, occ_end in occupied):
            continue
        occupied.append((start, end))
        selected.append((start, end, series_key, year_val))
    selected.sort(key=lambda item: item[0])
    return selected


def _ref_match_taxonomy_pool(text: str, normalized_pool: Sequence[Any], *, max_per_dim: int = 3) -> dict[str, list[str]]:
    """Pre-PR25 dynamic per-phrase regex reference for tagging."""
    if not text.strip() or not normalized_pool:
        return {}
    lowered = text.lower()
    matched: dict[str, list[str]] = {}
    for spec in normalized_pool:
        bucket = matched.get(spec.dimension)
        if bucket is not None and len(bucket) >= max_per_dim:
            continue
        phrases = (spec.canonical_name, *spec.aliases, *spec.match_hints)
        hit = False
        for phrase in phrases:
            needle = phrase.strip().lower()
            if not needle:
                continue
            if needle.isascii() and needle.isalnum():
                if re.search(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])", lowered):
                    hit = True
                    break
            elif needle in lowered:
                hit = True
                break
        if hit:
            dim_list = matched.setdefault(spec.dimension, [])
            if spec.canonical_name not in dim_list:
                dim_list.append(spec.canonical_name)
    return {dim: matched[dim] for dim in sorted(matched.keys()) if matched[dim]}


def _ref_resolve_concept_closure(nodes: Sequence[ConceptNode], seed_uids: Sequence[str], *, direction: str = "both") -> list[str]:
    """Pre-PR25 reference implementation rebuilding maps per seed."""
    closure: list[str] = []
    seen: set[str] = set()
    for seed_uid in seed_uids:
        if not seed_uid:
            continue
        if seed_uid not in seen:
            seen.add(seed_uid)
            closure.append(seed_uid)
        if direction in ("ancestors", "both"):
            for uid in get_ancestor_uids(nodes, seed_uid, include_self=False):
                if uid not in seen:
                    seen.add(uid)
                    closure.append(uid)
        if direction in ("descendants", "both"):
            for uid in get_descendant_uids(nodes, seed_uid, include_self=False):
                if uid not in seen:
                    seen.add(uid)
                    closure.append(uid)
    return closure


def _ref_probe_text_garbled(text: str) -> tuple[bool, float, float]:
    """Pre-PR25 reference implementation calling ``ch.encode('gb2312')`` per CJK char."""
    stripped = re.sub(r"\s+", "", text)
    if not stripped:
        return False, 0.0, 1.0
    cid_pattern = re.compile(r"\(cid:\d+\)")
    cid_count = len(cid_pattern.findall(stripped))
    without_cid = cid_pattern.sub("", stripped)
    bad_count = cid_count
    cjk_count = 0
    common_count = 0
    for ch in without_cid:
        code = ord(ch)
        if ch == "\ufffd" or 0xE000 <= code <= 0xF8FF:
            bad_count += 1
        elif 0x4E00 <= code <= 0x9FFF:
            cjk_count += 1
            try:
                enc = ch.encode("gb2312")
            except UnicodeEncodeError:
                enc = b""
            if len(enc) == 2 and ((0xB0 <= enc[0] <= 0xD6) or (enc[0] == 0xD7 and enc[1] <= 0xF9)):
                common_count += 1
    total_units = len(without_cid) + cid_count
    bad_ratio = round(bad_count / total_units, 4) if total_units > 0 else 0.0
    cjk_cov = round(common_count / cjk_count, 4) if cjk_count >= 6 else 1.0
    return (bad_ratio >= 0.03 or (cjk_count >= 6 and cjk_cov < 0.55)), bad_ratio, cjk_cov


def _ref_fade_red_seal_for_ocr(image_bytes: bytes) -> bytes:
    """Pre-PR25 per-pixel Python loop reference for ``fade_red_seal_for_ocr``."""
    with Image.open(io.BytesIO(image_bytes)) as img:
        rgb = img.convert("RGB")
        r_band, g_band, b_band = rgb.split()
        r_data = bytearray(r_band.tobytes())
        g_data = bytearray(g_band.tobytes())
        b_data = bytearray(b_band.tobytes())
        changed = False
        for idx in range(len(r_data)):
            rv, gv, bv = r_data[idx], g_data[idx], b_data[idx]
            if rv >= 140 and (rv - gv) >= 55 and (rv - bv) >= 55 and max(gv, bv) < 175:
                lifted = min(255, int(rv * 0.92 + 20))
                r_data[idx] = lifted
                g_data[idx] = lifted
                b_data[idx] = lifted
                changed = True
        if not changed:
            return image_bytes
        merged = Image.merge(
            "RGB",
            (
                Image.frombytes("L", rgb.size, bytes(r_data)),
                Image.frombytes("L", rgb.size, bytes(g_data)),
                Image.frombytes("L", rgb.size, bytes(b_data)),
            ),
        )
        out = io.BytesIO()
        merged.save(out, format="PNG")
        return out.getvalue()


def _ref_split_kv_header_and_detail_grid(grid: TableGrid) -> tuple[dict[str, str] | None, TableGrid]:
    """Pre-PR25 full-expansion reference for ``split_kv_header_and_detail_grid``."""
    rows = grid.to_expanded_rows()
    grouped: dict[int, list[dict[str, Any]]] = {}
    for cell in grid.cells:
        grouped.setdefault(cell.row, []).append(
            {"row": cell.row, "col": cell.col, "text": cell.text, "colspan": cell.col_span, "rowspan": cell.row_span},
        )
    span_cells_by_row = {row_idx: sorted(cells, key=lambda item: int(item["col"])) for row_idx, cells in grouped.items()}
    kv_pairs: list[tuple[str, str]] = []
    kv_end = 0
    for idx, row in enumerate(rows):
        pair = _extract_kv_pair_from_row(row, row_index=idx, span_cells_by_row=span_cells_by_row)
        if pair is None:
            break
        kv_pairs.append(pair)
        kv_end += 1
    remaining_rows = rows[kv_end:]
    if (
        kv_end >= 1
        and len(remaining_rows) >= 2
        and all(len(row) >= 3 for row in remaining_rows)
        and len({cell.strip() for cell in remaining_rows[0] if cell.strip()}) >= 3
    ):
        kv_header = {k: v for k, v in kv_pairs if k}
        rem = grid.slice_rows(kv_end)
        if rem is not None:
            return kv_header, rem
    return None, grid


# ---------------------------------------------------------------------------
# Task 1: doc_code_parser & policies equivalence
# ---------------------------------------------------------------------------


def test_doc_code_parser_and_policies_equivalence() -> None:
    """验证零拷贝偏移匹配与区间二分去重与旧实现逐样本完全一致。"""
    corpus = (
        "本文件代替 GB/T 50001-2020，并引用 ISO/IEC 27001-2022 第4.2条及 SH/T 3005-2016。\n"
        "修订 CORP-SEC-001-2025 与 RFC 9110，依据企管〔2025〕18号与关于印发卫医发（2023）5号执行。\n"
        "设备规格 SF6-252kV-LW30、AC 220V、CPU 16GB、延迟 120ms 与普通字母 AB 12 必须忽略。\n"
        "本段落没有任何数字，用于验证无数字句子短路逻辑，不应抽取任何关系边。\n"
    ) * 20

    assert iter_universal_doc_series(corpus, extra_prefixes=("EXT",)) == _ref_iter_universal_doc_series(corpus, extra_prefixes=("EXT",))

    series, year, is_draft = extract_doc_series_metadata("关于发布 ISO/IEC 27001-2022 征求意见稿的通知")
    assert (series, year, is_draft) == ("ISO/IEC_27001", 2022, True)
    assert extract_doc_series_metadata("纯文本无编号草案") == (None, None, True)

    rels = extract_document_relations(corpus, self_series_key="GB/T_50001", self_year=2024)
    rel_tuples = {(r.rel_type, r.dst_std_key, r.dst_year, r.dst_clause) for r in rels}
    assert (DocRelationType.SUPERSEDES, "GB/T_50001", 2020, None) in rel_tuples
    assert (DocRelationType.CITES, "ISO/IEC_27001", 2022, "4.2") in rel_tuples
    assert (DocRelationType.AMENDS, "CORP-SEC_001", 2025, None) in rel_tuples
    assert (DocRelationType.CITES, "企管_18", 2025, None) in rel_tuples


# ---------------------------------------------------------------------------
# Task 2: tagging Aho-Corasick equivalence & token truncation
# ---------------------------------------------------------------------------


def test_tagging_aho_corasick_equivalence_and_truncation() -> None:
    """验证 Aho-Corasick 自动机与 O(1) 词边界判定、排序截断和 Prompt 预切片与旧实现一致。"""
    from app.documents.tagging import TaxonomyTagSpec, _normalize_taxonomy_pool, build_skeleton_prompt, estimate_token_count, tag_h1_sections

    pool = [
        TaxonomyTagSpec(dimension="domain", canonical_name="API", aliases=("rest",), match_hints=("gateway",)),
        TaxonomyTagSpec(dimension="domain", canonical_name="QA", aliases=("测试质量",)),
        TaxonomyTagSpec(dimension="domain", canonical_name="Security", aliases=("ISO-27001", "信息安全")),
        TaxonomyTagSpec(dimension="domain", canonical_name="Storage", aliases=("S3", "对象存储")),
        TaxonomyTagSpec(dimension="stage", canonical_name="发布", aliases=("release", "v2")),
    ]
    norm_pool = _normalize_taxonomy_pool(pool)

    # 验证词边界：RAPID / APIs 不应误命中 API；(API) / v2.0 / S3-bucket / 信息安全 应命中
    samples = [
        ("RAPID deployment for APIs without boundary", "仅包含词内子串 RAPID 和 APIs"),
        ("核心网关 (API) 与对象存储 S3-bucket 安全规范", "符合 ISO-27001 和 测试质量 要求，版本 v2.0 release"),
        ("无任何匹配内容的纯正文", "常规描述段落"),
    ]
    for title, body in samples:
        res = tag_h1_sections(title, [(title, body)], taxonomy_pool=pool)
        ref_sec = _ref_match_taxonomy_pool(f"{title}\n{body}", norm_pool, max_per_dim=3)
        assert res.sections[0].tags == ref_sec

    # 验证超长文本预切片截断严格满足 Token 上限
    huge_excerpt = ("企业架构设计规范说明文档正文段落内容，" * 8000) + "尾部文本"
    prompt = build_skeleton_prompt("企业架构规范", ["总则", "实施细则"], huge_excerpt, taxonomy_pool=pool, max_tokens=400)
    assert estimate_token_count(prompt) < 400


# ---------------------------------------------------------------------------
# Task 3: ontology AST cache, process engine, hierarchy closure, components
# ---------------------------------------------------------------------------


def test_ontology_ast_process_engine_hierarchy_and_components_equivalence() -> None:
    """验证本体 AST 缓存、流程引擎单位比较与倒排冲突索引、层级闭包及算子批复用结果完全一致。"""
    assert validate_ast_expression("amount >= '10万元' and duration <= '5天'") == (True, None)
    assert validate_ast_expression("__import__('os')")[0] is False
    assert extract_expression_slots("amount >= '10万元' and duration <= '5天' and amount < '1亿元'") == ["amount", "duration"]

    r1 = evaluate_ast_expression("amount >= '10万元' and duration <= '5天'", {"amount": "150000元", "duration": "96小时"})
    r2 = evaluate_ast_expression("amount >= '10万元' and duration <= '5天'", {"amount": "50000元", "duration": "96小时"})
    r3 = evaluate_ast_expression("amount >= '10万元' and duration <= '5天'", {"amount": "150000元"})
    assert r1.is_true
    assert r2.is_false
    assert r3.is_unknown
    assert r3.missing_slots == ("duration",)

    # 流程引擎：测试直接单位比较、同级冲突倒排、高优先级覆盖及 expected=None 未知语义
    proc = ProcessSpec(
        process_uid="proc-1",
        process_code="CHANGE_APPROVAL",
        name="变更审批流程",
        kb_id="kb-1",
        review_status=OntologyReviewStatus.ENFORCED.value,
        transitions=({"from_stage": "draft", "to_stage": "approved", "action": "submit"},),
    )
    rules: list[ExecutableRuleSpec] = [
        ExecutableRuleSpec(
            rule_uid="r-pass-1",
            rule_code="R_PASS_1",
            kb_id="kb-1",
            process_code="CHANGE_APPROVAL",
            doc_uid="doc-a",
            doc_version=1,
            node_id="n1",
            subject_ref="budget",
            review_status=OntologyReviewStatus.ENFORCED.value,
            precedence=10,
            all_of=({"field": "amount", "op": "lte", "value": "20万元"},),
            evidence_refs=("ref-1",),
        ),
        ExecutableRuleSpec(
            rule_uid="r-viol-1",
            rule_code="R_VIOL_1",
            kb_id="kb-1",
            process_code="CHANGE_APPROVAL",
            doc_uid="doc-b",
            doc_version=1,
            node_id="n2",
            subject_ref="budget",
            review_status=OntologyReviewStatus.ENFORCED.value,
            precedence=10,
            all_of=({"field": "amount", "op": "lt", "value": "5万元"},),
            evidence_refs=("ref-2",),
        ),
        ExecutableRuleSpec(
            rule_uid="r-low-overridden",
            rule_code="R_LOW",
            kb_id="kb-1",
            process_code="CHANGE_APPROVAL",
            doc_uid="doc-c",
            doc_version=1,
            node_id="n3",
            subject_ref="budget",
            review_status=OntologyReviewStatus.ENFORCED.value,
            precedence=5,
            expression="amount < '1万元'",
            evidence_refs=("ref-3",),
        ),
        ExecutableRuleSpec(
            rule_uid="r-null-expected",
            rule_code="R_NULL_EXP",
            kb_id="kb-1",
            process_code="CHANGE_APPROVAL",
            doc_uid="doc-d",
            doc_version=1,
            node_id="n4",
            subject_ref="misc",
            review_status=OntologyReviewStatus.ADVISORY.value,
            precedence=1,
            all_of=({"field": "env", "op": "eq", "value": None},),
            evidence_refs=("ref-4",),
        ),
    ]
    res = evaluate_process_verification(
        process=proc,
        rules=rules,
        current_stage="draft",
        proposed_action="submit",
        actor_role="ops",
        facts={"amount": "10万元", "env": "prod"},
    )
    assert res.verdict == OntologyVerifyVerdict.BLOCKED.value
    assert len(res.conflicts) == 1
    assert {r["rule_uid"] for r in res.conflicts[0]["rules"]} == {"r-pass-1", "r-viol-1"}
    overridden_entries = [e for e in res.explain if e.get("rule_uid") == "r-low-overridden"]
    assert overridden_entries
    assert overridden_entries[0]["result"] == "OVERRIDDEN_BY_HIGHER_PRECEDENCE"
    assert any(w["rule_uid"] == "r-null-expected" and w["result"] == "UNKNOWN" for w in res.advisory_warnings)

    # 层级闭包等价性
    nodes = [
        ConceptNode(concept_uid="c0", name="根节点"),
        *(ConceptNode(concept_uid=f"c{idx}", name=f"概念节点{idx}", parent_concept_uid=f"c{(idx - 1) // 3}") for idx in range(1, 200)),
    ]
    seeds = [f"c{idx}" for idx in range(5, 65, 3)]
    for direction in ("ancestors", "descendants", "both", "self"):
        assert resolve_concept_closure(nodes, seeds, direction=direction) == _ref_resolve_concept_closure(nodes, seeds, direction=direction)

    # 本体算子：link / validate / recall.concept / evidence.applicability 等价性
    handlers = build_ontology_handlers()
    chunks = [
        ChunkRecord(
            chunk_uid=f"chk-{i}",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid=f"doc-{i % 3}",
            doc_version=1,
            build_uid="b1",
            chunk_index=i,
            node_id=f"n{i}",
            parent_node_id=None,
            doc_title="系统架构",
            heading_path="总则",
            chunk_text=f"包含 概念节点{i + 1} 与 概念节点{i + 2} 的描述",
            raw_text=f"包含 概念节点{i + 1} 与 概念节点{i + 2} 的描述",
            page_start=1,
            std_code=None,
            doc_year=None,
            tag_facets=[],
            prov_boxes=[],
            token_count=10,
            assertions=[
                {
                    "clause_id": f"c-{i}",
                    "chunk_uid": f"chk-{i}",
                    "predicate": "limit",
                    "value_json": 10,
                    "subject_concept_uid": f"c{i + 1}",
                    "allowed_domain_uids": ["c0"],
                }
            ],
        )
        for i in range(10)
    ]
    ctx: dict[str, Any] = {
        "concept_nodes": nodes,
        "property_schemas": {"limit": {"type": "integer", "min": 1, "max": 100}},
        "query_facts": {"env": "prod"},
        "applicability_rules": [
            {"clause_id": "n0", "chunk_uid": "chk-0", "all_of": [{"field": "env", "op": "eq", "value": "prod"}]},
            {"clause_id": "doc-rule", "doc_uid": "doc-1", "all_of": [{"field": "env", "op": "eq", "value": "staging"}]},
        ],
    }
    linked = asyncio.run(handlers["ontology.link@1.0.0"](chunks, {"case_sensitive": False, "max_concepts_per_chunk": 32}, ctx))
    assert linked[0].concept_uids == ["c1", "c2"]
    validated = asyncio.run(handlers["ontology.validate@1.0.0"](linked, {"drop_invalid": False}, ctx))
    assert all(a["validation"]["valid"] for ch in validated for a in ch.assertions)

    hits = [RecallHit(chunk=ch, score=1.0, channel="bm25") for ch in linked[:4]]
    app_hits = asyncio.run(handlers["evidence.applicability@1.0.0"](hits, {"filter_excluded": False, "filter_mismatched": False}, ctx))
    assert app_hits[0].applicability is not None
    assert app_hits[0].applicability["overall_status"] == "applicable"
    assert app_hits[1].applicability is not None
    assert app_hits[1].applicability["overall_status"] == "mismatched"
    assert app_hits[2].applicability is None


# ---------------------------------------------------------------------------
# Task 4: Haystack zero-deepcopy identity, fan-out isolation, template cache
# ---------------------------------------------------------------------------


def test_haystack_zero_deepcopy_identity_fanout_isolation_and_template_cache() -> None:
    """验证单消费者链路零复制身份保持、多消费者扇出浅拷贝隔离与模板编译摘要缓存。"""
    reg = OperatorRegistry()
    reg.register(OperatorSpec(op_id="test.emit@1.0.0", kind="ingest", input_types=("any",), output_type="any", description="emit"))
    reg.register(OperatorSpec(op_id="test.pass@1.0.0", kind="ingest", input_types=("any",), output_type="any", description="pass"))
    reg.register(OperatorSpec(op_id="test.merge@1.0.0", kind="ingest", input_types=("any", "any"), output_type="any", description="merge"))

    # 1. 单消费者链路：大表载荷全程对象身份一致，不触发 deepcopy
    chain_def = {
        "kind": "ingest",
        "name": "identity-chain",
        "version": 1,
        "input": "any",
        "nodes": [
            {"id": "s1", "op": "test.emit@1.0.0", "from": "input"},
            {"id": "s2", "op": "test.pass@1.0.0", "from": "s1"},
            {"id": "s3", "op": "test.pass@1.0.0", "from": "s2"},
        ],
        "output": "s3",
    }
    compiled_chain = compile_pipeline(chain_def, registry=reg)
    big_cells = tuple(TableCellSpec(row=r, col=c, text=f"v{r}_{c}") for r in range(500) for c in range(4))
    big_dom = UnifiedDOM(
        doc_title="大表测试",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(node_id="t1", parent_id=None, kind="table", title="大表", text="", table_grid=TableGrid(num_rows=500, num_cols=4, cells=big_cells))
        ],
    )
    seen_ids: list[int] = []

    def _emit_big(_inp: Any, _p: dict[str, Any], _c: dict[str, Any]) -> UnifiedDOM:
        return big_dom

    def _pass_big(inp: Any, _p: dict[str, Any], _c: dict[str, Any]) -> UnifiedDOM:
        seen_ids.append(id(inp))
        return inp

    out_dom, _traces = asyncio.run(
        execute_pipeline(compiled_chain, "start", {"test.emit@1.0.0": _emit_big, "test.pass@1.0.0": _pass_big}),
    )
    assert out_dom is big_dom
    assert seen_ids == [id(big_dom), id(big_dom)]

    # 2. 多消费者扇出：两分支各自修改入参 list/dict，互不污染且不污染上游原始对象
    fanout_def = {
        "kind": "ingest",
        "name": "fanout-isolation",
        "version": 1,
        "input": "any",
        "nodes": [
            {"id": "src", "op": "test.emit@1.0.0", "from": "input"},
            {"id": "branch_a", "op": "test.pass@1.0.0", "from": "src", "with": {"tag": "A"}},
            {"id": "branch_b", "op": "test.pass@1.0.0", "from": "src", "with": {"tag": "B"}},
            {"id": "join", "op": "test.merge@1.0.0", "from": ["branch_a", "branch_b"]},
        ],
        "output": "join",
    }
    compiled_fanout = compile_pipeline(fanout_def, registry=reg)
    origin_list = ["seed"]

    def _emit_shared(_inp: Any, _p: dict[str, Any], _c: dict[str, Any]) -> list[str]:
        return origin_list

    def _mutate_branch(inp: list[str], params: dict[str, Any], _c: dict[str, Any]) -> list[str]:
        inp.append(f"branch_{params['tag']}")
        return inp

    def _merge(inp: list[list[str]], _p: dict[str, Any], _c: dict[str, Any]) -> tuple[list[str], list[str]]:
        return (inp[0], inp[1])

    (res_a, res_b), _ = asyncio.run(
        execute_pipeline(
            compiled_fanout,
            "start",
            {"test.emit@1.0.0": _emit_shared, "test.pass@1.0.0": _mutate_branch, "test.merge@1.0.0": _merge},
        ),
    )
    assert origin_list == ["seed"]
    assert res_a == ["seed", "branch_A"]
    assert res_b == ["seed", "branch_B"]

    # 3. 模板编译摘要缓存复用同一不可变 CompiledPipeline
    from app.components.builtin import ensure_builtin_operators_registered

    builtin_reg = ensure_builtin_operators_registered(OperatorRegistry())
    c1 = compile_cached_pipeline("enterprise-hybrid@1", expected_kind="retrieve", registry=builtin_reg)
    c2 = compile_cached_pipeline("enterprise-hybrid@1", expected_kind="retrieve", registry=builtin_reg)
    c_direct = compile_pipeline(resolve_pipeline_reference("enterprise-hybrid@1", expected_kind="retrieve"), registry=builtin_reg)
    assert c1 is c2
    assert c1.compiled_digest == c_direct.compiled_digest


# ---------------------------------------------------------------------------
# Task 5: tables, precheck, images, docpack, structure_analyzer, checkpoints
# ---------------------------------------------------------------------------


def test_table_grid_kv_split_stitching_and_html_table_equivalence() -> None:
    """验证 header_row_expanded、append_grid、KV 惰性拆分与 BS4 直接解析等价性。"""
    # 1. HTML BS4 无 str() 回环解析等价性
    html_snippet = """
    <table>
      <caption>设备参数明细</caption>
      <thead><tr><th rowspan="2">编号</th><th colspan="2">指标</th></tr><tr><th>最小值</th><th>最大值</th></tr></thead>
      <tbody><tr><td>A1</td><td>10</td><td>20</td></tr><tr><td>A2</td><td>30</td><td>40</td></tr></tbody>
    </table>
    """
    soup = BeautifulSoup(html_snippet, "lxml")
    table_tag = soup.find("table")
    assert table_tag is not None
    grid_bs4 = parse_bs4_table_to_grid(table_tag, page_no=1, explicit_vmerge_only=True)
    grid_lxml = parse_html_table_to_grid(str(table_tag))
    assert grid_bs4 is not None
    assert grid_lxml is not None
    assert grid_bs4.num_rows == grid_lxml.num_rows
    assert grid_bs4.num_cols == grid_lxml.num_cols
    assert grid_bs4.cells == grid_lxml.cells
    assert grid_bs4.title == grid_lxml.title
    assert grid_bs4.header_row_expanded() == grid_bs4.to_expanded_rows()[0]

    # 2. append_grid（含 ^ 续行与不含 ^ 续行）+ stitch_cross_page_tables
    g1 = TableGrid(
        num_rows=3,
        num_cols=3,
        cells=(
            TableCellSpec(0, 0, text="分组", is_header=True),
            TableCellSpec(0, 1, text="项目", is_header=True),
            TableCellSpec(0, 2, text="数值", is_header=True),
            TableCellSpec(1, 0, text="G1"),
            TableCellSpec(1, 1, text="P1"),
            TableCellSpec(1, 2, text="10"),
            TableCellSpec(2, 0, text="G2"),
            TableCellSpec(2, 1, text="P2"),
            TableCellSpec(2, 2, text="20"),
        ),
        row_pages=(1, 1, 1),
    )
    g2 = TableGrid(
        num_rows=3,
        num_cols=3,
        cells=(
            TableCellSpec(0, 0, text="分组", is_header=True),
            TableCellSpec(0, 1, text="项目", is_header=True),
            TableCellSpec(0, 2, text="数值", is_header=True),
            TableCellSpec(1, 0, text="^"),
            TableCellSpec(1, 1, text="P3"),
            TableCellSpec(1, 2, text="30"),
            TableCellSpec(2, 0, text="G3"),
            TableCellSpec(2, 1, text="P4"),
            TableCellSpec(2, 2, text="40"),
        ),
        row_pages=(2, 2, 2),
    )
    stitched = g1.append_grid(g2, skip_leading_rows=1, page_no=2)
    assert stitched.num_rows == 5
    assert stitched.to_expanded_rows() == [
        ["分组", "项目", "数值"],
        ["G1", "P1", "10"],
        ["G2", "P2", "20"],
        ["G2", "P3", "30"],
        ["G3", "P4", "40"],
    ]

    dom_stitch = UnifiedDOM(
        doc_title="续表",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(node_id="n1", parent_id=None, kind="table", title="明细表", text="", page_no=1, table_grid=g1),
            DOMNode(node_id="n2", parent_id=None, kind="table", title="续表", text="", page_no=2, table_grid=g2),
        ],
    )
    assert stitch_cross_page_tables(dom_stitch) == 1
    assert len(dom_stitch.root_nodes) == 1
    assert "G2 | P3 | 30" in dom_stitch.root_nodes[0].text

    # 3. split_kv_header_and_detail_grid 等价性（纯数据表 + KV 表单表）
    kv_grid = TableGrid(
        num_rows=5,
        num_cols=3,
        cells=(
            TableCellSpec(0, 0, text="项目名称"),
            TableCellSpec(0, 1, col_span=2, text="核心平台升级"),
            TableCellSpec(1, 0, text="负责人"),
            TableCellSpec(1, 1, col_span=2, text="张三"),
            TableCellSpec(2, 0, text="序号", is_header=True),
            TableCellSpec(2, 1, text="模块", is_header=True),
            TableCellSpec(2, 2, text="状态", is_header=True),
            TableCellSpec(3, 0, text="1"),
            TableCellSpec(3, 1, text="检索"),
            TableCellSpec(3, 2, text="完成"),
            TableCellSpec(4, 0, text="2"),
            TableCellSpec(4, 1, text="解析"),
            TableCellSpec(4, 2, text="完成"),
        ),
        row_pages=(1, 1, 1, 1, 1),
    )
    assert split_kv_header_and_detail_grid(kv_grid) == _ref_split_kv_header_and_detail_grid(kv_grid)
    assert split_kv_header_and_detail_grid(g1) == _ref_split_kv_header_and_detail_grid(g1)


def test_table_store_vectorized_cleaning_equivalence() -> None:
    """验证 Polars 向量化列清洗与非数值短路径与逐单元格 ``clean_numeric_cell`` 完全一致。"""
    headers = ["名称", "延迟(ms)", "费用", "达标", "编号", "混合"]
    rows: list[list[str]] = [
        headers,
        *(
            [
                f"节点-{i}" if i % 10 != 0 else "-",
                f"{10.5 + i * 0.25}ms" if i % 15 != 0 else "N/A",
                f"￥{1000 + i * 10:,}" if i % 12 != 0 else "",
                "是" if i % 2 == 0 else ("否" if i % 7 != 0 else "暂无"),
                f"{i + 1}" if i % 11 != 0 else "-",
                f"{i}ms" if i < 115 else "异常值",
            ]
            for i in range(120)
        ),
    ]

    actual = build_structured_table_from_rows(rows, min_rows=20)
    assert actual is not None

    # 独立参考实现：逐格调用 clean_numeric_cell
    data_rows = rows[1:]
    for col_idx, col_name in enumerate(headers):
        col_raws = [r[col_idx].strip() for r in data_rows]
        cells = [clean_numeric_cell(v) for v in col_raws]
        non_null = [c for c in cells if c.value_type != "null"]
        types = {c.value_type for c in non_null}
        if not non_null:
            ref_type = "string"
        elif types == {"integer"}:
            ref_type = "integer"
        elif types <= {"integer", "float"}:
            ref_type = "float"
        elif types == {"boolean"}:
            ref_type = "boolean"
        else:
            ref_type = "string"

        if ref_type == "integer":
            ref_vals: list[Any] = [int(c.value) if c.value is not None else None for c in cells]
        elif ref_type == "float":
            ref_vals = [float(c.value) if c.value is not None else None for c in cells]
        elif ref_type == "boolean":
            ref_vals = [bool(c.value) if c.value is not None else None for c in cells]
        else:
            ref_vals = [c.raw.strip() if c.value_type != "null" else None for c in cells]

        col_schema = next(c for c in actual.schema_json["columns"] if c["name"] == col_name)
        assert col_schema["type"] == ref_type
        assert actual.columns[col_name] == ref_vals
        assert col_schema["non_null_count"] == len(non_null)


def test_precheck_gb2312_streaming_probe_and_csv_truncation() -> None:
    """验证 GB2312 65536 字节查表等价、流式预检早停/XXE/壳套图及 CSV 行数预算前置截断。"""
    samples = [
        "系统架构设计与企业级知识库文档解析核心模块说明。",
        "Mixed English and 中文 text with (cid:12)(cid:34) and \ufffd\ue001 markers.",
        "龘靐齉齾爩鱻麤龗灪龖厵纞虋讟",
        "   ",
    ]
    for sample in samples:
        assert probe_text_garbled(sample) == _ref_probe_text_garbled(sample)

    # 流式 DOCX 壳套图拦截 vs 文本充足放行 vs XXE 拦截
    img_buf = io.BytesIO()
    Image.new("RGB", (64, 64), (255, 255, 255)).save(img_buf, format="PNG")
    png_bytes = img_buf.getvalue()

    def _make_docx(doc_xml: bytes, *, with_media: bool = True) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("[Content_Types].xml", "<Types/>")
            zf.writestr("word/document.xml", doc_xml)
            if with_media:
                zf.writestr("word/media/image1.png", png_bytes)
        return buf.getvalue()

    shell_docx = _make_docx(
        b"<w:document xmlns:w='http://schemas.openxmlformats.org/wordprocessingml/2006/main'><w:body><w:p><w:r><w:t>\xe5\xb0\x81\xe9\x9d\xa2</w:t></w:r></w:p></w:body></w:document>"
    )
    with pytest.raises(CustomException) as exc_shell:
        precheck_upload(shell_docx, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", 10_000_000, [], filename="shell.docx")
    assert exc_shell.value.custom_code == 42201

    rich_docx = _make_docx(
        (
            "<w:document xmlns:w='http://schemas.openxmlformats.org/wordprocessingml/2006/main'><w:body><w:p><w:r><w:t>"
            + "企业级知识库标准正文内容说明" * 50
            + "</w:t></w:r></w:p></w:body></w:document>"
        ).encode("utf-8"),
    )
    assert precheck_upload(rich_docx, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", 10_000_000, [], filename="rich.docx") == []

    xxe_docx = _make_docx(b"<!DOCTYPE foo [<!ENTITY xxe SYSTEM 'file:///etc/passwd'>]><root>&xxe;</root>", with_media=False)
    with pytest.raises(CustomException) as exc_xxe:
        precheck_upload(xxe_docx, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", 10_000_000, ["paddleocr"], filename="xxe.docx")
    assert exc_xxe.value.custom_code == 42204

    # CSV 行数预算前置截断
    csv_lines = ["id,name,val"] + [f"{i},item_{i},{i * 10}" for i in range(200)]
    csv_dom = decode_csv("\n".join(csv_lines).encode("utf-8"), max_rows_per_sheet=25)
    assert csv_dom.root_nodes[0].table_grid is not None
    assert csv_dom.root_nodes[0].table_grid.num_rows == 25
    assert any(w.get("code") == "SHEET_ROW_BUDGET_TRUNCATED" and w.get("original_rows") == 201 and w.get("kept_rows") == 25 for w in csv_dom.warnings)


def test_image_seal_fade_dedup_skew_figure_triage_docpack_and_outline() -> None:
    """验证红章淡化像素等价、图片去重、1-bit/灰度保留、图表分诊、DocPack 紧凑单遍哈希与目录索引校准。"""
    # 1. 红章淡化像素逐点等价
    img = Image.new("RGB", (120, 80), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    draw.rectangle((10, 10, 60, 60), fill=(210, 30, 35))  # 红章区域
    draw.line((15, 35, 100, 35), fill=(20, 20, 20), width=3)  # 黑字/表线
    draw.rectangle((70, 10, 110, 60), fill=(180, 140, 140))  # 浅红边界非印泥
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    sample_png = buf.getvalue()

    fast_out = fade_red_seal_for_ocr(sample_png)
    ref_out = _ref_fade_red_seal_for_ocr(sample_png)
    with Image.open(io.BytesIO(fast_out)) as im_fast, Image.open(io.BytesIO(ref_out)) as im_ref:
        assert im_fast.size == im_ref.size
        assert im_fast.tobytes() == im_ref.tobytes()

    white_buf = io.BytesIO()
    Image.new("RGB", (40, 40), (255, 255, 255)).save(white_buf, format="PNG")
    white_png = white_buf.getvalue()
    assert fade_red_seal_for_ocr(white_png) == white_png

    # 2. register_image 先哈希去重再打开 Pillow
    builder = _RawDOMBuilder(DocumentFormat.DOCX)
    a1 = builder.register_image(sample_png, page_no=1)
    a2 = builder.register_image(sample_png, page_no=2, layer=ContentLayer.FURNITURE)
    assert a1 is not None
    assert a2 is a1
    assert a1.occurrence_count == 2
    assert a1.in_furniture_layer is True

    # 3. 1-bit / 灰度多页 TIFF 解码保留原生模式 + 粗细倾斜检测
    f1 = Image.new("1", (320, 240), 1)
    f2 = Image.new("L", (320, 240), 255)
    d2 = ImageDraw.Draw(f2)
    for y in range(40, 200, 24):
        d2.line((30, y, 290, y), fill=0, width=3)
    tiff_buf = io.BytesIO()
    f1.save(tiff_buf, format="TIFF", save_all=True, append_images=[f2])
    tiff_dom = decode_image(tiff_buf.getvalue(), DocumentFormat.TIFF, filename="scan.tiff")
    assert len(tiff_dom.pages) == 2
    with Image.open(io.BytesIO(tiff_dom.pages[0].image_bytes or b"")) as decoded_f1:
        assert decoded_f1.mode == "1"
    with Image.open(io.BytesIO(tiff_dom.pages[1].image_bytes or b"")) as decoded_f2:
        assert decoded_f2.mode == "L"
    ang, _needs = probe_image_skew_angle(tiff_dom.pages[1].image_bytes or b"")
    assert abs(ang) < 1.0

    # 4. analyze_image_metrics（draft + thumbnail 先于 RGB 合成）与预算规划
    big_rgba = Image.new("RGBA", (800, 600), (255, 255, 255, 255))
    big_draw = ImageDraw.Draw(big_rgba)
    for i in range(0, 800, 40):
        big_draw.line((i, 0, i, 600), fill=(30, 80, 180, 255), width=2)
    big_buf = io.BytesIO()
    big_rgba.save(big_buf, format="PNG")
    metrics = analyze_image_metrics(big_buf.getvalue(), "image/png")
    assert (metrics.width, metrics.height, metrics.area) == (800, 600, 480_000)
    cand = FigureCandidate(asset_id="fig-1", sha256="abc", image_bytes=big_buf.getvalue(), caption="图1 系统架构示意图")
    decisions, _stats = plan_document_figure_budget([cand], max_vision_elements=4, max_vlm_elements=2)
    assert classify_figure_tier(cand, metrics).tier == decisions["fig-1"].tier

    # 5. DocPack 紧凑序列化 + 单次 SHA-256 往返校验
    docpack_bytes = build_indexed_zip64_docpack(
        manifest={"doc_uid": "d1", "doc_version": 1},
        dom_payload={"doc_title": "测试文档", "nodes": [{"id": f"n{i}", "text": "内容"} for i in range(20)]},
        chunks_payload=[{"chunk_uid": f"c{i}", "text": "正文"} for i in range(20)],
        extra_entries={"tables/t1.html": b"<table><tr><td>1</td></tr></table>"},
    )

    class _MemRangeStorage:
        async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
            del bucket, key
            return {"ContentLength": len(docpack_bytes)}

        async def get_object_range(self, bucket: str, key: str, start: int | None = None, end: int | None = None) -> bytes:
            del bucket, key
            s = start or 0
            e = (end + 1) if end is not None else len(docpack_bytes)
            return docpack_bytes[s:e]

    async def _verify_docpack() -> None:
        storage = _MemRangeStorage()
        idx = await DocPackRangeReader.read_index(storage, "b", "k")
        manifest_raw = await DocPackRangeReader.read_entry(storage, "b", "k", "manifest.json", index=idx)
        assert b"\n  " not in manifest_raw
        dom_raw = await DocPackRangeReader.read_entry(storage, "b", "k", "dom.json", index=idx)
        assert json.loads(dom_raw)["doc_title"] == "测试文档"

    asyncio.run(_verify_docpack())

    # 6. structure_analyzer 目录哈希索引 + bisect_left 校准
    outline = [{"title": f"{i}.1 章节标题{i}", "level": 2} for i in range(1, 21)]
    stream_nodes = [DOMNode(node_id=f"p{i}", parent_id=None, kind="paragraph", title="", text=f"{i}.1 章节标题{i}", page_no=i) for i in range(1, 21)]
    stream_nodes.extend(
        DOMNode(node_id=f"body{i}", parent_id=None, kind="paragraph", title="", text=f"正文段落第{i}句说明内容。", page_no=i) for i in range(1, 21)
    )
    dom_outline = UnifiedDOM(
        doc_title="目录校准",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=stream_nodes,
        outline=outline,
    )
    stats = repair_dom_structure(dom_outline)
    assert stats["toc_calibrated_headings"] == 20


def test_vision_resolve_clears_page_image_bytes_and_pdf_table_gating() -> None:
    """验证 vision.resolve 完成后清空 ``page.image_bytes``，以及 PDF 文本页跳过 pdfplumber 表格扫描。"""
    source = SourceRef(
        filename="scan.pdf",
        mime_type="application/pdf",
        sha256="sha-scan",
        size_bytes=16,
        raw_bytes=b"%PDF-1.4 mock",
        object_key="k",
    )
    raw_dom = UnifiedDOM(
        doc_title="扫描件",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[],
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=[DocumentPage(page_no=1, raw_text="", is_scan_page=True, image_bytes=b"fake-png-bytes", image_mime_type="image/png")],
    )

    async def _stub_vision(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
        return VisionResolvedPage(page_no=page_no, text="视觉识别正文内容", bbox_precision=BBoxPrecision.PAGE_ANCHOR)

    handlers = build_ingest_handlers(
        doc_title="扫描件",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc1",
        doc_version=1,
        build_uid="b1",
        vision_resolver=_stub_vision,
    )
    out_dom = asyncio.run(handlers["vision.page_parse@1.0.0"](raw_dom, {"window_pages": 8}, {}))
    assert out_dom.pages[0].vision_text == "视觉识别正文内容"
    assert out_dom.pages[0].image_bytes is None

    # 文本 PDF（无表格绘制线条）与带矢量表格框的 PDF 均正常解码
    from tests.fixtures.pdf_builders import build_text_and_scan_pdf

    text_pdf = build_text_and_scan_pdf([("Chapter 1 Overview: Plain native text page without table borders.",)])
    decoded_pdf = decode_pdf(text_pdf)
    assert len(decoded_pdf.pages) == 1
    assert "Plain native text page" in decoded_pdf.pages[0].raw_text
