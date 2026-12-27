# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:22:00
# @Author  : yangyuexiong
# @File    : quality_gate.py
"""本体冷启动结构预筛与纯代码 OntologyQualityGate 质量门禁。"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.core.enums import OntologyReviewStatus
from app.ontology.ast_evaluator import validate_ast_expression
from app.ontology.hierarchy import ConceptNode, validate_concept_hierarchy_acyclic

_NORMATIVE_CUES = (
    "应当",
    "必须",
    "不得",
    "严禁",
    "须经",
    "审批",
    "除外",
    "豁免",
    "会签",
    "流程",
    "阶段",
    "复核",
    "合规",
    "阈值",
    "简称",
    "又称",
    "定义",
    "术语",
)
_NOTICE_TITLE_CUES = (
    "放假通知",
    "普通通知",
    "活动通知",
    "聚餐通知",
    "停水通知",
    "会议纪要",
    "温馨提示",
    "公告",
)
_NUMBERED_STEP_PATTERN = re.compile(r"(?:^|\n)\s*(?:第[一二三四五六七八九十\d]+[条款节章]|\d+\.\d+|\d+\s*[、.])")


@dataclass(frozen=True, slots=True)
class QualityGateRejection:
    """质量门禁拦截项明细记录。"""

    item_kind: str
    item_code: str
    reason: str


@dataclass(slots=True)
class QualityGateReport:
    """OntologyQualityGate 校验报告。"""

    accepted_concepts: list[dict[str, Any]] = field(default_factory=list)
    accepted_links: list[dict[str, Any]] = field(default_factory=list)
    accepted_processes: list[dict[str, Any]] = field(default_factory=list)
    accepted_rules: list[dict[str, Any]] = field(default_factory=list)
    rejections: list[QualityGateRejection] = field(default_factory=list)

    @property
    def accepted_count(self) -> int:
        """返回通过门禁的总条目数。"""
        return len(self.accepted_concepts) + len(self.accepted_links) + len(self.accepted_processes) + len(self.accepted_rules)

    @property
    def rejected_count(self) -> int:
        """返回被门禁拦截的总条目数。"""
        return len(self.rejections)


def compute_clause_fingerprint(text: str) -> str:
    """计算规范化条款正文的稳定 SHA-256 指纹（忽略空白差异）。"""
    normalized = re.sub(r"\s+", "", text or "").strip()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:32]


def compute_negative_fingerprint(item_kind: str, signature: str) -> str:
    """计算被驳回误抽项的负例黑名单指纹，用于后续重抽抑制。"""
    raw = f"{item_kind.strip().lower()}::{signature.strip().lower()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def should_extract_ontology_from_content(
    *,
    title: str,
    chunk_texts: Sequence[str],
    table_headers: Sequence[Sequence[str]] = (),
) -> tuple[bool, str]:
    """纯代码结构预筛：识别制度/SOP/台账并跳过普通通知公告，避免浪费模型算力。"""
    if any(len(headers) >= 2 for headers in table_headers):
        return (True, "structured_table_headers_detected")

    combined = "\n".join(text for text in chunk_texts if text).strip()
    if not combined:
        return (False, "empty_content_skipped")

    normative_hits = sum(1 for cue in _NORMATIVE_CUES if cue in combined)
    has_numbered_clauses = bool(_NUMBERED_STEP_PATTERN.search(combined))

    if normative_hits >= 2 or (normative_hits >= 1 and has_numbered_clauses):
        return (True, f"normative_structure_detected:cues={normative_hits}")

    cleaned_title = (title or "").strip()
    if any(cue in cleaned_title for cue in _NOTICE_TITLE_CUES) and normative_hits == 0:
        return (False, "plain_notice_skipped")

    if normative_hits == 0 and not has_numbered_clauses:
        return (False, "plain_notice_skipped")

    return (True, f"procedural_structure_detected:cues={normative_hits}")


class OntologyQualityGate:
    """纯代码可执行本体质量门禁：拦截无出处幻觉、非法表达式、循环继承与拉黑负例，强制默认 ADVISORY。"""

    def validate(
        self,
        *,
        concepts: Sequence[Mapping[str, Any]] = (),
        links: Sequence[Mapping[str, Any]] = (),
        processes: Sequence[Mapping[str, Any]] = (),
        rules: Sequence[Mapping[str, Any]] = (),
        valid_doc_uids: frozenset[str] = frozenset(),
        blacklisted_fingerprints: frozenset[str] = frozenset(),
    ) -> QualityGateReport:
        """执行全量结构与出处门禁校验并返回放行集合与拦截清单。"""
        report = QualityGateReport()
        accepted_concept_codes: set[str] = set()
        concept_nodes: list[ConceptNode] = []

        for raw in concepts:
            item = dict(raw)
            code = str(item.get("concept_code") or "").strip()
            label = str(item.get("canonical_label") or "").strip()
            doc_uid = str(item.get("source_doc_uid") or "").strip()
            evidence_refs = [str(ref).strip() for ref in (item.get("evidence_refs") or []) if str(ref).strip()]

            if not code or not label:
                report.rejections.append(QualityGateRejection("concept", code or "<empty>", "missing_code_or_label"))
                continue
            if not doc_uid or (valid_doc_uids and doc_uid not in valid_doc_uids) or not evidence_refs:
                report.rejections.append(QualityGateRejection("concept", code, "ungrounded_missing_provenance"))
                continue
            neg_fp = compute_negative_fingerprint("concept", f"{code}:{label}")
            if neg_fp in blacklisted_fingerprints:
                report.rejections.append(QualityGateRejection("concept", code, "blacklisted_negative_example"))
                continue

            item["review_status"] = OntologyReviewStatus.ADVISORY.value
            report.accepted_concepts.append(item)
            accepted_concept_codes.add(code)
            concept_nodes.append(
                ConceptNode(
                    concept_uid=str(item.get("concept_uid") or code),
                    name=label,
                    parent_concept_uid=str(item["parent_concept_uid"]) if item.get("parent_concept_uid") else None,
                    relation_kind=str(item.get("relation_kind") or "is_a"),
                ),
            )

        if concept_nodes:
            try:
                validate_concept_hierarchy_acyclic(concept_nodes)
            except ValueError as exc:
                # 若存在环，剔除带 parent_concept_uid 的节点确保无环
                report.rejections.append(QualityGateRejection("concept", "*", f"hierarchy_cycle:{exc}"))
                report.accepted_concepts = [c for c in report.accepted_concepts if not c.get("parent_concept_uid")]
                accepted_concept_codes = {str(c["concept_code"]) for c in report.accepted_concepts}

        for raw in links:
            item = dict(raw)
            src = str(item.get("source_type") or "").strip()
            rel = str(item.get("relation") or "").strip()
            dst = str(item.get("target_type") or "").strip()
            doc_uid = str(item.get("source_doc_uid") or "").strip()
            evidence_refs = [str(ref).strip() for ref in (item.get("evidence_refs") or []) if str(ref).strip()]
            link_key = f"{src}-{rel}->{dst}"

            if not src or not rel or not dst:
                report.rejections.append(QualityGateRejection("link", link_key, "dangling_link_endpoint"))
                continue
            if not doc_uid or (valid_doc_uids and doc_uid not in valid_doc_uids) or not evidence_refs:
                report.rejections.append(QualityGateRejection("link", link_key, "ungrounded_missing_provenance"))
                continue
            neg_fp = compute_negative_fingerprint("link", link_key)
            if neg_fp in blacklisted_fingerprints:
                report.rejections.append(QualityGateRejection("link", link_key, "blacklisted_negative_example"))
                continue

            item["review_status"] = OntologyReviewStatus.ADVISORY.value
            report.accepted_links.append(item)

        for raw in processes:
            item = dict(raw)
            p_code = str(item.get("process_code") or "").strip()
            p_name = str(item.get("name") or "").strip()
            doc_uid = str(item.get("source_doc_uid") or "").strip()
            evidence_refs = [str(ref).strip() for ref in (item.get("evidence_refs") or []) if str(ref).strip()]
            stages = list(item.get("stages_json") or [])

            if not p_code or not p_name or not stages:
                report.rejections.append(QualityGateRejection("process", p_code or "<empty>", "missing_process_structure"))
                continue
            if not doc_uid or (valid_doc_uids and doc_uid not in valid_doc_uids) or not evidence_refs:
                report.rejections.append(QualityGateRejection("process", p_code, "ungrounded_missing_provenance"))
                continue
            neg_fp = compute_negative_fingerprint("process", p_code)
            if neg_fp in blacklisted_fingerprints:
                report.rejections.append(QualityGateRejection("process", p_code, "blacklisted_negative_example"))
                continue

            item["review_status"] = OntologyReviewStatus.ADVISORY.value
            report.accepted_processes.append(item)

        for raw in rules:
            item = dict(raw)
            r_code = str(item.get("rule_code") or item.get("subject_ref") or "").strip()
            doc_uid = str(item.get("doc_uid") or "").strip()
            evidence_refs = [str(ref).strip() for ref in (item.get("evidence_refs_json") or item.get("evidence_refs") or []) if str(ref).strip()]

            if not doc_uid or (valid_doc_uids and doc_uid not in valid_doc_uids) or not evidence_refs:
                report.rejections.append(QualityGateRejection("rule", r_code or "<empty>", "ungrounded_missing_provenance"))
                continue

            expr_payload = item.get("expression_ast_json")
            expr_str = ""
            if isinstance(expr_payload, Mapping):
                expr_str = str(expr_payload.get("expr") or "").strip()
            elif isinstance(expr_payload, str):
                expr_str = expr_payload.strip()

            if expr_str:
                ok, err = validate_ast_expression(expr_str)
                if not ok:
                    report.rejections.append(QualityGateRejection("rule", r_code or "<empty>", f"invalid_ast_expression:{err}"))
                    continue

            clause_fp = str(item.get("source_clause_fingerprint") or "")
            neg_fp = compute_negative_fingerprint("rule", f"{r_code}:{expr_str or clause_fp}")
            if neg_fp in blacklisted_fingerprints or (clause_fp and clause_fp in blacklisted_fingerprints):
                report.rejections.append(QualityGateRejection("rule", r_code or "<empty>", "blacklisted_negative_example"))
                continue

            item["review_status"] = OntologyReviewStatus.ADVISORY.value
            report.accepted_rules.append(item)

        return report


__all__ = [
    "OntologyQualityGate",
    "QualityGateRejection",
    "QualityGateReport",
    "compute_clause_fingerprint",
    "compute_negative_fingerprint",
    "should_extract_ontology_from_content",
]
