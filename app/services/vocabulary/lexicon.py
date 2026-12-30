# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:25:00
# @Author  : yangyuexiong
# @File    : lexicon.py
"""vocabulary 域查询期受控同义词扩展、通用结构候选抽词与审核闭环服务（零索引重建）。"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, DocumentLifecycleStatus, OntologyReviewStatus
from app.documents.precheck import spec_diff_veto
from app.integrations.storage import RustFSClient
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocument
from app.models.ontology import KbConcept
from app.models.taxonomy import KbTableMeta
from app.services.access import record_audit_log
from app.services.publication.chunk_loader import load_build_chunks, load_builds_chunks_map
from app.services.vocabulary.packages import resolve_kb_inherited_ids
from app.services.vocabulary.tags import (
    bulk_upsert_lexicon_concepts,
    make_tag_concept_code,
    query_active_lexicon_concepts,
    upsert_kb_synonym_concept,
)
from app.utils.uuid_tools import generate_uuid7

LEXICON_TERM_DIMENSION = "lexicon_term"
LEXICON_SYNONYM_DIMENSION = "lexicon_synonym"

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)
_CERTIFIED_STATUSES: frozenset[str] = frozenset(
    {
        OntologyReviewStatus.ENFORCED.value,
        OntologyReviewStatus.APPROVED.value,
    },
)

_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]{2,}")
_ENGLISH_TERM_PATTERN = re.compile(r"\b[A-Za-z][A-Za-z0-9_-]{1,31}\b")
_ENGLISH_COLLOCATION_PATTERN = re.compile(r"\b([A-Za-z]{3,16})\s+([A-Za-z]{3,16})\b")
_INLINE_ALIAS_PATTERN = re.compile(
    r"(?P<full>[#0-9A-Za-z\u4e00-\u9fff]{2,24})\s*[（(]\s*(?:简称|又称|即|英文|缩写)?\s*[:：]?\s*"
    r"(?P<alias>[A-Za-z][A-Za-z0-9/_-]{1,23}|[#0-9A-Za-z\u4e00-\u9fff]{2,16})\s*[）)]",
)
_REVERSE_INLINE_ALIAS_PATTERN = re.compile(
    r"(?<![A-Za-z0-9])(?P<alias>[A-Za-z][A-Za-z0-9/_-]{1,23})\s*[（(]\s*(?P<full>[\u4e00-\u9fff]{2,20})\s*[）)]",
)
_INLINE_FULL_SPLIT_PATTERN = re.compile(
    r"(?:必须|应当|应该|需要|可以|不得|严禁|启用|采用|使用|遵循|遵守|实施|执行|开展|进行|定期|完成|建立|部署|配置|提供|支持|保障|包含|包括|通过|按照|根据|称为|叫做|所谓|[与和及或对将把由从到在为是并其该本此])",
)

_GLOSSARY_SECTION_PATTERN = re.compile(
    r"(?:术语和定义|术语与定义|符号与缩略语|缩略语|名词解释|术语定义|glossary|terms\s+and\s+definitions|abbreviations)",
    re.IGNORECASE,
)
_GLOSSARY_PAREN_LINE_PATTERN = re.compile(
    r"^\s*(?:\d+(?:\.\d+)*\s+|[-*•·]\s+)?(?P<term>[#0-9A-Za-z\u4e00-\u9fff/_-]{2,24})\s*"
    r"[（(]\s*(?:简称|又称|即|英文|缩写)?\s*[:：]?\s*"
    r"(?P<alias>[A-Za-z][A-Za-z0-9/_-]{1,23}|[#0-9A-Za-z\u4e00-\u9fff/_-]{2,16})\s*[）)]"
    r"\s*(?:[:：—–-]\s*|\s+)?(?P<defn>.*)$",
)
_GLOSSARY_DASH_LINE_PATTERN = re.compile(
    r"^\s*(?:\d+(?:\.\d+)*\s+|[-*•·]\s+)?(?P<alias>[A-Za-z][A-Za-z0-9/_-]{1,23})\s*"
    r"(?:[—–\-]+|[:：])\s*(?P<term>[\u4e00-\u9fff]{2,24})(?:\s*[:：—–-]\s*(?P<defn>.*))?$",
)
_GLOSSARY_COLON_LINE_PATTERN = re.compile(
    r"^\s*(?:\d+(?:\.\d+)*\s+|[-*•·]\s+)?(?P<term>[\u4e00-\u9fff]{2,24})\s*[:：]\s*(?P<defn>.+)$",
)
_GLOSSARY_DEFN_SHORT_ALIAS_PATTERN = re.compile(
    r"(?:[（(]\s*(?:简称|又称|缩写|英文简称)\s*[:：]?\s*(?P<alias1>[A-Za-z][A-Za-z0-9/_-]{1,23}|[\u4e00-\u9fff]{2,12})\s*[）)]"
    r"|(?:简称|又称|缩写为?)\s*[:：]?\s*[“\"「]?(?P<alias2>[A-Za-z][A-Za-z0-9/_-]{1,23}|[\u4e00-\u9fff]{2,12})[”\"」]?)",
)
_TABLE_HEADER_ALIAS_PATTERN = re.compile(
    r"^(?P<left>[\u4e00-\u9fff]{2,20})\s*[（(]\s*(?P<right>[A-Za-z][A-Za-z0-9/_-]{1,23}|[\u4e00-\u9fff]{2,12})\s*[）)]$",
)
_TABLE_HEADER_REVERSE_PATTERN = re.compile(
    r"^(?P<left>[A-Za-z][A-Za-z0-9/_-]{1,23})\s*[（(]\s*(?P<right>[\u4e00-\u9fff]{2,20})\s*[）)]$",
)
_TABLE_UNIT_LABELS: frozenset[str] = frozenset(
    {
        "kv",
        "v",
        "mv",
        "ka",
        "a",
        "ma",
        "mw",
        "kw",
        "w",
        "mva",
        "kva",
        "hz",
        "mhz",
        "ghz",
        "mpa",
        "kpa",
        "pa",
        "mm",
        "cm",
        "m",
        "km",
        "kg",
        "g",
        "mg",
        "s",
        "ms",
        "min",
        "h",
        "°c",
        "℃",
        "%",
        "db",
        "kb",
        "mb",
        "gb",
        "tb",
        "次",
        "个",
        "台",
        "项",
    },
)

_CJK_BOUNDARY_STOP_CHARS: frozenset[str] = frozenset(
    "的一是在不了和与及或有将应可按由从到以等中内下上并其该本此不被把于各所第条款项章节篇对为之而也且即若则因故但只已未曾正很更最都全每任何某些",
)
_CJK_COMMON_STOP_WORDS: frozenset[str] = frozenset(
    {
        "以上",
        "以下",
        "以及",
        "其中",
        "其他",
        "相关",
        "进行",
        "通过",
        "使用",
        "要求",
        "规定",
        "内容",
        "方式",
        "情况",
        "部门",
        "人员",
        "工作",
        "应当",
        "需要",
        "可以",
        "必须",
        "不得",
        "如果",
        "按照",
        "根据",
        "包括",
        "如下",
        "具体",
        "执行",
        "处理",
        "确保",
        "完成",
        "提供",
        "支持",
        "避免",
        "防止",
    },
)
_ENGLISH_STOP_WORDS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "that",
        "this",
        "from",
        "into",
        "your",
        "will",
        "must",
        "shall",
        "should",
        "when",
        "where",
        "which",
        "have",
        "been",
        "are",
        "was",
        "were",
        "not",
        "all",
        "any",
        "can",
        "may",
        "use",
        "used",
        "using",
        "per",
        "via",
        "see",
        "note",
        "section",
        "chapter",
        "table",
        "page",
    },
)


def compute_synonym_pair_fingerprint(canonical: str, alias: str) -> str:
    """计算同义词对的顺序无关规范化 SHA-256 负例指纹。"""
    norm_a = re.sub(r"\s+", "", canonical.strip()).lower()
    norm_b = re.sub(r"\s+", "", alias.strip()).lower()
    left, right = sorted((norm_a, norm_b))
    return hashlib.sha256(f"{left}::{right}".encode()).hexdigest()


def _clean_inline_full_term(raw_full: str) -> str:
    """剥离行内简称括号前的连词与动词短语，精确截取紧邻括号的核心名词术语。"""
    cleaned = raw_full.strip()
    if not cleaned:
        return ""
    if any(ch in cleaned for ch in ("#", "0", "1", "2", "3", "4", "5", "6", "7", "8", "9")):
        return cleaned[:32]
    parts = [part.strip() for part in _INLINE_FULL_SPLIT_PATTERN.split(cleaned) if part.strip()]
    candidate = parts[-1] if parts else cleaned
    candidate = candidate.strip("的了")
    if len(candidate) < 2:
        return cleaned if len(cleaned) <= 12 else ""
    return candidate[:32]


def _is_valid_cjk_candidate(term: str, *, min_len: int, max_len: int) -> bool:
    """校验中文多字候选词条是否满足长度、非停用边界及非纯叠字条件。"""
    if len(term) < min_len or len(term) > max_len:
        return False
    if term in _CJK_COMMON_STOP_WORDS:
        return False
    if term[0] in _CJK_BOUNDARY_STOP_CHARS or term[-1] in _CJK_BOUNDARY_STOP_CHARS:
        return False
    return len(set(term)) > 1


def _is_valid_english_term(token: str) -> bool:
    """筛选具备领域辨识度的英文缩写、复合术语或技术词。"""
    cleaned = token.strip()
    if len(cleaned) < 2 or len(cleaned) > 32:
        return False
    lowered = cleaned.lower()
    if lowered in _ENGLISH_STOP_WORDS:
        return False
    if cleaned.isupper() and len(cleaned) >= 2:
        return True
    if any(ch in cleaned for ch in ("-", "_")) or any(ch.isdigit() for ch in cleaned):
        return True
    return any(ch.isupper() for ch in cleaned[1:])


def _term_appears_in_query(term: str, query_lower: str) -> bool:
    """判断单个词条是否在查询语句中命中（对纯英文短词施加词边界保护）。"""
    needle = term.strip().lower()
    if not needle:
        return False
    if needle.isascii() and needle.isalnum():
        return bool(re.search(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])", query_lower))
    return needle in query_lower


def _extract_corpus_terms_and_synonyms(
    chunk_texts: list[tuple[str, str]],
    *,
    min_freq: int = 2,
    max_terms: int = 500,
    min_term_len: int = 2,
    max_term_len: int = 8,
) -> tuple[list[tuple[str, int]], dict[str, list[str]]]:
    """基于纯标准库算法从活跃切块语料中提取高频领域词条、搭配与行内同义缩写对。"""
    cjk_tf: Counter[str] = Counter()
    eng_tf: Counter[str] = Counter()
    colloc_tf: Counter[str] = Counter()
    synonym_pairs: dict[str, set[str]] = {}

    effective_min_len = max(2, int(min_term_len))
    effective_max_len = max(effective_min_len, min(int(max_term_len), 12))

    for _, raw_text in chunk_texts:
        if not raw_text or not raw_text.strip():
            continue

        for match in _INLINE_ALIAS_PATTERN.finditer(raw_text):
            full_term = _clean_inline_full_term(match.group("full"))
            alias = match.group("alias").strip()
            if (
                full_term
                and alias
                and full_term != alias
                and alias.lower() not in _TABLE_UNIT_LABELS
                and len(full_term) <= 128
                and len(alias) <= 128
                and not spec_diff_veto(full_term, alias)
            ):
                synonym_pairs.setdefault(full_term, set()).add(alias)

        for run_match in _CJK_RUN_PATTERN.finditer(raw_text):
            for segment in re.split(f"[{re.escape(''.join(_CJK_BOUNDARY_STOP_CHARS))}]", run_match.group(0)):
                seg_len = len(segment)
                if seg_len < effective_min_len:
                    continue
                max_n = min(effective_max_len, seg_len)
                for gram_len in range(effective_min_len, max_n + 1):
                    for start in range(seg_len - gram_len + 1):
                        candidate = segment[start : start + gram_len]
                        if _is_valid_cjk_candidate(candidate, min_len=effective_min_len, max_len=effective_max_len):
                            cjk_tf[candidate] += 1

        for eng_match in _ENGLISH_TERM_PATTERN.finditer(raw_text):
            token = eng_match.group(0)
            if _is_valid_english_term(token):
                eng_tf[token] += 1

        for colloc_match in _ENGLISH_COLLOCATION_PATTERN.finditer(raw_text):
            left = colloc_match.group(1).lower()
            right = colloc_match.group(2).lower()
            if left in _ENGLISH_STOP_WORDS or right in _ENGLISH_STOP_WORDS:
                continue
            colloc_tf[f"{left} {right}"] += 1

    qualified_cjk = {term: freq for term, freq in cjk_tf.items() if freq >= min_freq}
    cjk_by_len_desc = sorted(qualified_cjk.keys(), key=lambda item: (-len(item), -qualified_cjk[item], item))
    kept_cjk: dict[str, int] = {}
    for candidate in cjk_by_len_desc:
        cand_freq = qualified_cjk[candidate]
        subsumed = False
        for longer_term, longer_freq in kept_cjk.items():
            if len(longer_term) > len(candidate) and candidate in longer_term and cand_freq <= int(longer_freq * 1.05):
                subsumed = True
                break
        if not subsumed:
            kept_cjk[candidate] = cand_freq

    combined: dict[str, int] = {}
    for term, freq in kept_cjk.items():
        combined[term] = max(combined.get(term, 0), freq)
    for term, freq in eng_tf.items():
        if freq >= min_freq:
            combined[term] = max(combined.get(term, 0), freq)
    for term, freq in colloc_tf.items():
        if freq >= min_freq:
            combined[term] = max(combined.get(term, 0), freq)

    for full_term, aliases in synonym_pairs.items():
        combined.setdefault(full_term, max(min_freq, cjk_tf.get(full_term, 1)))
        for alias in aliases:
            combined.setdefault(alias, max(min_freq, eng_tf.get(alias, cjk_tf.get(alias, 1))))

    ranked = sorted(
        ((term, freq) for term, freq in combined.items() if 1 < len(term) <= 128),
        key=lambda item: (-item[1], -len(item[0]), item[0]),
    )[: max(1, int(max_terms))]

    normalized_synonyms = {term: sorted(aliases) for term, aliases in sorted(synonym_pairs.items()) if aliases}
    return ranked, normalized_synonyms


async def upsert_kb_synonym(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    canonical_term: str,
    aliases: list[str],
    dimension: str = LEXICON_SYNONYM_DIMENSION,
    doc_freq: int = 1,
    review_status: str = OntologyReviewStatus.ENFORCED.value,
    description: str | None = None,
    auto_commit: bool = True,
) -> KbConcept:
    """幂等写入或更新知识库同义词映射记录（基于 ``KbConcept`` 表，自动执行 ``spec_diff_veto``）。"""
    return await upsert_kb_synonym_concept(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        canonical_term=canonical_term,
        aliases=aliases,
        dimension=dimension,
        doc_freq=doc_freq,
        review_status=review_status,
        description=description,
        auto_commit=auto_commit,
    )


async def bootstrap_corpus_lexicon(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    min_freq: int = 2,
    max_terms: int = 500,
    min_term_len: int = 2,
    max_term_len: int = 8,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """扫描租户知识库活跃构建 DocPack 语料，确定性、幂等提取高频领域词条与行内同义词并写入 ``KbConcept``。"""
    active_docs = list(
        (
            await db.execute(
                select(KbDocument.doc_uid, KbDocument.active_build_uid).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                    KbDocument.active_version > 0,
                ),
            )
        ).all(),
    )
    active_doc_uids = [str(doc_uid) for doc_uid, _ in active_docs]
    pointer_map: dict[str, str] = {}
    if active_doc_uids:
        for p_uid, p_bld in (
            await db.execute(
                select(KbActivePointer.doc_uid, KbActivePointer.active_build_uid)
                .where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid.in_(active_doc_uids),
                )
                .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc()),
            )
        ).all():
            if p_uid not in pointer_map and p_bld:
                pointer_map[str(p_uid)] = str(p_bld)

    active_build_pairs = {(str(doc_uid), str(eff_bld)) for doc_uid, legacy_bld in active_docs if (eff_bld := (pointer_map.get(str(doc_uid)) or legacy_bld))}
    active_build_uids = sorted({build_uid for _, build_uid in active_build_pairs})

    chunk_texts: list[tuple[str, str]] = []
    if active_build_uids:
        owns_storage = storage_client is None
        storage = storage_client or RustFSClient.from_settings(settings or get_config())
        try:
            chunks_by_build = await load_builds_chunks_map(
                db,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                build_uids=active_build_uids,
            )
        finally:
            if owns_storage:
                await storage.close()

        for doc_uid, build_uid in sorted(active_build_pairs):
            for chunk in chunks_by_build.get(build_uid, []):
                combined_text = f"{chunk.doc_title or ''}\n{chunk.chunk_text or ''}".strip()
                if combined_text:
                    chunk_texts.append((doc_uid, combined_text))

    extracted_terms, extracted_synonyms = _extract_corpus_terms_and_synonyms(
        chunk_texts,
        min_freq=min_freq,
        max_terms=max_terms,
        min_term_len=min_term_len,
        max_term_len=max_term_len,
    )

    created_terms, updated_terms, upserted_synonyms = await bulk_upsert_lexicon_concepts(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        term_dimension=LEXICON_TERM_DIMENSION,
        synonym_dimension=LEXICON_SYNONYM_DIMENSION,
        extracted_terms=extracted_terms,
        extracted_synonyms=extracted_synonyms,
    )

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "scanned_docs": len(active_build_pairs),
        "scanned_chunks": len(chunk_texts),
        "extracted_terms": len(extracted_terms),
        "upserted_terms": created_terms + updated_terms,
        "created_terms": created_terms,
        "updated_terms": updated_terms,
        "extracted_synonyms": len(extracted_synonyms),
        "upserted_synonyms": upserted_synonyms,
        "sample_terms": [term for term, _ in extracted_terms[:20]],
    }


def _add_synonym_edge(mapping: dict[str, list[str]], source: str, target: str) -> None:
    """向同义词映射表安全追加一条去重且通过 ``spec_diff_veto`` 的展开边。"""
    src = source.strip()
    dst = target.strip()
    if not src or not dst or src == dst:
        return
    if spec_diff_veto(src, dst):
        return
    bucket = mapping.setdefault(src, [])
    if dst not in bucket:
        bucket.append(dst)


async def _load_merged_lexicon_rows(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    inherited_kb_ids: Sequence[str] | None = None,
    include_advisory: bool = False,
) -> list[KbConcept]:
    """按 base -> local 顺序加载并合并受控词库记录（同维度同规范词本库覆盖公共模板库）。"""
    resolved_inherited = (
        list(await resolve_kb_inherited_ids(db, tenant_id=tenant_id, kb_id=kb_id))
        if inherited_kb_ids is None
        else [str(kid).strip() for kid in inherited_kb_ids if str(kid).strip() and str(kid).strip() != kb_id]
    )
    target_kbs = list(dict.fromkeys([*resolved_inherited, kb_id]))
    merged: dict[tuple[str, str], KbConcept] = {}
    for target_kb in target_kbs:
        rows = await query_active_lexicon_concepts(
            db,
            tenant_id=tenant_id,
            kb_id=target_kb,
            include_advisory=include_advisory,
        )
        for row in rows:
            key = (str(row.dimension or ""), str(row.canonical_label or "").strip())
            if key[1]:
                merged[key] = row
    return list(merged.values())


async def load_kb_synonyms(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    inherited_kb_ids: Sequence[str] | None = None,
    include_advisory: bool = False,
) -> dict[str, list[str]]:
    """加载当前知识库及继承模板库的生效同义词映射（默认仅含 ENFORCED/APPROVED，本库覆盖公共库）。"""
    merged_rows = await _load_merged_lexicon_rows(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        inherited_kb_ids=inherited_kb_ids,
        include_advisory=include_advisory,
    )
    if not merged_rows:
        return {}

    by_uid: dict[str, KbConcept] = {row.concept_uid: row for row in merged_rows}
    synonyms: dict[str, list[str]] = {}

    for row in merged_rows:
        canonical = str(row.canonical_label or "").strip()
        if not canonical:
            continue

        group_terms: list[str] = [canonical]
        for raw_alias in row.aliases_json or []:
            cleaned = str(raw_alias).strip()
            if cleaned and cleaned not in group_terms and not spec_diff_veto(canonical, cleaned):
                group_terms.append(cleaned)

        if row.merged_into_concept_uid is not None:
            target_row = by_uid.get(row.merged_into_concept_uid)
            if target_row is not None:
                target_name = str(target_row.canonical_label or "").strip()
                if target_name and target_name not in group_terms and not spec_diff_veto(canonical, target_name):
                    group_terms.append(target_name)

        if len(group_terms) < 2:
            continue

        for src in group_terms:
            for dst in group_terms:
                if src != dst:
                    _add_synonym_edge(synonyms, src, dst)

    return synonyms


async def match_certified_terms_for_query(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    query_text: str,
    inherited_kb_ids: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """匹配查询文本中出现的已转正（ENFORCED/APPROVED）受控术语及其权威释义。"""
    if not query_text or not query_text.strip():
        return []
    query_lower = query_text.lower()
    merged_rows = await _load_merged_lexicon_rows(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        inherited_kb_ids=inherited_kb_ids,
        include_advisory=False,
    )
    matched_items: list[dict[str, Any]] = []
    seen_canonical: set[str] = set()

    for row in merged_rows:
        canonical = str(row.canonical_label or "").strip()
        if not canonical or canonical in seen_canonical:
            continue
        aliases = [str(a).strip() for a in (row.aliases_json or []) if str(a).strip() and str(a).strip() != canonical]
        attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
        definition = str(attrs.get("description") or attrs.get("definition") or "").strip()
        if not aliases and not definition and row.dimension == LEXICON_TERM_DIMENSION:
            continue

        hit_token: str | None = None
        for token in (canonical, *aliases):
            if _term_appears_in_query(token, query_lower):
                hit_token = token
                break
        if hit_token is None:
            continue

        seen_canonical.add(canonical)
        matched_items.append(
            {
                "concept_uid": row.concept_uid,
                "canonical_name": canonical,
                "matched_text": hit_token,
                "aliases": aliases,
                "dimension": str(row.dimension or ""),
                "definition": definition,
                "source_kb_id": row.kb_id,
            },
        )

    matched_items.sort(key=lambda item: (-len(str(item["matched_text"])), str(item["canonical_name"])))
    return matched_items


def _extract_table_column_labels(tbl: KbTableMeta) -> list[str]:
    """从 ``KbTableMeta.schema_json``（及可选 ``columns_json``）提取原始中文/英文表头列名。"""
    labels: list[str] = []
    schema = tbl.schema_json if isinstance(tbl.schema_json, dict) else {}
    raw_columns = schema.get("columns")
    if isinstance(raw_columns, list):
        for col_entry in raw_columns:
            if isinstance(col_entry, str) and col_entry.strip():
                labels.append(col_entry.strip())
            elif isinstance(col_entry, dict):
                for key in ("original_name", "name", "column"):
                    val = str(col_entry.get(key) or "").strip()
                    if val:
                        labels.append(val)
    raw_col_names = schema.get("column_names")
    if isinstance(raw_col_names, list):
        for item in raw_col_names:
            val = str(item).strip()
            if val:
                labels.append(val)

    legacy_cols = getattr(tbl, "columns_json", None)
    if isinstance(legacy_cols, list):
        for item in legacy_cols:
            if isinstance(item, str) and item.strip():
                labels.append(item.strip())
            elif isinstance(item, dict):
                for key in ("original_name", "name", "column"):
                    val = str(item.get(key) or "").strip()
                    if val:
                        labels.append(val)
    return list(dict.fromkeys(labels))


def _extract_pairs_from_glossary_text(text: str) -> list[tuple[str, str, str]]:
    """从术语定义/缩略语章节文本中抽取 ``(canonical, alias, definition)`` 三元组。"""
    extracted: list[tuple[str, str, str]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or len(line) < 4:
            continue

        paren_match = _GLOSSARY_PAREN_LINE_PATTERN.match(line)
        if paren_match is not None:
            term = paren_match.group("term").strip()
            alias = paren_match.group("alias").strip()
            defn = paren_match.group("defn").strip()[:300]
            if term and alias and term.lower() != alias.lower():
                extracted.append((term, alias, defn))
                continue

        dash_match = _GLOSSARY_DASH_LINE_PATTERN.match(line)
        if dash_match is not None:
            alias = dash_match.group("alias").strip()
            term = dash_match.group("term").strip()
            defn = str(dash_match.group("defn") or "").strip()[:300]
            if term and alias and term.lower() != alias.lower():
                extracted.append((term, alias, defn))
                continue

        colon_match = _GLOSSARY_COLON_LINE_PATTERN.match(line)
        if colon_match is not None:
            term = colon_match.group("term").strip()
            defn = colon_match.group("defn").strip()[:300]
            short_match = _GLOSSARY_DEFN_SHORT_ALIAS_PATTERN.search(defn)
            if short_match is not None:
                alias = (short_match.group("alias1") or short_match.group("alias2") or "").strip()
                if term and alias and term.lower() != alias.lower():
                    extracted.append((term, alias, defn))
    return extracted


async def _load_rejected_fingerprints(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> set[str]:
    """加载目标知识库已驳回同义词的负例指纹集合（支持文档换版后持续拦截）。"""
    rows = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    rejected_fps: set[str] = set()
    for row in rows:
        attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
        stored = attrs.get("rejected_fingerprints")
        if isinstance(stored, list):
            for fp in stored:
                cleaned = str(fp).strip()
                if cleaned:
                    rejected_fps.add(cleaned)
        if row.review_status == OntologyReviewStatus.REJECTED.value:
            canonical = str(row.canonical_label or "").strip()
            for alias in row.aliases_json or []:
                clean_alias = str(alias).strip()
                if canonical and clean_alias:
                    rejected_fps.add(compute_synonym_pair_fingerprint(canonical, clean_alias))
            if row.source_clause_fingerprint:
                rejected_fps.add(str(row.source_clause_fingerprint).strip())
    return rejected_fps


async def extract_document_synonym_candidates(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str | None = None,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """从单篇文档的术语章节、行内括号简称与表格表头抽取候选同义词进入 ``ADVISORY`` 待审池。

    强制经 ``spec_diff_veto`` 与负例指纹双护栏过滤，且绝不覆盖或降级既有 ``ENFORCED``/``APPROVED`` 词条。
    """
    eff_build_uid = build_uid
    if not eff_build_uid:
        eff_build_uid = (
            await db.execute(
                select(KbActivePointer.active_build_uid)
                .where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid == doc_uid,
                )
                .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()
    if not eff_build_uid:
        eff_build_uid = (
            await db.execute(
                select(KbDocument.active_build_uid).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                ),
            )
        ).scalar_one_or_none()

    # 1. 读取切块文本（优先 PG KbChunkEvidence，缺失时回退 DocPack Range 读取）
    ev_stmt = select(KbChunkEvidence).where(
        KbChunkEvidence.tenant_id == tenant_id,
        KbChunkEvidence.kb_id == kb_id,
        KbChunkEvidence.doc_uid == doc_uid,
    )
    if eff_build_uid:
        ev_stmt = ev_stmt.where(KbChunkEvidence.build_uid == eff_build_uid)
    ev_rows = list((await db.execute(ev_stmt.order_by(KbChunkEvidence.chunk_index.asc()))).scalars().all())

    chunk_items: list[tuple[str, str, str]] = [
        (str(row.doc_title or ""), str(row.heading_path or ""), str(row.resolved_raw_text or row.chunk_text or "")) for row in ev_rows
    ]
    if not chunk_items and eff_build_uid:
        owns_storage = storage_client is None
        storage = storage_client or RustFSClient.from_settings(settings or get_config())
        try:
            loaded_chunks = await load_build_chunks(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                build_uid=eff_build_uid,
                doc_uid=doc_uid,
                storage=storage,
                settings=settings,
            )
        finally:
            if owns_storage:
                await storage.close()
        chunk_items = [(str(chunk.doc_title or ""), str(chunk.heading_path or ""), str(chunk.raw_text or chunk.chunk_text or "")) for chunk in loaded_chunks]

    # 2. 读取结构化表格表头
    tbl_stmt = select(KbTableMeta).where(
        KbTableMeta.tenant_id == tenant_id,
        KbTableMeta.kb_id == kb_id,
        KbTableMeta.doc_uid == doc_uid,
    )
    if eff_build_uid:
        tbl_stmt = tbl_stmt.where(KbTableMeta.build_uid == eff_build_uid)
    tables = list((await db.execute(tbl_stmt.order_by(KbTableMeta.id.asc()))).scalars().all())

    # 3. 三源跨行业通用结构抽取：(canonical, alias, definition, source_kind)
    raw_candidates: list[tuple[str, str, str, str]] = []
    for doc_title, heading_path, text in chunk_items:
        if not text.strip():
            continue
        is_glossary = bool(_GLOSSARY_SECTION_PATTERN.search(f"{doc_title}\n{heading_path}"))
        if is_glossary:
            for canonical, alias, defn in _extract_pairs_from_glossary_text(text):
                raw_candidates.append((canonical, alias, defn, "glossary_section"))

        for match in _INLINE_ALIAS_PATTERN.finditer(text):
            full_term = _clean_inline_full_term(match.group("full"))
            alias = match.group("alias").strip()
            if full_term and alias:
                raw_candidates.append((full_term, alias, "", "inline_alias"))

        for match in _REVERSE_INLINE_ALIAS_PATTERN.finditer(text):
            full_term = match.group("full").strip()
            alias = match.group("alias").strip()
            if full_term and alias:
                raw_candidates.append((full_term, alias, "", "inline_alias"))

    for tbl in tables:
        for col_label in _extract_table_column_labels(tbl):
            fwd = _TABLE_HEADER_ALIAS_PATTERN.match(col_label)
            if fwd is not None:
                left = fwd.group("left").strip()
                right = fwd.group("right").strip()
                if right.lower() not in _TABLE_UNIT_LABELS:
                    raw_candidates.append((left, right, "", "table_header"))
                continue
            rev = _TABLE_HEADER_REVERSE_PATTERN.match(col_label)
            if rev is not None:
                left = rev.group("left").strip()
                right = rev.group("right").strip()
                if left.lower() not in _TABLE_UNIT_LABELS:
                    raw_candidates.append((right, left, "", "table_header"))

    # 4. 经过 Spec-Diff Veto 与负例指纹过滤
    rejected_fps = await _load_rejected_fingerprints(db, tenant_id=tenant_id, kb_id=kb_id)
    vetoed_items: list[dict[str, str]] = []
    seen_veto_pairs: set[tuple[str, str]] = set()
    suppressed_rejected_count = 0

    grouped_surviving: dict[str, dict[str, Any]] = {}
    for raw_canonical, raw_alias, raw_defn, source_kind in raw_candidates:
        canonical = raw_canonical.strip()
        alias = raw_alias.strip()
        if not canonical or not alias or canonical.lower() == alias.lower():
            continue
        if len(canonical) > 128 or len(alias) > 128:
            continue
        if alias.lower() in _TABLE_UNIT_LABELS:
            continue

        if spec_diff_veto(canonical, alias):
            pair_key = (canonical, alias)
            if pair_key not in seen_veto_pairs:
                seen_veto_pairs.add(pair_key)
                vetoed_items.append(
                    {
                        "canonical_name": canonical,
                        "alias": alias,
                        "reason": "spec_diff_veto",
                        "source": source_kind,
                    },
                )
            continue

        pair_fp = compute_synonym_pair_fingerprint(canonical, alias)
        if pair_fp in rejected_fps:
            suppressed_rejected_count += 1
            continue

        bucket = grouped_surviving.setdefault(
            canonical,
            {
                "aliases": [],
                "description": "",
                "sources": set(),
            },
        )
        if alias not in bucket["aliases"]:
            bucket["aliases"].append(alias)
        if raw_defn and not bucket["description"]:
            bucket["description"] = raw_defn
        bucket["sources"].add(source_kind)

    # 5. 写入 ADVISORY 待审池（绝不覆盖/降级既有 ENFORCED/APPROVED 记录）
    existing_rows = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    by_dim_label: dict[tuple[str, str], KbConcept] = {(str(row.dimension or ""), row.canonical_label): row for row in existing_rows}
    by_code: dict[str, KbConcept] = {row.concept_code: row for row in existing_rows}

    created_candidates = 0
    updated_candidates = 0

    for canonical, info in grouped_surviving.items():
        aliases_list: list[str] = list(info["aliases"])
        if not aliases_list:
            continue
        concept_code = make_tag_concept_code(LEXICON_SYNONYM_DIMENSION, canonical)
        existing = by_dim_label.get((LEXICON_SYNONYM_DIMENSION, canonical)) or by_code.get(concept_code)

        if existing is not None:
            if existing.review_status in _CERTIFIED_STATUSES:
                # 严禁覆盖或降级已人工转正的 ENFORCED / APPROVED 词条
                continue
            attrs = dict(existing.attributes_schema_json or {}) if isinstance(existing.attributes_schema_json, dict) else {}
            existing_sources = set(attrs.get("extraction_sources") or []) if isinstance(attrs.get("extraction_sources"), list) else set()
            existing_sources.update(info["sources"])
            attrs["extraction_sources"] = sorted(existing_sources)
            if info["description"] and not str(attrs.get("description") or "").strip():
                attrs["description"] = info["description"]

            if existing.review_status == OntologyReviewStatus.REJECTED.value:
                existing.aliases_json = list(aliases_list)
                existing.review_status = OntologyReviewStatus.ADVISORY.value
            else:
                merged_aliases = list(dict.fromkeys([*(existing.aliases_json or []), *aliases_list]))
                existing.aliases_json = [a for a in merged_aliases if a != canonical and not spec_diff_veto(canonical, a)]

            existing.attributes_schema_json = attrs
            existing.source_doc_uid = doc_uid
            existing.is_deleted = 0
            existing.status = 1
            existing.touch()
            updated_candidates += 1
        else:
            attrs_new: dict[str, Any] = {
                "extraction_sources": sorted(info["sources"]),
            }
            if info["description"]:
                attrs_new["description"] = info["description"]
            row = KbConcept(
                concept_uid=generate_uuid7(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                concept_code=concept_code,
                canonical_label=canonical,
                dimension=LEXICON_SYNONYM_DIMENSION,
                aliases_json=aliases_list,
                doc_freq=1,
                module_code="lexicon",
                source_doc_uid=doc_uid,
                relation_kind=ConceptRelationType.IS_A.value,
                attributes_schema_json=attrs_new,
                review_status=OntologyReviewStatus.ADVISORY.value,
                is_deleted=0,
                status=1,
            )
            db.add(row)
            by_dim_label[(LEXICON_SYNONYM_DIMENSION, canonical)] = row
            by_code[concept_code] = row
            created_candidates += 1

    await db.commit()
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "doc_uid": doc_uid,
        "build_uid": eff_build_uid,
        "scanned_chunks": len(chunk_items),
        "scanned_tables": len(tables),
        "created_candidates": created_candidates,
        "updated_candidates": updated_candidates,
        "vetoed_count": len(vetoed_items),
        "vetoed_items": vetoed_items,
        "suppressed_rejected_count": suppressed_rejected_count,
    }


async def list_lexicon_candidates(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    review_status: str = "ADVISORY",
) -> dict[str, Any]:
    """查询知识库待审或指定审核状态的候选同义词与标签词条列表。"""
    normalized_status = review_status.strip().upper() if review_status else OntologyReviewStatus.ADVISORY.value
    stmt = select(KbConcept).where(
        KbConcept.tenant_id == tenant_id,
        KbConcept.kb_id == kb_id,
        KbConcept.dimension.is_not(None),
        KbConcept.dimension != LEXICON_TERM_DIMENSION,
        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
        or_(KbConcept.status.is_(None), KbConcept.status == 1),
    )
    if normalized_status != "ALL":
        stmt = stmt.where(KbConcept.review_status == normalized_status)

    rows = list((await db.execute(stmt.order_by(KbConcept.id.desc()))).scalars().all())
    items: list[dict[str, Any]] = []
    for row in rows:
        attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
        items.append(
            {
                "id": int(row.id),
                "concept_uid": row.concept_uid,
                "dimension": str(row.dimension or ""),
                "canonical_name": row.canonical_label,
                "aliases": [str(a).strip() for a in (row.aliases_json or []) if str(a).strip()],
                "description": str(attrs.get("description") or "").strip(),
                "review_status": str(row.review_status or OntologyReviewStatus.ADVISORY.value),
                "source_doc_uid": row.source_doc_uid,
                "doc_freq": int(row.doc_freq or 0),
            },
        )

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "review_status": normalized_status,
        "total": len(items),
        "items": items,
    }


async def review_lexicon_candidate(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    concept_uid: str,
    action: str,
    canonical_name: str | None = None,
    aliases: list[str] | None = None,
    description: str | None = None,
    actor: str = "admin",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """人工审核待审同义词候选：``APPROVE`` 校验 Spec-Diff Veto 后转正 ``ENFORCED``，``REJECT`` 写入负例指纹并标记 ``REJECTED``。"""
    normalized_action = action.strip().upper()
    if normalized_action not in {"APPROVE", "REJECT"}:
        raise CustomException(
            status_code=422,
            detail=f"不支持的审核动作: {action}（仅支持 APPROVE / REJECT）",
            custom_code=42215,
        )

    row = (
        await db.execute(
            select(KbConcept).where(
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
                KbConcept.concept_uid == concept_uid,
                or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(
            status_code=404,
            detail=f"候选词条不存在: concept_uid={concept_uid}",
            custom_code=40416,
        )

    orig_canonical = row.canonical_label
    orig_aliases = [str(a).strip() for a in (row.aliases_json or []) if str(a).strip()]
    before_state: dict[str, Any] = {
        "canonical_name": orig_canonical,
        "aliases": orig_aliases,
        "review_status": row.review_status,
    }

    next_canonical = canonical_name.strip() if canonical_name is not None and canonical_name.strip() else orig_canonical
    next_aliases = (
        list(dict.fromkeys(str(a).strip() for a in aliases if str(a).strip() and str(a).strip() != next_canonical))
        if aliases is not None
        else list(orig_aliases)
    )
    attrs = dict(row.attributes_schema_json or {}) if isinstance(row.attributes_schema_json, dict) else {}
    rejected_fingerprints: list[str] = list(
        dict.fromkeys(str(fp).strip() for fp in (attrs.get("rejected_fingerprints") or []) if str(fp).strip()),
    )

    if normalized_action == "APPROVE":
        for alias in next_aliases:
            if spec_diff_veto(next_canonical, alias):
                raise CustomException(
                    status_code=422,
                    detail=f"Spec-Diff Veto 拒绝转正冲突同义词: '{next_canonical}' vs '{alias}'",
                    custom_code=42215,
                )
        row.canonical_label = next_canonical
        row.concept_code = make_tag_concept_code(str(row.dimension or LEXICON_SYNONYM_DIMENSION), next_canonical)
        row.aliases_json = next_aliases
        if description is not None:
            attrs["description"] = description.strip()
        row.attributes_schema_json = attrs
        row.review_status = OntologyReviewStatus.ENFORCED.value
        row.touch()
    else:
        for alias in dict.fromkeys([*orig_aliases, *next_aliases]):
            fp = compute_synonym_pair_fingerprint(next_canonical, alias)
            if fp not in rejected_fingerprints:
                rejected_fingerprints.append(fp)
            if orig_canonical != next_canonical:
                orig_fp = compute_synonym_pair_fingerprint(orig_canonical, alias)
                if orig_fp not in rejected_fingerprints:
                    rejected_fingerprints.append(orig_fp)
        attrs["rejected_fingerprints"] = rejected_fingerprints
        row.attributes_schema_json = attrs
        row.source_clause_fingerprint = rejected_fingerprints[0] if rejected_fingerprints else compute_synonym_pair_fingerprint(next_canonical, next_canonical)
        row.review_status = OntologyReviewStatus.REJECTED.value
        row.touch()

    after_state: dict[str, Any] = {
        "canonical_name": row.canonical_label,
        "aliases": list(row.aliases_json or []),
        "review_status": row.review_status,
        "action": normalized_action,
        "rejected_fingerprints": rejected_fingerprints,
    }
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command=f"review_lexicon_candidate:{normalized_action.lower()}",
        actor=actor,
        resource_type="concept",
        resource_uid=row.concept_uid,
        before_state=before_state,
        after_state=after_state,
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()
    await db.refresh(row)

    final_attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
    return {
        "id": int(row.id),
        "concept_uid": row.concept_uid,
        "dimension": str(row.dimension or ""),
        "canonical_name": row.canonical_label,
        "aliases": [str(a).strip() for a in (row.aliases_json or []) if str(a).strip()],
        "description": str(final_attrs.get("description") or "").strip(),
        "review_status": str(row.review_status),
        "action": normalized_action,
        "rejected_fingerprints": rejected_fingerprints,
    }


async def list_kb_synonyms(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    include_advisory: bool = False,
) -> dict[str, Any]:
    """查询知识库有效同义词明细列表及检索展开映射表（默认仅含已转正 ENFORCED/APPROVED 词条）。"""
    rows = await query_active_lexicon_concepts(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        include_advisory=include_advisory,
    )
    synonym_map = await load_kb_synonyms(
        db,
        tenant_id,
        kb_id,
        include_advisory=include_advisory,
    )

    items: list[dict[str, Any]] = []
    for row in rows:
        aliases = [str(item).strip() for item in (row.aliases_json or []) if str(item).strip()]
        if not aliases and row.dimension != LEXICON_SYNONYM_DIMENSION:
            continue
        attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
        items.append(
            {
                "id": int(row.id),
                "concept_uid": row.concept_uid,
                "term": row.canonical_label,
                "aliases": aliases,
                "dimension": row.dimension,
                "description": str(attrs.get("description") or "").strip(),
                "review_status": str(row.review_status or OntologyReviewStatus.ENFORCED.value),
                "doc_freq": int(row.doc_freq or 0),
            },
        )

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "total": len(items),
        "synonyms": synonym_map,
        "items": items,
    }


__all__ = [
    "LEXICON_SYNONYM_DIMENSION",
    "LEXICON_TERM_DIMENSION",
    "bootstrap_corpus_lexicon",
    "compute_synonym_pair_fingerprint",
    "extract_document_synonym_candidates",
    "list_kb_synonyms",
    "list_lexicon_candidates",
    "load_kb_synonyms",
    "match_certified_terms_for_query",
    "review_lexicon_candidate",
    "upsert_kb_synonym",
]
