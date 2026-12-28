# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:28:00
# @Author  : yangyuexiong
# @File    : lexicon.py
"""vocabulary 域查询期受控同义词扩展、语料词库扫描与 IK 词典导出服务（零索引重建）。"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.enums import DocumentLifecycleStatus
from app.documents.precheck import spec_diff_veto
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_datetime
from app.models.document import KbActivePointer, KbDocument
from app.models.ontology import KbConcept
from app.services.publication.chunk_loader import load_builds_chunks_map
from app.services.vocabulary.tags import (
    bulk_upsert_lexicon_concepts,
    query_active_lexicon_concepts,
    upsert_kb_synonym_concept,
)

LEXICON_TERM_DIMENSION = "lexicon_term"
LEXICON_SYNONYM_DIMENSION = "lexicon_synonym"

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)

_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]{2,}")
_ENGLISH_TERM_PATTERN = re.compile(r"\b[A-Za-z][A-Za-z0-9_-]{1,31}\b")
_ENGLISH_COLLOCATION_PATTERN = re.compile(r"\b([A-Za-z]{3,16})\s+([A-Za-z]{3,16})\b")
_INLINE_ALIAS_PATTERN = re.compile(
    r"(?P<full>[\u4e00-\u9fff]{2,20})\s*[（(]\s*(?:简称|又称|即|英文|缩写)?\s*[:：]?\s*"
    r"(?P<alias>[A-Za-z][A-Za-z0-9/_-]{1,23}|[\u4e00-\u9fff]{2,12})\s*[）)]",
)
_INLINE_FULL_SPLIT_PATTERN = re.compile(
    r"(?:必须|应当|应该|需要|可以|不得|严禁|启用|采用|使用|遵循|遵守|实施|执行|建立|部署|配置|提供|支持|保障|包含|包括|通过|按照|根据|称为|叫做|所谓|[与和及或对将把由从到在为是并其该本此])",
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


def _clean_inline_full_term(raw_full: str) -> str:
    """剥离行内简称括号前的连词与动词短语，精确截取紧邻括号的核心名词术语。"""
    cleaned = raw_full.strip()
    if not cleaned:
        return ""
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
            if full_term and alias and full_term != alias and len(full_term) <= 128 and len(alias) <= 128 and not spec_diff_veto(full_term, alias):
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


async def build_ik_ext_dict(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> tuple[str, str, datetime]:
    """构建词典导出正文、强 ETag（SHA-256）及最后修改时间。"""
    rows = await query_active_lexicon_concepts(db, tenant_id=tenant_id, kb_id=kb_id)

    terms: set[str] = set()
    latest_modified: datetime | None = None
    for row in rows:
        canonical = str(row.canonical_label or "").replace("\r", " ").replace("\n", " ").strip()
        if canonical:
            terms.add(canonical)
        for alias in row.aliases_json or []:
            cleaned_alias = str(alias).replace("\r", " ").replace("\n", " ").strip()
            if cleaned_alias:
                terms.add(cleaned_alias)

        row_dt = shanghai_datetime(row.update_time)
        if row_dt is not None:
            row_utc = row_dt.astimezone(UTC)
            if latest_modified is None or row_utc > latest_modified:
                latest_modified = row_utc

    sorted_terms = sorted(terms)
    body = ("\n".join(sorted_terms) + "\n") if sorted_terms else ""
    strong_etag = f'"{hashlib.sha256(body.encode("utf-8")).hexdigest()}"'
    last_modified = (latest_modified or _EPOCH_UTC).replace(microsecond=0)
    return (body, strong_etag, last_modified)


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


async def load_kb_synonyms(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    inherited_kb_ids: Sequence[str] = (),
) -> dict[str, list[str]]:
    """从数据库 ``KbConcept`` 加载当前知识库及授权继承库的有效同义词映射（查询期生效，零索引重建）。"""
    target_kbs = list(dict.fromkeys([kb_id, *(kid for kid in inherited_kb_ids if kid and kid != kb_id)]))
    all_rows: list[KbConcept] = []
    for target_kb in target_kbs:
        all_rows.extend(await query_active_lexicon_concepts(db, tenant_id=tenant_id, kb_id=target_kb))
    if not all_rows:
        return {}

    by_uid: dict[str, KbConcept] = {row.concept_uid: row for row in all_rows}
    synonyms: dict[str, list[str]] = {}

    for row in all_rows:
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


async def list_kb_synonyms(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """查询知识库有效同义词明细列表及检索展开映射表。"""
    rows = await query_active_lexicon_concepts(db, tenant_id=tenant_id, kb_id=kb_id)
    synonym_map = await load_kb_synonyms(db, tenant_id, kb_id)

    items: list[dict[str, Any]] = []
    for row in rows:
        aliases = [str(item).strip() for item in (row.aliases_json or []) if str(item).strip()]
        if not aliases and row.dimension != LEXICON_SYNONYM_DIMENSION:
            continue
        items.append(
            {
                "id": int(row.id),
                "term": row.canonical_label,
                "aliases": aliases,
                "dimension": row.dimension,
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
    "build_ik_ext_dict",
    "list_kb_synonyms",
    "load_kb_synonyms",
    "upsert_kb_synonym",
]
