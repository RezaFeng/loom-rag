# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:40:00
# @Author  : yangyuexiong
# @File    : lexicon_service.py
"""语料词库冷启动、IK 远程扩展词典（ETag/Last-Modified）与数据库同义词加载服务。"""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import DocumentLifecycleStatus
from app.documents.precheck import spec_diff_veto
from app.models.base import shanghai_datetime
from app.models.document import KbDocChunk, KbDocument
from app.models.taxonomy import KbCanonicalTag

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
    """基于纯标准库算法从活跃切块语料中提取高频领域词条、搭配与行内同义缩写对。

    Args:
        chunk_texts: ``(doc_uid, text)`` 二元组列表。
        min_freq: 候选词条最低出现频次阈值。
        max_terms: 返回高频词条数量上限。
        min_term_len: 中文领域词条最小字符长度。
        max_term_len: 中文领域词条最大字符长度。

    Returns:
        二元组 ``(sorted_term_freqs, extracted_synonym_map)``。
    """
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

    # 过滤被更长高频中文词条完全吸收的子串碎片，保留真正独立的词条与复合术语。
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


def _merge_aliases_safely(canonical_name: str, existing: list[str] | None, incoming: list[str]) -> list[str]:
    """合并同义别名列表，强制去重并执行 ``spec_diff_veto`` 规格否决。"""
    merged: list[str] = []
    seen: set[str] = {canonical_name}
    for raw in [*(existing or []), *incoming]:
        cleaned = str(raw).strip()
        if not cleaned or cleaned in seen or len(cleaned) > 128:
            continue
        if spec_diff_veto(canonical_name, cleaned):
            continue
        seen.add(cleaned)
        merged.append(cleaned)
    return merged


async def _upsert_lexicon_row(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    dimension: str,
    canonical_name: str,
    doc_freq: int,
    aliases: list[str] | None = None,
    existing_by_key: dict[tuple[str, str], KbCanonicalTag],
) -> tuple[bool, bool]:
    """幂等写入或更新单条 ``KbCanonicalTag`` 词库/同义词记录。

    Returns:
        ``(created, updated)`` 布尔二元组。
    """
    cleaned_name = canonical_name.strip()
    if not cleaned_name or len(cleaned_name) > 128:
        return (False, False)

    safe_aliases = _merge_aliases_safely(cleaned_name, None, aliases or [])
    key = (dimension, cleaned_name)
    existing = existing_by_key.get(key)
    if existing is None:
        row = KbCanonicalTag(
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=dimension,
            canonical_name=cleaned_name,
            aliases_json=safe_aliases,
            doc_freq=max(1, int(doc_freq)),
            is_deleted=0,
            status=1,
        )
        db.add(row)
        existing_by_key[key] = row
        return (True, False)

    merged_aliases = _merge_aliases_safely(cleaned_name, list(existing.aliases_json or []), safe_aliases)
    target_freq = max(int(existing.doc_freq or 0), max(1, int(doc_freq)))
    changed = False

    if int(existing.doc_freq or 0) != target_freq:
        existing.doc_freq = target_freq
        changed = True
    if list(existing.aliases_json or []) != merged_aliases:
        existing.aliases_json = merged_aliases
        changed = True
    if existing.is_deleted not in (None, 0):
        existing.is_deleted = 0
        changed = True
    if existing.status not in (None, 1):
        existing.status = 1
        changed = True

    if changed:
        existing.touch()
    return (False, changed)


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
) -> KbCanonicalTag:
    """幂等写入或更新知识库同义词映射记录（基于 ``KbCanonicalTag`` 表，自动执行 ``spec_diff_veto``）。"""
    cleaned_term = canonical_term.strip()
    if not cleaned_term:
        raise ValueError("canonical_term 不能为空")

    existing = (
        await db.execute(
            select(KbCanonicalTag).where(
                KbCanonicalTag.tenant_id == tenant_id,
                KbCanonicalTag.kb_id == kb_id,
                KbCanonicalTag.dimension == dimension,
                KbCanonicalTag.canonical_name == cleaned_term,
            ),
        )
    ).scalar_one_or_none()

    if existing is None:
        safe_aliases = _merge_aliases_safely(cleaned_term, None, aliases)
        row = KbCanonicalTag(
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=dimension,
            canonical_name=cleaned_term,
            aliases_json=safe_aliases,
            doc_freq=max(1, int(doc_freq)),
            is_deleted=0,
            status=1,
        )
        db.add(row)
    else:
        existing.aliases_json = _merge_aliases_safely(cleaned_term, list(existing.aliases_json or []), aliases)
        existing.doc_freq = max(int(existing.doc_freq or 0), max(1, int(doc_freq)))
        existing.is_deleted = 0
        existing.status = 1
        existing.touch()
        row = existing

    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(row)
    return row


async def bootstrap_corpus_lexicon(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    min_freq: int = 2,
    max_terms: int = 500,
    min_term_len: int = 2,
    max_term_len: int = 8,
) -> dict[str, Any]:
    """扫描租户知识库活跃切块语料，确定性、幂等提取高频领域词条与行内同义词并写入 ``KbCanonicalTag``。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        min_freq: 候选词条最低频次阈值。
        max_terms: 单次提取词条数上限。
        min_term_len: 中文领域词条最小字长。
        max_term_len: 中文领域词条最大字长。

    Returns:
        包含扫描文档数、切块数、新建/更新词条与同义词统计及样例词条的字典。
    """
    active_docs = list(
        (
            await db.execute(
                select(KbDocument.doc_uid, KbDocument.active_build_uid).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                    KbDocument.active_version > 0,
                    KbDocument.active_build_uid.is_not(None),
                ),
            )
        ).all(),
    )
    active_build_pairs = {(str(doc_uid), str(build_uid)) for doc_uid, build_uid in active_docs if build_uid is not None}
    active_build_uids = sorted({build_uid for _, build_uid in active_build_pairs})

    chunk_texts: list[tuple[str, str]] = []
    if active_build_uids:
        chunk_rows = list(
            (
                await db.execute(
                    select(KbDocChunk.doc_uid, KbDocChunk.build_uid, KbDocChunk.doc_title, KbDocChunk.content_text)
                    .where(
                        KbDocChunk.tenant_id == tenant_id,
                        KbDocChunk.kb_id == kb_id,
                        KbDocChunk.build_uid.in_(active_build_uids),
                    )
                    .order_by(KbDocChunk.doc_uid.asc(), KbDocChunk.chunk_index.asc()),
                )
            ).all(),
        )
        for doc_uid, build_uid, doc_title, content_text in chunk_rows:
            if (str(doc_uid), str(build_uid)) not in active_build_pairs:
                continue
            combined_text = f"{doc_title or ''}\n{content_text or ''}".strip()
            if combined_text:
                chunk_texts.append((str(doc_uid), combined_text))

    extracted_terms, extracted_synonyms = _extract_corpus_terms_and_synonyms(
        chunk_texts,
        min_freq=min_freq,
        max_terms=max_terms,
        min_term_len=min_term_len,
        max_term_len=max_term_len,
    )

    existing_rows = list(
        (
            await db.execute(
                select(KbCanonicalTag).where(
                    KbCanonicalTag.tenant_id == tenant_id,
                    KbCanonicalTag.kb_id == kb_id,
                    KbCanonicalTag.dimension.in_([LEXICON_TERM_DIMENSION, LEXICON_SYNONYM_DIMENSION]),
                ),
            )
        )
        .scalars()
        .all(),
    )
    existing_by_key: dict[tuple[str, str], KbCanonicalTag] = {(row.dimension, row.canonical_name): row for row in existing_rows}

    created_terms = 0
    updated_terms = 0
    for term, freq in extracted_terms:
        created, updated = await _upsert_lexicon_row(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=LEXICON_TERM_DIMENSION,
            canonical_name=term,
            doc_freq=freq,
            aliases=None,
            existing_by_key=existing_by_key,
        )
        if created:
            created_terms += 1
        elif updated:
            updated_terms += 1

    upserted_synonyms = 0
    for canonical_term, aliases in extracted_synonyms.items():
        created, updated = await _upsert_lexicon_row(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=LEXICON_SYNONYM_DIMENSION,
            canonical_name=canonical_term,
            doc_freq=max(1, len(aliases)),
            aliases=aliases,
            existing_by_key=existing_by_key,
        )
        if created or updated:
            upserted_synonyms += 1

    await db.commit()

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


async def _query_active_lexicon_rows(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> list[KbCanonicalTag]:
    """查询目标租户与知识库下全部未删除且启用状态的 ``KbCanonicalTag`` 记录。"""
    return list(
        (
            await db.execute(
                select(KbCanonicalTag)
                .where(
                    KbCanonicalTag.tenant_id == tenant_id,
                    KbCanonicalTag.kb_id == kb_id,
                    or_(KbCanonicalTag.is_deleted.is_(None), KbCanonicalTag.is_deleted == 0),
                    or_(KbCanonicalTag.status.is_(None), KbCanonicalTag.status == 1),
                )
                .order_by(KbCanonicalTag.doc_freq.desc(), KbCanonicalTag.id.asc()),
            )
        )
        .scalars()
        .all(),
    )


async def build_ik_ext_dict(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> tuple[str, str, datetime]:
    """构建 OpenSearch IK 远程扩展词典正文、强 ETag（SHA-256）及最后修改时间。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。

    Returns:
        三元组 ``(newline_delimited_terms, strong_etag_sha256, last_modified_utc)``。
    """
    rows = await _query_active_lexicon_rows(db, tenant_id, kb_id)

    terms: set[str] = set()
    latest_modified: datetime | None = None
    for row in rows:
        canonical = str(row.canonical_name or "").replace("\r", " ").replace("\n", " ").strip()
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
) -> dict[str, list[str]]:
    """从数据库 ``KbCanonicalTag`` 加载当前知识库全部有效同义词映射用于检索查询扩展。

    同时支持 ``aliases_json`` 显式别名与 ``merged_into_id`` 归并目标双向展开，并执行 ``spec_diff_veto`` 守卫。
    """
    rows = await _query_active_lexicon_rows(db, tenant_id, kb_id)
    if not rows:
        return {}

    by_id: dict[int, KbCanonicalTag] = {int(row.id): row for row in rows if row.id is not None}
    synonyms: dict[str, list[str]] = {}

    for row in rows:
        canonical = str(row.canonical_name or "").strip()
        if not canonical:
            continue

        group_terms: list[str] = [canonical]
        for raw_alias in row.aliases_json or []:
            cleaned = str(raw_alias).strip()
            if cleaned and cleaned not in group_terms and not spec_diff_veto(canonical, cleaned):
                group_terms.append(cleaned)

        if row.merged_into_id is not None:
            target_row = by_id.get(int(row.merged_into_id))
            if target_row is not None:
                target_name = str(target_row.canonical_name or "").strip()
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
    rows = await _query_active_lexicon_rows(db, tenant_id, kb_id)
    synonym_map = await load_kb_synonyms(db, tenant_id, kb_id)

    items: list[dict[str, Any]] = []
    for row in rows:
        aliases = [str(item).strip() for item in (row.aliases_json or []) if str(item).strip()]
        if not aliases and row.dimension != LEXICON_SYNONYM_DIMENSION:
            continue
        items.append(
            {
                "id": int(row.id),
                "term": row.canonical_name,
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
