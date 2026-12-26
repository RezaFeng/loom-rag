# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:35:00
# @Author  : yangyuexiong
# @File    : tags.py
"""受控概念词库与标准标签池持久化服务（vocabulary 域独占写 kb_concepts）。"""

import hashlib
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, OntologyReviewStatus
from app.documents.precheck import spec_diff_veto
from app.models.ontology import KbConcept
from app.utils.uuid_tools import generate_uuid7


def make_tag_concept_code(dimension: str, canonical_name: str) -> str:
    """将标签维度与规范名确定性映射为长度 <= 128 的 concept_code。"""
    raw = f"tag:{dimension}:{canonical_name}"
    if len(raw) <= 128:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"tag:{dimension[:20]}:{canonical_name[:70]}:{digest}"


def _merge_aliases_safely(canonical_name: str, existing: list[str] | None, incoming: list[str]) -> list[str]:
    """合并同义别名列表，强制去重并执行 spec_diff_veto 规格否决。"""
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


async def upsert_canonical_tags(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tags: dict[str, list[str]],
) -> None:
    """将提取标签写入受控概念表 kb_concepts，别名归并前强制执行 spec_diff_veto。"""
    for dimension, raw_names in tags.items():
        if not raw_names:
            continue
        existing_rows = list(
            (
                await db.execute(
                    select(KbConcept).where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == kb_id,
                        KbConcept.dimension == dimension,
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        by_canonical = {row.canonical_label: row for row in existing_rows}

        for tag_name in raw_names:
            cleaned = tag_name.strip()
            if not cleaned:
                continue
            direct_hit = by_canonical.get(cleaned)
            if direct_hit is not None:
                direct_hit.doc_freq = int(direct_hit.doc_freq) + 1
                continue

            merged_target: KbConcept | None = None
            for row in existing_rows:
                aliases = list(row.aliases_json or [])
                if cleaned in aliases and not spec_diff_veto(row.canonical_label, cleaned):
                    merged_target = row
                    break

            if merged_target is not None:
                merged_target.doc_freq = int(merged_target.doc_freq) + 1
                continue

            created = KbConcept(
                concept_uid=generate_uuid7(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                concept_code=make_tag_concept_code(dimension, cleaned),
                canonical_label=cleaned,
                dimension=dimension,
                aliases_json=[],
                doc_freq=1,
                module_code="lexicon",
                relation_kind=ConceptRelationType.IS_A.value,
                attributes_schema_json={},
                review_status=OntologyReviewStatus.ADVISORY.value,
                is_deleted=0,
                status=1,
            )
            db.add(created)
            existing_rows.append(created)
            by_canonical[cleaned] = created


async def list_canonical_tag_rows(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> list[dict[str, Any]]:
    """查询指定知识库下所有带标签维度的受控概念记录并格式化为标签池条目。"""
    rows = list(
        (
            await db.execute(
                select(KbConcept)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    KbConcept.dimension.is_not(None),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                )
                .order_by(KbConcept.doc_freq.desc(), KbConcept.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    uid_to_id = {row.concept_uid: int(row.id) for row in rows}
    return [
        {
            "id": int(row.id),
            "concept_uid": row.concept_uid,
            "dimension": str(row.dimension or ""),
            "canonical_name": row.canonical_label,
            "aliases": list(row.aliases_json or []),
            "doc_freq": int(row.doc_freq),
            "merged_into_id": uid_to_id.get(row.merged_into_concept_uid) if row.merged_into_concept_uid else None,
        }
        for row in rows
    ]


async def update_canonical_tag_row(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tag_id: int,
    canonical_name: str | None = None,
    dimension: str | None = None,
    aliases: list[str] | None = None,
) -> dict[str, Any]:
    """更新受控概念标签池中的规范名称、维度与同义别名列表。"""
    row = (
        await db.execute(
            select(KbConcept).where(
                KbConcept.id == tag_id,
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
                KbConcept.dimension.is_not(None),
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(status_code=404, detail=f"标准标签不存在: id={tag_id}", custom_code=40416)

    next_name = row.canonical_label
    next_dim = str(row.dimension or "")
    if canonical_name is not None and canonical_name.strip():
        next_name = canonical_name.strip()
        row.canonical_label = next_name
    if dimension is not None and dimension.strip():
        next_dim = dimension.strip()
        row.dimension = next_dim
    row.concept_code = make_tag_concept_code(next_dim, next_name)
    if aliases is not None:
        row.aliases_json = list(dict.fromkeys(a.strip() for a in aliases if a.strip()))
    row.touch()

    await db.commit()
    await db.refresh(row)
    return {
        "id": int(row.id),
        "concept_uid": row.concept_uid,
        "dimension": str(row.dimension or ""),
        "canonical_name": row.canonical_label,
        "aliases": list(row.aliases_json or []),
        "doc_freq": int(row.doc_freq),
        "merged_into_id": None,
    }


async def delete_canonical_tag_row(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tag_id: int,
) -> dict[str, Any]:
    """删除受控概念标签池中的指定标签记录。"""
    row = (
        await db.execute(
            select(KbConcept).where(
                KbConcept.id == tag_id,
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
                KbConcept.dimension.is_not(None),
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(status_code=404, detail=f"标准标签不存在: id={tag_id}", custom_code=40416)
    await db.delete(row)
    await db.commit()
    return {
        "id": tag_id,
        "deleted": True,
    }


async def upsert_kb_synonym_concept(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    canonical_term: str,
    aliases: list[str],
    dimension: str,
    doc_freq: int = 1,
    auto_commit: bool = True,
) -> KbConcept:
    """幂等写入或更新知识库同义词受控概念记录（自动执行 spec_diff_veto）。"""
    cleaned_term = canonical_term.strip()
    if not cleaned_term:
        raise ValueError("canonical_term 不能为空")

    concept_code = make_tag_concept_code(dimension, cleaned_term)
    existing = (
        await db.execute(
            select(KbConcept).where(
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
                or_(
                    KbConcept.concept_code == concept_code,
                    (KbConcept.dimension == dimension) & (KbConcept.canonical_label == cleaned_term),
                ),
            ),
        )
    ).scalar_one_or_none()

    if existing is None:
        safe_aliases = _merge_aliases_safely(cleaned_term, None, aliases)
        row = KbConcept(
            concept_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            concept_code=concept_code,
            canonical_label=cleaned_term,
            dimension=dimension,
            aliases_json=safe_aliases,
            doc_freq=max(1, int(doc_freq)),
            module_code="lexicon",
            relation_kind=ConceptRelationType.IS_A.value,
            attributes_schema_json={},
            review_status=OntologyReviewStatus.ADVISORY.value,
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


async def bulk_upsert_lexicon_concepts(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    term_dimension: str,
    synonym_dimension: str,
    extracted_terms: list[tuple[str, int]],
    extracted_synonyms: dict[str, list[str]],
) -> tuple[int, int, int]:
    """批量幂等写入或更新语料提取的词条与同义词至 kb_concepts 并提交事务。"""
    existing_rows = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    KbConcept.dimension.in_([term_dimension, synonym_dimension]),
                ),
            )
        )
        .scalars()
        .all(),
    )
    existing_by_key: dict[tuple[str, str], KbConcept] = {(str(row.dimension or ""), row.canonical_label): row for row in existing_rows}

    def _upsert_one(dimension: str, canonical_name: str, doc_freq: int, aliases: list[str] | None) -> tuple[bool, bool]:
        cleaned_name = canonical_name.strip()
        if not cleaned_name or len(cleaned_name) > 128:
            return (False, False)
        safe_aliases = _merge_aliases_safely(cleaned_name, None, aliases or [])
        key = (dimension, cleaned_name)
        existing = existing_by_key.get(key)
        if existing is None:
            row = KbConcept(
                concept_uid=generate_uuid7(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                concept_code=make_tag_concept_code(dimension, cleaned_name),
                canonical_label=cleaned_name,
                dimension=dimension,
                aliases_json=safe_aliases,
                doc_freq=max(1, int(doc_freq)),
                module_code="lexicon",
                relation_kind=ConceptRelationType.IS_A.value,
                attributes_schema_json={},
                review_status=OntologyReviewStatus.ADVISORY.value,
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

    created_terms = 0
    updated_terms = 0
    for term, freq in extracted_terms:
        created, updated = _upsert_one(term_dimension, term, freq, None)
        if created:
            created_terms += 1
        elif updated:
            updated_terms += 1

    upserted_synonyms = 0
    for canonical_term, aliases in extracted_synonyms.items():
        created, updated = _upsert_one(synonym_dimension, canonical_term, max(1, len(aliases)), aliases)
        if created or updated:
            upserted_synonyms += 1

    await db.commit()
    return (created_terms, updated_terms, upserted_synonyms)


async def query_active_lexicon_concepts(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> list[KbConcept]:
    """查询目标租户与知识库下全部未删除且启用状态的词库/标签受控概念记录。"""
    return list(
        (
            await db.execute(
                select(KbConcept)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    KbConcept.dimension.is_not(None),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    or_(KbConcept.status.is_(None), KbConcept.status == 1),
                )
                .order_by(KbConcept.doc_freq.desc(), KbConcept.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
