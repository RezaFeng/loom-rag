# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:12:00
# @Author  : yangyuexiong
# @File    : tags.py
"""受控概念词库与标准标签池持久化服务（vocabulary 域独占写 kb_concepts）。"""

from __future__ import annotations

import hashlib
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, OntologyReviewStatus
from app.models.ontology import KbConcept
from app.services.access import record_audit_log
from app.utils.uuid_tools import generate_uuid7


def _check_spec_diff_veto(tag_a: str, tag_b: str) -> bool:
    """按需加载 spec_diff_veto，避免控制面导入标签服务时拉起整个文档解码栈。"""
    # 延迟导入：仅在实际执行标签规格冲突校验时加载 precheck，避免控制面拉起解码器依赖。
    from app.documents.precheck import spec_diff_veto

    return spec_diff_veto(tag_a, tag_b)


_CERTIFIED_REVIEW_STATUSES: tuple[str, ...] = (
    OntologyReviewStatus.ENFORCED.value,
    OntologyReviewStatus.APPROVED.value,
)
_ADVISORY_INCLUDED_STATUSES: tuple[str, ...] = (
    OntologyReviewStatus.ENFORCED.value,
    OntologyReviewStatus.APPROVED.value,
    OntologyReviewStatus.ADVISORY.value,
)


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
        if _check_spec_diff_veto(canonical_name, cleaned):
            continue
        seen.add(cleaned)
        merged.append(cleaned)
    return merged


def _validate_aliases_or_raise(canonical_name: str, aliases: list[str]) -> list[str]:
    """校验管理员提交的别名列表，存在 spec_diff_veto 冲突时抛出 422/42215。"""
    cleaned_list: list[str] = []
    seen: set[str] = {canonical_name}
    for raw in aliases:
        cleaned = str(raw).strip()
        if not cleaned or cleaned in seen:
            continue
        if len(cleaned) > 128:
            raise CustomException(
                status_code=422,
                detail=f"别名长度超过 128 字符限制: {cleaned[:32]}...",
                custom_code=42215,
            )
        if _check_spec_diff_veto(canonical_name, cleaned):
            raise CustomException(
                status_code=422,
                detail=f"Spec-Diff Veto 拒绝冲突别名归并: '{canonical_name}' 与 '{cleaned}' 存在规格、编号或反义词差异",
                custom_code=42215,
            )
        seen.add(cleaned)
        cleaned_list.append(cleaned)
    return cleaned_list


def _extract_attr_str(attrs: dict[str, Any] | None, key: str) -> str:
    """从概念扩展属性字典中安全提取去空白字符串。"""
    if not isinstance(attrs, dict):
        return ""
    val = attrs.get(key)
    return str(val).strip() if val is not None else ""


def _extract_attr_str_list(attrs: dict[str, Any] | None, key: str) -> list[str]:
    """从概念扩展属性字典中安全提取去重非空字符串列表。"""
    if not isinstance(attrs, dict):
        return []
    raw = attrs.get(key)
    if not isinstance(raw, list):
        return []
    return list(dict.fromkeys(str(item).strip() for item in raw if str(item).strip()))


async def upsert_canonical_tags(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tags: dict[str, list[str]],
    review_status: str = OntologyReviewStatus.ENFORCED.value,
) -> None:
    """将显式或受控提取标签写入受控概念表 kb_concepts，别名归并前强制执行 spec_diff_veto。"""
    for dimension, raw_names in tags.items():
        clean_dim = str(dimension).strip()
        if not clean_dim or not raw_names:
            continue
        existing_rows = list(
            (
                await db.execute(
                    select(KbConcept).where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == kb_id,
                        KbConcept.dimension == clean_dim,
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        by_canonical = {row.canonical_label: row for row in existing_rows}

        for tag_name in raw_names:
            cleaned = str(tag_name).strip()
            if not cleaned:
                continue
            direct_hit = by_canonical.get(cleaned)
            if direct_hit is not None:
                direct_hit.doc_freq = int(direct_hit.doc_freq) + 1
                if review_status == OntologyReviewStatus.ENFORCED.value and direct_hit.review_status == OntologyReviewStatus.ADVISORY.value:
                    direct_hit.review_status = OntologyReviewStatus.ENFORCED.value
                continue

            merged_target: KbConcept | None = None
            for row in existing_rows:
                aliases = list(row.aliases_json or [])
                if cleaned in aliases and not _check_spec_diff_veto(row.canonical_label, cleaned):
                    merged_target = row
                    break

            if merged_target is not None:
                merged_target.doc_freq = int(merged_target.doc_freq) + 1
                if review_status == OntologyReviewStatus.ENFORCED.value and merged_target.review_status == OntologyReviewStatus.ADVISORY.value:
                    merged_target.review_status = OntologyReviewStatus.ENFORCED.value
                continue

            created = KbConcept(
                concept_uid=generate_uuid7(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                concept_code=make_tag_concept_code(clean_dim, cleaned),
                canonical_label=cleaned,
                dimension=clean_dim,
                aliases_json=[],
                doc_freq=1,
                module_code="lexicon",
                relation_kind=ConceptRelationType.IS_A.value,
                attributes_schema_json={},
                review_status=review_status,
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
            "description": _extract_attr_str(row.attributes_schema_json, "description"),
            "match_hints": _extract_attr_str_list(row.attributes_schema_json, "match_hints"),
            "review_status": str(row.review_status or OntologyReviewStatus.ADVISORY.value),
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
    merge_into_tag_id: int | None = None,
    description: str | None = None,
    match_hints: list[str] | None = None,
    actor: str = "admin",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """更新或归并受控概念标签池条目，强制执行 spec_diff_veto、设置 ENFORCED 并写审计日志。"""
    row = (
        await db.execute(
            select(KbConcept).where(
                KbConcept.id == tag_id,
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
                KbConcept.dimension.is_not(None),
                or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(status_code=404, detail=f"标准标签不存在: id={tag_id}", custom_code=40416)

    old_dim = str(row.dimension or "")
    old_name = row.canonical_label
    old_facet = f"{old_dim}:{old_name}" if old_dim else old_name
    before_state: dict[str, Any] = {
        "dimension": old_dim,
        "canonical_name": old_name,
        "aliases": list(row.aliases_json or []),
        "review_status": row.review_status,
        "merged_into_concept_uid": row.merged_into_concept_uid,
    }

    next_name = canonical_name.strip() if canonical_name is not None and canonical_name.strip() else old_name
    next_dim = dimension.strip() if dimension is not None and dimension.strip() else old_dim
    candidate_aliases = aliases if aliases is not None else list(row.aliases_json or [])
    validated_aliases = _validate_aliases_or_raise(next_name, candidate_aliases)

    merged_into_id: int | None = None
    if merge_into_tag_id is not None:
        if merge_into_tag_id == tag_id:
            raise CustomException(status_code=422, detail="标签不能归并到自身", custom_code=42215)
        target = (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.id == merge_into_tag_id,
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    KbConcept.dimension.is_not(None),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                ),
            )
        ).scalar_one_or_none()
        if target is None:
            raise CustomException(status_code=404, detail=f"归并目标标签不存在: id={merge_into_tag_id}", custom_code=40416)

        incoming_for_target = [next_name, *validated_aliases]
        _validate_aliases_or_raise(target.canonical_label, incoming_for_target)
        target_aliases = _validate_aliases_or_raise(
            target.canonical_label,
            [*(target.aliases_json or []), *incoming_for_target],
        )
        target.aliases_json = target_aliases
        target.doc_freq = int(target.doc_freq or 0) + int(row.doc_freq or 0)
        target.review_status = OntologyReviewStatus.ENFORCED.value
        target.touch()

        row.merged_into_concept_uid = target.concept_uid
        row.review_status = OntologyReviewStatus.SUPERSEDED.value
        row.touch()

        target_dim = str(target.dimension or "")
        new_facet = f"{target_dim}:{target.canonical_label}" if target_dim else target.canonical_label
        merged_into_id = int(target.id)
    else:
        row.canonical_label = next_name
        row.dimension = next_dim
        row.concept_code = make_tag_concept_code(next_dim, next_name)
        if aliases is not None:
            row.aliases_json = validated_aliases
        attrs = dict(row.attributes_schema_json or {}) if isinstance(row.attributes_schema_json, dict) else {}
        if description is not None:
            attrs["description"] = description.strip()
        if match_hints is not None:
            attrs["match_hints"] = list(dict.fromkeys(h.strip() for h in match_hints if str(h).strip()))
        row.attributes_schema_json = attrs
        row.review_status = OntologyReviewStatus.ENFORCED.value
        row.touch()
        new_facet = f"{next_dim}:{next_name}" if next_dim else next_name

    after_state: dict[str, Any] = {
        "dimension": str(row.dimension or ""),
        "canonical_name": row.canonical_label,
        "aliases": list(row.aliases_json or []),
        "review_status": row.review_status,
        "merged_into_concept_uid": row.merged_into_concept_uid,
        "old_facet": old_facet,
        "new_facet": new_facet,
    }
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command="merge_canonical_tag" if merge_into_tag_id is not None else "update_canonical_tag",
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
    return {
        "id": int(row.id),
        "concept_uid": row.concept_uid,
        "dimension": str(row.dimension or ""),
        "canonical_name": row.canonical_label,
        "aliases": list(row.aliases_json or []),
        "description": _extract_attr_str(row.attributes_schema_json, "description"),
        "match_hints": _extract_attr_str_list(row.attributes_schema_json, "match_hints"),
        "review_status": str(row.review_status or OntologyReviewStatus.ENFORCED.value),
        "doc_freq": int(row.doc_freq),
        "merged_into_id": merged_into_id,
        "old_facet": old_facet,
        "new_facet": new_facet,
    }


async def delete_canonical_tag_row(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tag_id: int,
    actor: str = "admin",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """删除受控概念标签池中的指定标签记录并记录审计日志。"""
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
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command="delete_canonical_tag",
        actor=actor,
        resource_type="concept",
        resource_uid=row.concept_uid,
        before_state={
            "dimension": str(row.dimension or ""),
            "canonical_name": row.canonical_label,
            "aliases": list(row.aliases_json or []),
        },
        after_state={"deleted": True},
        trace_id=trace_id,
        auto_commit=False,
    )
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
    review_status: str = OntologyReviewStatus.ENFORCED.value,
    description: str | None = None,
    auto_commit: bool = True,
) -> KbConcept:
    """幂等写入或更新知识库同义词受控概念记录（默认 ENFORCED；自动抽词显式传 ADVISORY）。"""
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
        attrs: dict[str, Any] = {}
        if description is not None and description.strip():
            attrs["description"] = description.strip()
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
            attributes_schema_json=attrs,
            review_status=review_status,
            is_deleted=0,
            status=1,
        )
        db.add(row)
    else:
        existing.aliases_json = _merge_aliases_safely(cleaned_term, list(existing.aliases_json or []), aliases)
        existing.doc_freq = max(int(existing.doc_freq or 0), max(1, int(doc_freq)))
        if description is not None and description.strip():
            attrs = dict(existing.attributes_schema_json or {}) if isinstance(existing.attributes_schema_json, dict) else {}
            attrs["description"] = description.strip()
            existing.attributes_schema_json = attrs
        if review_status == OntologyReviewStatus.ENFORCED.value:
            existing.review_status = OntologyReviewStatus.ENFORCED.value
        elif existing.review_status not in _CERTIFIED_REVIEW_STATUSES:
            existing.review_status = review_status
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
    """批量幂等写入或更新语料提取的词条与候选同义词至 kb_concepts（不覆盖已转正状态）。"""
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

        if existing.review_status == OntologyReviewStatus.REJECTED.value:
            return (False, False)

        merged_aliases = _merge_aliases_safely(cleaned_name, list(existing.aliases_json or []), safe_aliases)
        target_freq = max(int(existing.doc_freq or 0), max(1, int(doc_freq)))
        changed = False
        if int(existing.doc_freq or 0) != target_freq:
            existing.doc_freq = target_freq
            changed = True
        if existing.review_status not in _CERTIFIED_REVIEW_STATUSES and list(existing.aliases_json or []) != merged_aliases:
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
    include_advisory: bool = False,
) -> list[KbConcept]:
    """查询目标租户与知识库下未删除、启用且满足审核档位的词库/标签受控概念记录。"""
    allowed_statuses = _ADVISORY_INCLUDED_STATUSES if include_advisory else _CERTIFIED_REVIEW_STATUSES
    return list(
        (
            await db.execute(
                select(KbConcept)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    KbConcept.dimension.is_not(None),
                    KbConcept.review_status.in_(allowed_statuses),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    or_(KbConcept.status.is_(None), KbConcept.status == 1),
                )
                .order_by(KbConcept.doc_freq.desc(), KbConcept.id.asc()),
            )
        )
        .scalars()
        .all(),
    )


__all__ = [
    "bulk_upsert_lexicon_concepts",
    "delete_canonical_tag_row",
    "list_canonical_tag_rows",
    "make_tag_concept_code",
    "query_active_lexicon_concepts",
    "update_canonical_tag_row",
    "upsert_canonical_tags",
    "upsert_kb_synonym_concept",
]
