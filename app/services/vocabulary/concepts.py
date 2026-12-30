# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:30:00
# @Author  : yangyuexiong
# @File    : concepts.py
"""vocabulary 域受控概念层级、资产实体、双时态断言治理、适用性评估、文档影响分析与在线检索/入库端口服务。"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections import OrderedDict, defaultdict, deque
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, is_dataclass
from datetime import date, datetime, timedelta
from typing import Any

from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    ConceptRelationType,
    DocReferenceStatus,
    DocumentLifecycleStatus,
    OntologyReviewStatus,
)
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridVectorStore,
    VectorCollectionTarget,
)
from app.models.base import shanghai_datetime, shanghai_now
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocument
from app.models.lineage import KbDocReference
from app.models.ontology import KbConcept, KbEntity, KbOntologyRule
from app.models.release import KbBinding
from app.ontology.applicability import ClauseApplicabilityRule, evaluate_clauses_with_isolation
from app.ontology.bitemporal import compute_supersession_window, is_bitemporal_visible
from app.ontology.hierarchy import (
    VALID_HIERARCHY_RELATIONS,
    ConceptNode,
    get_ancestor_uids,
    get_descendant_uids,
    resolve_concept_closure,
    validate_concept_hierarchy_acyclic,
)
from app.ontology.validator import validate_assertion_payload
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.retrieval.hybrid_recall import (
    hydrate_chunk_from_mapping,
    materialize_channel_hits,
    run_hybrid_vector_batch_search,
)
from app.services.publication.chunk_loader import load_builds_chunks_map
from app.services.vocabulary.packages import AhoCorasickAutomaton
from app.services.vocabulary.rules import (
    close_open_approved_rules,
    create_ontology_rule,
    transition_rule_review_status,
)
from app.utils.evidence_text import resolve_evidence_raw_text
from app.utils.uuid_tools import generate_uuid7

_META_SENTINEL_KEY = "__meta__"
_SCHEMA_HINT_KEYS: frozenset[str] = frozenset(
    {
        "type",
        "enum",
        "allowed_values",
        "min",
        "max",
        "minimum",
        "maximum",
        "unit",
        "allowed_units",
        "required",
        "required_fields",
        "allowed_domain_uids",
    },
)


def _to_naive_shanghai(value: datetime | None) -> datetime | None:
    """将日期时间规范化为无时区的上海本地时间以便与持久化列统一比较。"""
    return shanghai_datetime(value, naive=True)


def _is_doc_currently_visible(doc: KbDocument, *, today: date) -> bool:
    """校验文档在当前视角下是否满足 ACTIVE 生命周期、有效激活版本与生效日期约束。"""
    if doc.lifecycle_status != DocumentLifecycleStatus.ACTIVE.value:
        return False
    if int(doc.active_version or 0) <= 0:
        return False
    return not (doc.effective_date is not None and doc.effective_date > today)


def _format_dt(value: datetime | None) -> str | None:
    """将日期时间格式化为带上海时区偏移的 ISO-8601 字符串。"""
    localized = shanghai_datetime(value, naive=False)
    return localized.isoformat() if localized is not None else None


def _validate_valid_interval(valid_from: datetime | None, valid_to: datetime | None) -> None:
    """校验业务有效时间左闭右开区间合法性（valid_to 必须严格晚于 valid_from）。"""
    if valid_from is not None and valid_to is not None and valid_to <= valid_from:
        raise CustomException(
            status_code=400,
            detail="业务有效时间终点 valid_to 必须晚于起点 valid_from",
            custom_code=40053,
        )


def _normalize_aliases(raw_aliases: Sequence[str] | None) -> list[str]:
    """清洗并按原序去重实体别称列表。"""
    result: list[str] = []
    seen: set[str] = set()
    for item in raw_aliases or []:
        cleaned = str(item).strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            result.append(cleaned)
    return result


def _extract_entity_aliases(attributes_json: Mapping[str, Any] | None) -> list[str]:
    """从实体扩展属性字典中提取规范化别称列表。"""
    if not isinstance(attributes_json, Mapping):
        return []
    raw = attributes_json.get("aliases")
    if not isinstance(raw, list):
        return []
    return _normalize_aliases([str(item) for item in raw])


def _encode_all_of_json(
    all_of: Sequence[dict[str, Any]] | None,
    *,
    any_of: Sequence[dict[str, Any]] | None = None,
    conclusion: str | None = None,
    value_json: Any = None,
    subject_entity_uid: str | None = None,
) -> list[dict[str, Any]]:
    """编码断言条件列表，并在存在可选扩展元数据时以受控哨兵条目无迁移持久化。"""
    clean_all_of = [dict(item) for item in (all_of or []) if isinstance(item, dict) and not item.get(_META_SENTINEL_KEY)]
    meta: dict[str, Any] = {}
    clean_any_of = [dict(item) for item in (any_of or []) if isinstance(item, dict)]
    if clean_any_of:
        meta["any_of"] = clean_any_of
    if conclusion is not None and conclusion.strip():
        meta["conclusion"] = conclusion.strip()
    if value_json is not None:
        meta["value_json"] = value_json
    if subject_entity_uid is not None and subject_entity_uid.strip():
        meta["subject_entity_uid"] = subject_entity_uid.strip()

    if meta:
        return [*clean_all_of, {_META_SENTINEL_KEY: True, **meta}]
    return clean_all_of


def _decode_all_of_json(raw_all_of: Sequence[dict[str, Any]] | None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """拆分断言持久化条件列表与可选扩展元数据字典。"""
    conditions: list[dict[str, Any]] = []
    meta: dict[str, Any] = {}
    for item in raw_all_of or []:
        if not isinstance(item, dict):
            continue
        if item.get(_META_SENTINEL_KEY):
            meta.update({key: val for key, val in item.items() if key != _META_SENTINEL_KEY})
        else:
            conditions.append(dict(item))
    return (conditions, meta)


def _build_concept_nodes(concepts: Sequence[KbConcept]) -> list[ConceptNode]:
    """将 ORM 概念记录列表转换为纯内存 ConceptNode 序列。"""
    return [
        ConceptNode(
            concept_uid=row.concept_uid,
            name=row.canonical_label,
            parent_concept_uid=row.parent_concept_uid,
            relation_kind=row.relation_kind,
        )
        for row in concepts
    ]


def _build_hierarchy_maps(nodes: Sequence[ConceptNode]) -> tuple[dict[str, str | None], dict[str, list[str]]]:
    """O(N) 单遍构建概念层级的 parent_map 与 children_map。"""
    parent_map: dict[str, str | None] = {}
    children_map: dict[str, list[str]] = defaultdict(list)
    seen_edges: set[tuple[str, str]] = set()
    for node in nodes:
        if node.relation_kind in VALID_HIERARCHY_RELATIONS:
            parent_map[node.concept_uid] = node.parent_concept_uid
            if node.parent_concept_uid is not None:
                edge = (node.parent_concept_uid, node.concept_uid)
                if edge not in seen_edges:
                    seen_edges.add(edge)
                    children_map[node.parent_concept_uid].append(node.concept_uid)
        else:
            parent_map.setdefault(node.concept_uid, None)
    return (parent_map, children_map)


def _ancestors_from_map(parent_map: Mapping[str, str | None], concept_uid: str) -> list[str]:
    """基于预建 parent_map 按自底向上顺序返回不含自身的全部祖先标识。"""
    ancestors: list[str] = []
    visited: set[str] = {concept_uid}
    current = parent_map.get(concept_uid)
    while current is not None and current not in visited:
        visited.add(current)
        ancestors.append(current)
        current = parent_map.get(current)
    return ancestors


def _descendants_from_map(children_map: Mapping[str, Sequence[str]], concept_uid: str) -> list[str]:
    """基于预建 children_map 按 BFS 顺序返回不含自身的全部后代标识。"""
    descendants: list[str] = []
    visited: set[str] = {concept_uid}
    queue: deque[str] = deque([concept_uid])
    while queue:
        current = queue.popleft()
        for child_uid in children_map.get(current, ()):
            if child_uid in visited:
                continue
            visited.add(child_uid)
            descendants.append(child_uid)
            queue.append(child_uid)
    return descendants


def _serialize_concept(
    concept: KbConcept,
    nodes: Sequence[ConceptNode],
    *,
    parent_map: Mapping[str, str | None] | None = None,
    children_map: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, Any]:
    """将概念 ORM 记录与层级闭包信息序列化为接口响应字典（支持复用 O(N) 预建父子映射）。"""
    if parent_map is not None and children_map is not None:
        ancestor_uids = _ancestors_from_map(parent_map, concept.concept_uid)
        descendant_uids = _descendants_from_map(children_map, concept.concept_uid)
    else:
        ancestor_uids = get_ancestor_uids(nodes, concept.concept_uid, include_self=False)
        descendant_uids = get_descendant_uids(nodes, concept.concept_uid, include_self=False)
    return {
        "concept_uid": concept.concept_uid,
        "tenant_id": concept.tenant_id,
        "kb_id": concept.kb_id,
        "concept_code": concept.concept_code,
        "canonical_label": concept.canonical_label,
        "parent_concept_uid": concept.parent_concept_uid,
        "relation_kind": concept.relation_kind,
        "attributes_schema_json": dict(concept.attributes_schema_json or {}),
        "review_status": concept.review_status,
        "ancestor_uids": ancestor_uids,
        "descendant_uids": descendant_uids,
    }


def _serialize_entity(entity: KbEntity) -> dict[str, Any]:
    """将资产实体 ORM 记录及其别称序列化为接口响应字典。"""
    attrs = dict(entity.attributes_json or {})
    aliases = _extract_entity_aliases(attrs)
    return {
        "entity_uid": entity.entity_uid,
        "tenant_id": entity.tenant_id,
        "kb_id": entity.kb_id,
        "concept_uid": entity.concept_uid,
        "namespace": entity.namespace,
        "external_asset_code": entity.external_asset_code,
        "entity_name": entity.entity_name,
        "site_code": entity.site_code,
        "aliases": aliases,
        "attributes_json": attrs,
    }


def _serialize_assertion(row: KbOntologyRule) -> dict[str, Any]:
    """将双时态本体规则 ORM 记录序列化为接口响应字典。"""
    all_of, meta = _decode_all_of_json(row.all_of_json)
    raw_any_of = meta.get("any_of")
    any_of = [dict(item) for item in raw_any_of if isinstance(item, dict)] if isinstance(raw_any_of, list) else []
    conclusion = str(meta["conclusion"]) if isinstance(meta.get("conclusion"), str) else None
    subject_entity_uid = str(meta["subject_entity_uid"]) if isinstance(meta.get("subject_entity_uid"), str) else None
    return {
        "assertion_uid": row.rule_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "doc_uid": row.doc_uid,
        "doc_version": int(row.doc_version),
        "build_uid": row.build_uid,
        "node_id": row.node_id,
        "subject_ref": row.subject_ref,
        "subject_entity_uid": subject_entity_uid,
        "predicate": row.predicate,
        "target_concept_uid": row.target_concept_uid,
        "all_of": all_of,
        "any_of": any_of,
        "except_if": [dict(item) for item in (row.except_if_json or []) if isinstance(item, dict)],
        "conclusion": conclusion,
        "value_json": meta.get("value_json"),
        "evidence_refs": [str(item) for item in (row.evidence_refs_json or [])],
        "review_status": row.review_status,
        "valid_from": _format_dt(row.valid_from),
        "valid_to": _format_dt(row.valid_to),
        "system_from": _format_dt(row.system_from) or "",
        "system_to": _format_dt(row.system_to),
    }


def _assertion_to_rule(row: KbOntologyRule) -> ClauseApplicabilityRule:
    """将持久化本体规则转换为适用性引擎可执行的 ClauseApplicabilityRule 对象。"""
    all_of, meta = _decode_all_of_json(row.all_of_json)
    raw_any_of = meta.get("any_of")
    any_of = [dict(item) for item in raw_any_of if isinstance(item, dict)] if isinstance(raw_any_of, list) else []
    conclusion = str(meta["conclusion"]) if isinstance(meta.get("conclusion"), str) else None
    clause_id = row.subject_ref.strip() if row.subject_ref and row.subject_ref.strip() else row.rule_uid
    return ClauseApplicabilityRule(
        clause_id=clause_id,
        all_of=all_of,
        any_of=any_of,
        except_if=[dict(item) for item in (row.except_if_json or []) if isinstance(item, dict)],
        conclusion=conclusion,
    )


async def _load_kb_concepts(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> list[KbConcept]:
    """加载目标租户与知识库下的全部未删除受控概念记录。"""
    return list(
        (
            await session.execute(
                select(KbConcept)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                )
                .order_by(KbConcept.id.asc()),
            )
        )
        .scalars()
        .all(),
    )


async def create_concept(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    concept_code: str,
    canonical_label: str,
    parent_concept_uid: str | None = None,
    relation_kind: str = ConceptRelationType.IS_A.value,
    attributes_schema_json: dict[str, Any] | None = None,
    review_status: str = OntologyReviewStatus.CANDIDATE.value,
    concept_uid: str | None = None,
) -> dict[str, Any]:
    """创建受控本体概念，校验同库父概念归属与层级 DAG 无环约束。"""
    cleaned_code = concept_code.strip()
    cleaned_label = canonical_label.strip()
    if not cleaned_code or not cleaned_label:
        raise CustomException(status_code=400, detail="概念编码与规范名称不能为空", custom_code=40001)

    valid_relations = {item.value for item in ConceptRelationType}
    if relation_kind not in valid_relations:
        raise CustomException(
            status_code=400,
            detail=f"不支持的概念层级关系类型: {relation_kind}",
            custom_code=40051,
        )

    allowed_initial_statuses = {OntologyReviewStatus.CANDIDATE.value, OntologyReviewStatus.APPROVED.value}
    if review_status not in allowed_initial_statuses:
        raise CustomException(
            status_code=400,
            detail=f"不支持的概念初始审核状态: {review_status}",
            custom_code=40051,
        )

    resolved_uid = concept_uid.strip() if isinstance(concept_uid, str) and concept_uid.strip() else generate_uuid7()
    cleaned_parent = parent_concept_uid.strip() if isinstance(parent_concept_uid, str) and parent_concept_uid.strip() else None

    existing_concepts = await _load_kb_concepts(session, tenant_id, kb_id)
    existing_nodes = _build_concept_nodes(existing_concepts)

    # 先执行自环与环路校验，确保显式自环（candidate_uid == parent_concept_uid）立即触发 400/40051。
    if cleaned_parent is not None:
        validate_concept_hierarchy_acyclic(
            existing_nodes,
            candidate_uid=resolved_uid,
            candidate_parent_uid=cleaned_parent,
        )

    if any(row.concept_code == cleaned_code for row in existing_concepts):
        raise CustomException(
            status_code=409,
            detail=f"概念编码已存在: {cleaned_code}",
            custom_code=40951,
        )

    if any(row.concept_uid == resolved_uid for row in existing_concepts):
        raise CustomException(
            status_code=409,
            detail=f"概念唯一标识已存在: {resolved_uid}",
            custom_code=40951,
        )

    if concept_uid is not None:
        global_dup = (
            await session.execute(
                select(KbConcept.concept_uid).where(KbConcept.concept_uid == resolved_uid),
            )
        ).scalar_one_or_none()
        if global_dup is not None:
            raise CustomException(
                status_code=409,
                detail=f"概念唯一标识已被占用: {resolved_uid}",
                custom_code=40951,
            )

    by_uid = {row.concept_uid: row for row in existing_concepts}
    if cleaned_parent is not None and cleaned_parent not in by_uid:
        raise CustomException(
            status_code=404,
            detail=f"父概念不存在于当前租户与知识库: {cleaned_parent}",
            custom_code=40451,
        )

    created = KbConcept(
        concept_uid=resolved_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        concept_code=cleaned_code,
        canonical_label=cleaned_label,
        parent_concept_uid=cleaned_parent,
        relation_kind=relation_kind,
        attributes_schema_json=dict(attributes_schema_json or {}),
        review_status=review_status,
    )
    session.add(created)
    try:
        await session.flush()
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise CustomException(
            status_code=409,
            detail=f"概念编码或唯一标识冲突: {cleaned_code}",
            custom_code=40951,
        ) from exc
    await session.refresh(created)

    updated_nodes = _build_concept_nodes([*existing_concepts, created])
    return _serialize_concept(created, updated_nodes)


async def update_concept(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    concept_uid: str,
    *,
    canonical_label: str | None = None,
    parent_concept_uid: str | None = None,
    clear_parent: bool = False,
    relation_kind: str | None = None,
    attributes_schema_json: dict[str, Any] | None = None,
    review_status: str | None = None,
) -> dict[str, Any]:
    """更新受控本体概念的父节点、名称或属性约束，修改父节点前强制校验无环。"""
    existing_concepts = await _load_kb_concepts(session, tenant_id, kb_id)
    by_uid = {row.concept_uid: row for row in existing_concepts}
    target = by_uid.get(concept_uid)
    if target is None:
        raise CustomException(
            status_code=404,
            detail=f"受控概念不存在于当前知识库: {concept_uid}",
            custom_code=40451,
        )

    next_parent: str | None
    if clear_parent:
        next_parent = None
    elif parent_concept_uid is not None:
        next_parent = parent_concept_uid.strip() or None
    else:
        next_parent = target.parent_concept_uid

    if next_parent is not None:
        if next_parent != target.concept_uid and next_parent not in by_uid:
            raise CustomException(
                status_code=404,
                detail=f"父概念不存在于当前租户与知识库: {next_parent}",
                custom_code=40451,
            )
        existing_nodes = _build_concept_nodes(existing_concepts)
        validate_concept_hierarchy_acyclic(
            existing_nodes,
            candidate_uid=target.concept_uid,
            candidate_parent_uid=next_parent,
        )

    if canonical_label is not None:
        cleaned_label = canonical_label.strip()
        if not cleaned_label:
            raise CustomException(status_code=400, detail="概念规范名称不能为空", custom_code=40001)
        target.canonical_label = cleaned_label

    if clear_parent or parent_concept_uid is not None:
        target.parent_concept_uid = next_parent

    if relation_kind is not None:
        if relation_kind not in {item.value for item in ConceptRelationType}:
            raise CustomException(
                status_code=400,
                detail=f"不支持的概念层级关系类型: {relation_kind}",
                custom_code=40051,
            )
        target.relation_kind = relation_kind

    if attributes_schema_json is not None:
        target.attributes_schema_json = dict(attributes_schema_json)

    if review_status is not None:
        if review_status not in {item.value for item in OntologyReviewStatus}:
            raise CustomException(
                status_code=400,
                detail=f"不支持的审核状态: {review_status}",
                custom_code=40051,
            )
        target.review_status = review_status

    target.touch()
    await session.commit()
    await session.refresh(target)

    updated_nodes = _build_concept_nodes(existing_concepts)
    return _serialize_concept(target, updated_nodes)


async def list_concepts(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    parent_concept_uid: str | None = None,
    concept_uid: str | None = None,
    expand: str = "none",
    review_status: str | None = None,
) -> dict[str, Any]:
    """查询受控本体概念列表，支持按父节点过滤及祖先/后代层级闭包扩展。"""
    all_concepts = await _load_kb_concepts(session, tenant_id, kb_id)
    nodes = _build_concept_nodes(all_concepts)
    by_uid = {row.concept_uid: row for row in all_concepts}

    normalized_expand = (expand or "none").strip().lower()
    if normalized_expand not in {"none", "ancestors", "descendants", "both"}:
        raise CustomException(
            status_code=400,
            detail=f"不支持的层级扩展模式: {expand}",
            custom_code=40051,
        )

    selected_uids: list[str]
    expanded_uids: list[str]

    if concept_uid is not None and concept_uid.strip():
        seed_uid = concept_uid.strip()
        if seed_uid not in by_uid:
            return {
                "total": 0,
                "items": [],
                "expanded_concept_uids": [],
            }
        selected_uids = [seed_uid] if normalized_expand == "none" else resolve_concept_closure(nodes, [seed_uid], direction=normalized_expand)
        expanded_uids = list(selected_uids)
    elif parent_concept_uid is not None and parent_concept_uid.strip():
        parent_uid = parent_concept_uid.strip()
        direct_children = [row.concept_uid for row in all_concepts if row.parent_concept_uid == parent_uid]
        if normalized_expand == "none":
            selected_uids = direct_children
            expanded_uids = list(direct_children)
        elif normalized_expand == "descendants":
            descendants = get_descendant_uids(nodes, parent_uid, include_self=False) if parent_uid in by_uid else direct_children
            selected_uids = descendants
            expanded_uids = list(descendants)
        elif normalized_expand == "ancestors":
            seeds = [parent_uid] if parent_uid in by_uid else direct_children
            selected_uids = resolve_concept_closure(nodes, seeds, direction="ancestors")
            expanded_uids = list(selected_uids)
        else:
            seeds = [parent_uid] if parent_uid in by_uid else direct_children
            selected_uids = resolve_concept_closure(nodes, seeds, direction="both")
            expanded_uids = list(selected_uids)
    else:
        selected_uids = [row.concept_uid for row in all_concepts]
        expanded_uids = list(selected_uids)

    selected_set = set(selected_uids)
    filtered_rows = [row for row in all_concepts if row.concept_uid in selected_set and (review_status is None or row.review_status == review_status)]
    parent_map, children_map = _build_hierarchy_maps(nodes)
    items = [_serialize_concept(row, nodes, parent_map=parent_map, children_map=children_map) for row in filtered_rows]
    return {
        "total": len(items),
        "items": items,
        "expanded_concept_uids": [uid for uid in expanded_uids if uid in {row.concept_uid for row in filtered_rows}],
    }


async def create_entity(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    concept_uid: str,
    external_asset_code: str,
    entity_name: str,
    namespace: str = "default",
    site_code: str | None = None,
    aliases: Sequence[str] | None = None,
    attributes_json: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """创建受控概念下的资产实体及其别称（校验概念归属当前租户与知识库）。"""
    cleaned_concept_uid = concept_uid.strip()
    cleaned_namespace = namespace.strip() or "default"
    cleaned_asset_code = external_asset_code.strip()
    cleaned_name = entity_name.strip()
    if not cleaned_concept_uid or not cleaned_asset_code or not cleaned_name:
        raise CustomException(status_code=400, detail="概念标识、外部资产编码与实体名称不能为空", custom_code=40001)

    concept = (
        await session.execute(
            select(KbConcept).where(
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
                KbConcept.concept_uid == cleaned_concept_uid,
                or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()
    if concept is None:
        raise CustomException(
            status_code=404,
            detail=f"所属受控概念不存在于当前知识库: {cleaned_concept_uid}",
            custom_code=40451,
        )

    duplicate = (
        await session.execute(
            select(KbEntity.entity_uid).where(
                KbEntity.tenant_id == tenant_id,
                KbEntity.kb_id == kb_id,
                KbEntity.namespace == cleaned_namespace,
                KbEntity.external_asset_code == cleaned_asset_code,
            ),
        )
    ).scalar_one_or_none()
    if duplicate is not None:
        raise CustomException(
            status_code=409,
            detail=f"命名空间 {cleaned_namespace} 下外部资产编码已存在: {cleaned_asset_code}",
            custom_code=40951,
        )

    merged_attrs = dict(attributes_json or {})
    embedded_aliases = _extract_entity_aliases(merged_attrs)
    normalized_aliases = _normalize_aliases([*embedded_aliases, *(aliases or [])])
    merged_attrs["aliases"] = normalized_aliases

    entity = KbEntity(
        entity_uid=generate_uuid7(),
        tenant_id=tenant_id,
        kb_id=kb_id,
        concept_uid=cleaned_concept_uid,
        namespace=cleaned_namespace,
        external_asset_code=cleaned_asset_code,
        entity_name=cleaned_name,
        site_code=site_code.strip() if isinstance(site_code, str) and site_code.strip() else None,
        attributes_json=merged_attrs,
    )
    session.add(entity)
    try:
        await session.flush()
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise CustomException(
            status_code=409,
            detail=f"命名空间 {cleaned_namespace} 下外部资产编码已存在: {cleaned_asset_code}",
            custom_code=40951,
        ) from exc
    await session.refresh(entity)
    return _serialize_entity(entity)


async def list_entities(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    concept_uid: str | None = None,
    include_descendants: bool = False,
    namespace: str | None = None,
    site_code: str | None = None,
    keyword: str | None = None,
) -> dict[str, Any]:
    """查询当前租户与知识库下的资产实体及别称列表。"""
    stmt = select(KbEntity).where(
        KbEntity.tenant_id == tenant_id,
        KbEntity.kb_id == kb_id,
        or_(KbEntity.is_deleted.is_(None), KbEntity.is_deleted == 0),
    )
    if concept_uid is not None and concept_uid.strip():
        cleaned_concept_uid = concept_uid.strip()
        if include_descendants:
            concepts = await _load_kb_concepts(session, tenant_id, kb_id)
            nodes = _build_concept_nodes(concepts)
            target_uids = get_descendant_uids(nodes, cleaned_concept_uid, include_self=True)
            if cleaned_concept_uid not in target_uids:
                target_uids.append(cleaned_concept_uid)
            stmt = stmt.where(KbEntity.concept_uid.in_(target_uids))
        else:
            stmt = stmt.where(KbEntity.concept_uid == cleaned_concept_uid)

    if namespace is not None and namespace.strip():
        stmt = stmt.where(KbEntity.namespace == namespace.strip())
    if site_code is not None and site_code.strip():
        stmt = stmt.where(KbEntity.site_code == site_code.strip())

    rows = list((await session.execute(stmt.order_by(KbEntity.id.asc()))).scalars().all())
    serialized = [_serialize_entity(row) for row in rows]

    if keyword is not None and keyword.strip():
        needle = keyword.strip().lower()
        serialized = [
            item
            for item in serialized
            if needle in item["entity_name"].lower()
            or needle in item["external_asset_code"].lower()
            or any(needle in alias.lower() for alias in item["aliases"])
        ]

    return {
        "total": len(serialized),
        "items": serialized,
    }


def _resolve_concept_property_schema(
    concept: KbConcept,
    predicate: str,
) -> tuple[dict[str, Any] | None, list[str] | None]:
    """从概念属性约束中提取面向当前谓词的校验模式与允许定义域概念列表。"""
    raw_schema = dict(concept.attributes_schema_json or {})
    if not raw_schema:
        return (None, None)

    selected_schema: dict[str, Any] | None = None
    predicates_map = raw_schema.get("predicates")
    if isinstance(predicates_map, dict) and isinstance(predicates_map.get(predicate), dict):
        selected_schema = dict(predicates_map[predicate])
    elif isinstance(raw_schema.get(predicate), dict):
        selected_schema = dict(raw_schema[predicate])
    elif any(key in raw_schema for key in _SCHEMA_HINT_KEYS):
        selected_schema = dict(raw_schema)

    allowed_domains: list[str] | None = None
    raw_domains = (
        selected_schema.get("allowed_domain_uids")
        if isinstance(selected_schema, dict) and "allowed_domain_uids" in selected_schema
        else raw_schema.get("allowed_domain_uids")
    )
    if isinstance(raw_domains, list):
        allowed_domains = [str(uid) for uid in raw_domains if str(uid).strip()]

    return (selected_schema, allowed_domains)


def _format_validation_issues(issues: Sequence[Any]) -> list[dict[str, str]]:
    """将断言校验器返回的 ValidationIssue 对象统一转换为可序列化字典列表。"""
    formatted: list[dict[str, str]] = []
    for issue in issues:
        if is_dataclass(issue) and not isinstance(issue, type):
            raw = asdict(issue)
            formatted.append(
                {
                    "field": str(raw.get("field", "")),
                    "code": str(raw.get("code", "")),
                    "message": str(raw.get("message", "")),
                },
            )
        elif isinstance(issue, Mapping):
            formatted.append(
                {
                    "field": str(issue.get("field", "")),
                    "code": str(issue.get("code", "")),
                    "message": str(issue.get("message", "")),
                },
            )
    return formatted


def _validate_assertion_against_concept(
    *,
    concept: KbConcept,
    all_nodes: Sequence[ConceptNode],
    predicate: str,
    value_json: Any,
    all_of: Sequence[dict[str, Any]],
    any_of: Sequence[dict[str, Any]],
    except_if: Sequence[dict[str, Any]],
) -> None:
    """调用纯本体断言校验器校验断言载荷、定义域与条件字段类型约束。"""
    property_schema, allowed_domains = _resolve_concept_property_schema(concept, predicate)

    all_issues: list[dict[str, str]] = []
    if value_json is not None or property_schema is not None or allowed_domains is not None:
        target_payload: Any = (
            value_json
            if value_json is not None
            else {
                "all_of": list(all_of),
                "any_of": list(any_of),
                "except_if": list(except_if),
            }
        )
        # 若概念模式仅描述单值标量约束而调用方提交的是条件型断言且未传 value_json，仅保留定义域与谓词校验。
        effective_schema = property_schema
        if value_json is None and isinstance(property_schema, dict) and property_schema.get("type") not in {None, "object"}:
            effective_schema = None

        result = validate_assertion_payload(
            predicate=predicate,
            value_json=target_payload,
            property_schema=effective_schema,
            subject_concept_uid=concept.concept_uid,
            allowed_domain_uids=allowed_domains,
            concept_nodes=all_nodes,
        )
        if not result.valid:
            all_issues.extend(_format_validation_issues(result.issues))
    else:
        base_result = validate_assertion_payload(
            predicate=predicate,
            value_json={"all_of": list(all_of), "any_of": list(any_of), "except_if": list(except_if)},
            property_schema=None,
            subject_concept_uid=concept.concept_uid,
            allowed_domain_uids=None,
            concept_nodes=all_nodes,
        )
        if not base_result.valid:
            all_issues.extend(_format_validation_issues(base_result.issues))

    raw_fields_schema = (concept.attributes_schema_json or {}).get("fields")
    if isinstance(raw_fields_schema, dict):
        for cond in (*all_of, *any_of, *except_if):
            if not isinstance(cond, dict):
                continue
            field_name = str(cond.get("field") or "").strip()
            if not field_name or field_name not in raw_fields_schema:
                continue
            field_schema = raw_fields_schema[field_name]
            if not isinstance(field_schema, dict):
                continue
            cond_value = cond.get("value")
            values_to_check = cond_value if cond.get("op") in {"in", "not_in"} and isinstance(cond_value, list) else [cond_value]
            for single_val in values_to_check:
                field_res = validate_assertion_payload(
                    predicate=f"{predicate}.{field_name}",
                    value_json=single_val,
                    property_schema=field_schema,
                    subject_concept_uid=concept.concept_uid,
                    allowed_domain_uids=None,
                )
                if not field_res.valid:
                    all_issues.extend(_format_validation_issues(field_res.issues))

    if all_issues:
        raise CustomException(
            status_code=400,
            detail=f"断言载荷校验失败: {all_issues[0]['message']}",
            custom_code=40052,
            data={"issues": all_issues},
        )


async def _acquire_assertion_supersession_lock(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    subject_ref: str,
    predicate: str,
) -> None:
    """在 PostgreSQL 方言下获取事务级咨询锁以串行化同一主语与谓词的并发审批替代。"""
    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind is not None else ""
    if dialect_name != "postgresql":
        return
    lock_payload = f"{tenant_id}\x1f{kb_id}\x1f{subject_ref}\x1f{predicate}".encode()
    lock_key = int.from_bytes(
        hashlib.blake2b(lock_payload, digest_size=8).digest(),
        byteorder="big",
        signed=True,
    )
    await session.execute(text("SELECT pg_advisory_xact_lock(:lock_key)"), {"lock_key": lock_key})


async def _supersede_open_approved_assertions(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    subject_ref: str,
    predicate: str,
    exclude_assertion_uid: str | None,
    superseded_at: datetime,
    explicit_timestamp: bool,
) -> tuple[list[str], datetime]:
    """原子闭合同一 (tenant_id, kb_id, subject_ref, predicate) 下所有开放 APPROVED 断言。"""
    await _acquire_assertion_supersession_lock(
        session,
        tenant_id=tenant_id,
        kb_id=kb_id,
        subject_ref=subject_ref,
        predicate=predicate,
    )

    stmt = select(KbOntologyRule.rule_uid, KbOntologyRule.system_from).where(
        KbOntologyRule.tenant_id == tenant_id,
        KbOntologyRule.kb_id == kb_id,
        KbOntologyRule.subject_ref == subject_ref,
        KbOntologyRule.predicate == predicate,
        KbOntologyRule.review_status.in_(
            (
                OntologyReviewStatus.APPROVED.value,
                OntologyReviewStatus.ENFORCED.value,
            ),
        ),
        KbOntologyRule.system_to.is_(None),
        or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
    )
    if exclude_assertion_uid:
        stmt = stmt.where(KbOntologyRule.rule_uid != exclude_assertion_uid)

    open_rows = list((await session.execute(stmt.order_by(KbOntologyRule.id.asc()))).all())
    if not open_rows:
        return ([], superseded_at)

    effective_ts = superseded_at
    if not explicit_timestamp:
        max_existing_from = max((sys_from for _, sys_from in open_rows if sys_from is not None), default=None)
        if max_existing_from is not None and effective_ts <= max_existing_from:
            effective_ts = max_existing_from + timedelta(microseconds=1)

    superseded_uids: list[str] = []
    final_closed_to = effective_ts
    final_new_system_from = effective_ts
    for old_uid, old_sys_from in open_rows:
        closed_system_to, new_system_from = compute_supersession_window(
            existing_system_from=old_sys_from,
            superseded_at=effective_ts,
        )
        superseded_uids.append(str(old_uid))
        final_closed_to = closed_system_to
        final_new_system_from = new_system_from

    now_audit = shanghai_now(naive=True)
    now_epoch_ts = int(time.time())
    await close_open_approved_rules(
        session,
        tenant_id=tenant_id,
        kb_id=kb_id,
        subject_ref=subject_ref,
        predicate=predicate,
        close_system_time=final_closed_to,
        now_audit=now_audit,
        now_epoch_ts=now_epoch_ts,
        exclude_rule_uid=exclude_assertion_uid,
    )

    return (superseded_uids, final_new_system_from)


async def create_assertion(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    predicate: str = "APPLIES_TO",
    subject_ref: str | None = None,
    subject_entity_uid: str | None = None,
    target_concept_uid: str | None = None,
    doc_uid: str | None = None,
    source_doc_uid: str | None = None,
    doc_version: int | None = None,
    build_uid: str | None = None,
    node_id: str | None = None,
    all_of: Sequence[dict[str, Any]] | None = None,
    any_of: Sequence[dict[str, Any]] | None = None,
    except_if: Sequence[dict[str, Any]] | None = None,
    conclusion: str | None = None,
    value_json: Any = None,
    evidence_refs: Sequence[str] | None = None,
    review_status: str = OntologyReviewStatus.CANDIDATE.value,
    valid_from: datetime | None = None,
    valid_to: datetime | None = None,
    system_from: datetime | None = None,
) -> dict[str, Any]:
    """创建双时态适用性断言，严格校验同库实体、概念、来源文档与载荷类型约束。"""
    cleaned_predicate = predicate.strip()
    if not cleaned_predicate:
        raise CustomException(status_code=400, detail="断言谓词 predicate 不能为空", custom_code=40052)

    if review_status not in {OntologyReviewStatus.CANDIDATE.value, OntologyReviewStatus.APPROVED.value}:
        raise CustomException(
            status_code=400,
            detail=f"不支持的断言初始状态: {review_status}",
            custom_code=40052,
        )

    entity: KbEntity | None = None
    cleaned_entity_uid = subject_entity_uid.strip() if isinstance(subject_entity_uid, str) and subject_entity_uid.strip() else None
    if cleaned_entity_uid is not None:
        entity = (
            await session.execute(
                select(KbEntity).where(
                    KbEntity.tenant_id == tenant_id,
                    KbEntity.kb_id == kb_id,
                    KbEntity.entity_uid == cleaned_entity_uid,
                    or_(KbEntity.is_deleted.is_(None), KbEntity.is_deleted == 0),
                ),
            )
        ).scalar_one_or_none()
        if entity is None:
            raise CustomException(
                status_code=404,
                detail=f"主语实体不存在于当前知识库: {cleaned_entity_uid}",
                custom_code=40452,
            )

    resolved_concept_uid = (
        target_concept_uid.strip() if isinstance(target_concept_uid, str) and target_concept_uid.strip() else (entity.concept_uid if entity is not None else "")
    )
    if not resolved_concept_uid:
        raise CustomException(
            status_code=400,
            detail="必须提供 target_concept_uid 或 subject_entity_uid",
            custom_code=40052,
        )

    all_concepts = await _load_kb_concepts(session, tenant_id, kb_id)
    concept = next((item for item in all_concepts if item.concept_uid == resolved_concept_uid), None)
    if concept is None:
        raise CustomException(
            status_code=404,
            detail=f"目标受控概念不存在于当前知识库: {resolved_concept_uid}",
            custom_code=40451,
        )

    resolved_subject_ref = subject_ref.strip() if isinstance(subject_ref, str) and subject_ref.strip() else (entity.entity_uid if entity is not None else "")
    if not resolved_subject_ref:
        raise CustomException(
            status_code=400,
            detail="必须提供 subject_ref 或 subject_entity_uid",
            custom_code=40052,
        )

    raw_doc_uid = doc_uid if (isinstance(doc_uid, str) and doc_uid.strip()) else source_doc_uid
    resolved_doc_uid = raw_doc_uid.strip() if isinstance(raw_doc_uid, str) and raw_doc_uid.strip() else ""
    resolved_doc_version = int(doc_version) if doc_version is not None else 1
    resolved_build_uid = build_uid.strip() if isinstance(build_uid, str) and build_uid.strip() else ""

    if resolved_doc_uid:
        doc = (
            await session.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == resolved_doc_uid,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                ),
            )
        ).scalar_one_or_none()
        if doc is None:
            raise CustomException(
                status_code=404,
                detail=f"来源文档不存在于当前知识库: {resolved_doc_uid}",
                custom_code=40404,
            )
        if doc_version is None:
            resolved_doc_version = int(doc.active_version or doc.latest_version or 1)
        if not resolved_build_uid:
            resolved_build_uid = doc.active_build_uid or "manual"
    elif not resolved_build_uid:
        resolved_build_uid = "manual"

    norm_valid_from = _to_naive_shanghai(valid_from)
    norm_valid_to = _to_naive_shanghai(valid_to)
    _validate_valid_interval(norm_valid_from, norm_valid_to)

    norm_all_of = [dict(item) for item in (all_of or []) if isinstance(item, dict)]
    norm_any_of = [dict(item) for item in (any_of or []) if isinstance(item, dict)]
    norm_except_if = [dict(item) for item in (except_if or []) if isinstance(item, dict)]

    _validate_assertion_against_concept(
        concept=concept,
        all_nodes=_build_concept_nodes(all_concepts),
        predicate=cleaned_predicate,
        value_json=value_json,
        all_of=norm_all_of,
        any_of=norm_any_of,
        except_if=norm_except_if,
    )

    explicit_sys_from = system_from is not None
    norm_system_from = _to_naive_shanghai(system_from) or shanghai_now(naive=True)
    if review_status == OntologyReviewStatus.APPROVED.value:
        _, norm_system_from = await _supersede_open_approved_assertions(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            subject_ref=resolved_subject_ref,
            predicate=cleaned_predicate,
            exclude_assertion_uid=None,
            superseded_at=norm_system_from,
            explicit_timestamp=explicit_sys_from,
        )

    encoded_all_of = _encode_all_of_json(
        norm_all_of,
        any_of=norm_any_of,
        conclusion=conclusion,
        value_json=value_json,
        subject_entity_uid=cleaned_entity_uid,
    )

    assertion = await create_ontology_rule(
        session,
        rule_uid=generate_uuid7(),
        tenant_id=tenant_id,
        kb_id=kb_id,
        module_code="default",
        doc_uid=resolved_doc_uid,
        doc_version=resolved_doc_version,
        build_uid=resolved_build_uid,
        node_id=node_id.strip() if isinstance(node_id, str) and node_id.strip() else None,
        subject_ref=resolved_subject_ref,
        predicate=cleaned_predicate,
        target_concept_uid=resolved_concept_uid,
        all_of_json=encoded_all_of,
        except_if_json=norm_except_if,
        evidence_refs_json=[str(ref).strip() for ref in (evidence_refs or []) if str(ref).strip()],
        review_status=review_status,
        valid_from=norm_valid_from,
        valid_to=norm_valid_to,
        system_from=norm_system_from,
        system_to=None,
        auto_commit=True,
    )
    return _serialize_assertion(assertion)


async def list_assertions(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    status: str | None = None,
    subject_ref: str | None = None,
    subject_entity_uid: str | None = None,
    predicate: str | None = None,
    target_concept_uid: str | None = None,
    doc_uid: str | None = None,
    source_doc_uid: str | None = None,
    valid_at: datetime | None = None,
    system_at: datetime | None = None,
) -> dict[str, Any]:
    """查询双时态断言列表，支持状态、主语实体、谓词、来源文档及双时态时间点回放过滤。"""
    stmt = select(KbOntologyRule).where(
        KbOntologyRule.tenant_id == tenant_id,
        KbOntologyRule.kb_id == kb_id,
        or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
    )

    cleaned_status = status.strip().upper() if isinstance(status, str) and status.strip() else None
    if cleaned_status is not None:
        stmt = stmt.where(KbOntologyRule.review_status == cleaned_status)

    if predicate is not None and predicate.strip():
        stmt = stmt.where(KbOntologyRule.predicate == predicate.strip())

    if target_concept_uid is not None and target_concept_uid.strip():
        stmt = stmt.where(KbOntologyRule.target_concept_uid == target_concept_uid.strip())

    resolved_doc = (
        doc_uid.strip()
        if isinstance(doc_uid, str) and doc_uid.strip()
        else (source_doc_uid.strip() if isinstance(source_doc_uid, str) and source_doc_uid.strip() else None)
    )
    if resolved_doc is not None:
        stmt = stmt.where(KbOntologyRule.doc_uid == resolved_doc)

    rows = list((await session.execute(stmt.order_by(KbOntologyRule.id.asc()))).scalars().all())

    bitemporal_query = valid_at is not None or system_at is not None
    resolved_valid_at = _to_naive_shanghai(valid_at) or shanghai_now(naive=True)
    resolved_system_at = _to_naive_shanghai(system_at) or shanghai_now(naive=True)

    subject_filter = subject_ref.strip() if isinstance(subject_ref, str) and subject_ref.strip() else None
    entity_filter = subject_entity_uid.strip() if isinstance(subject_entity_uid, str) and subject_entity_uid.strip() else None

    items: list[dict[str, Any]] = []
    for row in rows:
        if bitemporal_query:
            if cleaned_status is None and row.review_status == OntologyReviewStatus.REJECTED.value:
                continue
            if not is_bitemporal_visible(
                valid_from=row.valid_from,
                valid_to=row.valid_to,
                system_from=row.system_from,
                system_to=row.system_to,
                valid_at=resolved_valid_at,
                system_at=resolved_system_at,
            ):
                continue

        serialized = _serialize_assertion(row)
        if subject_filter is not None and serialized["subject_ref"] != subject_filter:
            continue
        if entity_filter is not None and serialized["subject_entity_uid"] != entity_filter and serialized["subject_ref"] != entity_filter:
            continue
        items.append(serialized)

    return {
        "total": len(items),
        "items": items,
    }


async def review_assertion(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    assertion_uid: str,
    *,
    action: str,
    valid_from: datetime | None = None,
    valid_to: datetime | None = None,
    reviewed_at: datetime | None = None,
) -> dict[str, Any]:
    """审核候选断言（CANDIDATE -> APPROVED / REJECTED），审批时原子闭合旧版实现仅追加双时态历史。"""
    row = (
        await session.execute(
            select(KbOntologyRule).where(
                KbOntologyRule.tenant_id == tenant_id,
                KbOntologyRule.kb_id == kb_id,
                KbOntologyRule.rule_uid == assertion_uid,
                or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(
            status_code=404,
            detail=f"断言不存在于当前知识库: {assertion_uid}",
            custom_code=40453,
        )

    normalized_action = action.strip().upper()
    if normalized_action in {"APPROVE", "APPROVED"}:
        target_status = OntologyReviewStatus.APPROVED.value
    elif normalized_action in {"REJECT", "REJECTED"}:
        target_status = OntologyReviewStatus.REJECTED.value
    else:
        raise CustomException(
            status_code=400,
            detail=f"不支持的断言审核动作: {action}",
            custom_code=40052,
        )

    if row.review_status not in {
        OntologyReviewStatus.CANDIDATE.value,
        OntologyReviewStatus.ADVISORY.value,
    }:
        raise CustomException(
            status_code=409,
            detail=f"断言当前处于 {row.review_status} 状态，无法重复审核",
            custom_code=40952,
        )
    source_status = str(row.review_status)

    explicit_ts = reviewed_at is not None
    now_ts = _to_naive_shanghai(reviewed_at) or shanghai_now(naive=True)
    now_audit = shanghai_now(naive=True)
    now_epoch_ts = int(time.time())
    superseded_uids: list[str] = []

    if target_status == OntologyReviewStatus.APPROVED.value:
        next_valid_from = _to_naive_shanghai(valid_from) if valid_from is not None else row.valid_from
        next_valid_to = _to_naive_shanghai(valid_to) if valid_to is not None else row.valid_to
        _validate_valid_interval(next_valid_from, next_valid_to)

        superseded_uids, effective_system_from = await _supersede_open_approved_assertions(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            subject_ref=row.subject_ref,
            predicate=row.predicate,
            exclude_assertion_uid=row.rule_uid,
            superseded_at=now_ts,
            explicit_timestamp=explicit_ts,
        )
        updated_count = await transition_rule_review_status(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            rule_uid=assertion_uid,
            from_status=source_status,
            to_status=OntologyReviewStatus.APPROVED.value,
            now_audit=now_audit,
            now_epoch_ts=now_epoch_ts,
            valid_from=next_valid_from,
            valid_to=next_valid_to,
            update_valid_window=True,
            system_from=effective_system_from,
            system_to=None,
        )
    else:
        close_ts = now_ts
        if not explicit_ts and row.system_from is not None and close_ts < row.system_from:
            close_ts = row.system_from
        updated_count = await transition_rule_review_status(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            rule_uid=assertion_uid,
            from_status=source_status,
            to_status=OntologyReviewStatus.REJECTED.value,
            now_audit=now_audit,
            now_epoch_ts=now_epoch_ts,
            system_to=close_ts,
        )

    if updated_count != 1:
        await session.rollback()
        raise CustomException(
            status_code=409,
            detail=f"断言已被其他请求审核，无法重复审核: {assertion_uid}",
            custom_code=40952,
        )

    await session.commit()
    await session.refresh(row)
    return {
        "assertion": _serialize_assertion(row),
        "superseded_assertion_uids": superseded_uids,
    }


def _normalize_outcome_item(item: Any) -> dict[str, Any]:
    """将适用性单条判定结果对象或字典规范化为标准字典。"""
    if is_dataclass(item) and not isinstance(item, type):
        raw = asdict(item)
    elif isinstance(item, Mapping):
        raw = dict(item)
    else:
        raw = {}
    return {
        "clause_id": str(raw.get("clause_id") or ""),
        "status": str(raw.get("status") or "pending_confirmation"),
        "matched_conditions": list(raw.get("matched_conditions") or []),
        "failed_conditions": list(raw.get("failed_conditions") or []),
        "missing_slots": [str(slot) for slot in (raw.get("missing_slots") or [])],
        "excluded_by": list(raw.get("excluded_by") or []),
        "conclusion": raw.get("conclusion"),
    }


async def evaluate_applicability(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    facts: Mapping[str, Any],
    rules: Sequence[ClauseApplicabilityRule | Mapping[str, Any]] | None = None,
    doc_uid: str | None = None,
    target_concept_uid: str | None = None,
    valid_at: datetime | None = None,
    system_at: datetime | None = None,
) -> dict[str, Any]:
    """基于开放世界语义与多条款隔离评估显式规则或当前知识库生效 APPROVED 断言规则。"""
    bitemporal_mode = valid_at is not None or system_at is not None
    now_ts = shanghai_now(naive=True)
    today = now_ts.date()
    cleaned_doc_uid = doc_uid.strip() if isinstance(doc_uid, str) and doc_uid.strip() else None

    explicit_doc: KbDocument | None = None
    if cleaned_doc_uid is not None:
        explicit_doc = (
            await session.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == cleaned_doc_uid,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                ),
            )
        ).scalar_one_or_none()
        if explicit_doc is None:
            raise CustomException(
                status_code=404,
                detail=f"来源文档不存在于当前知识库: {cleaned_doc_uid}",
                custom_code=40404,
            )

    resolved_rules: list[ClauseApplicabilityRule] = []
    if rules is not None:
        for rule in rules:
            if isinstance(rule, ClauseApplicabilityRule):
                resolved_rules.append(rule)
            elif isinstance(rule, Mapping):
                resolved_rules.append(
                    ClauseApplicabilityRule(
                        clause_id=str(rule.get("clause_id") or ""),
                        all_of=[dict(c) for c in (rule.get("all_of") or []) if isinstance(c, Mapping)],
                        any_of=[dict(c) for c in (rule.get("any_of") or []) if isinstance(c, Mapping)],
                        except_if=[dict(c) for c in (rule.get("except_if") or []) if isinstance(c, Mapping)],
                        conclusion=str(rule["conclusion"]) if isinstance(rule.get("conclusion"), str) else None,
                    ),
                )
    elif explicit_doc is not None and not bitemporal_mode and not _is_doc_currently_visible(explicit_doc, today=today):
        resolved_rules = []
    else:
        resolved_valid_at = _to_naive_shanghai(valid_at) or now_ts
        resolved_system_at = _to_naive_shanghai(system_at) or now_ts

        stmt = select(KbOntologyRule).where(
            KbOntologyRule.tenant_id == tenant_id,
            KbOntologyRule.kb_id == kb_id,
            or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
        )
        if bitemporal_mode:
            stmt = stmt.where(
                KbOntologyRule.review_status.in_(
                    [
                        OntologyReviewStatus.APPROVED.value,
                        OntologyReviewStatus.ENFORCED.value,
                        OntologyReviewStatus.SUPERSEDED.value,
                    ],
                ),
            )
        else:
            stmt = stmt.where(
                KbOntologyRule.review_status.in_(
                    [
                        OntologyReviewStatus.APPROVED.value,
                        OntologyReviewStatus.ENFORCED.value,
                    ],
                ),
                KbOntologyRule.system_to.is_(None),
            )

        if cleaned_doc_uid is not None:
            stmt = stmt.where(KbOntologyRule.doc_uid == cleaned_doc_uid)
        if target_concept_uid is not None and target_concept_uid.strip():
            stmt = stmt.where(KbOntologyRule.target_concept_uid == target_concept_uid.strip())

        assertion_rows = list((await session.execute(stmt.order_by(KbOntologyRule.id.asc()))).scalars().all())
        host_doc_uids = sorted({row.doc_uid for row in assertion_rows if row.doc_uid})
        host_docs_by_uid: dict[str, KbDocument] = {}
        if host_doc_uids:
            host_doc_rows = list(
                (
                    await session.execute(
                        select(KbDocument).where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.doc_uid.in_(host_doc_uids),
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            host_docs_by_uid = {doc_row.doc_uid: doc_row for doc_row in host_doc_rows}

        for row in assertion_rows:
            if not is_bitemporal_visible(
                valid_from=row.valid_from,
                valid_to=row.valid_to,
                system_from=row.system_from,
                system_to=row.system_to,
                valid_at=resolved_valid_at,
                system_at=resolved_system_at,
            ):
                continue
            if row.doc_uid:
                host_doc = host_docs_by_uid.get(row.doc_uid)
                if host_doc is None or host_doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
                    continue
                if not bitemporal_mode and not _is_doc_currently_visible(host_doc, today=today):
                    continue
                if int(row.doc_version or 0) > 0 and int(row.doc_version) != int(host_doc.active_version or 0):
                    continue
            resolved_rules.append(_assertion_to_rule(row))

    evaluation = evaluate_clauses_with_isolation(resolved_rules, dict(facts))
    raw_outcomes = evaluation.get("outcomes") or []
    return {
        "overall_status": str(evaluation.get("overall_status") or "pending_confirmation"),
        "outcomes": [_normalize_outcome_item(item) for item in raw_outcomes],
        "applicable_clause_ids": [str(cid) for cid in (evaluation.get("applicable_clause_ids") or [])],
        "excluded_clause_ids": [str(cid) for cid in (evaluation.get("excluded_clause_ids") or [])],
        "mismatched_clause_ids": [str(cid) for cid in (evaluation.get("mismatched_clause_ids") or [])],
        "pending_clause_ids": [str(cid) for cid in (evaluation.get("pending_clause_ids") or [])],
        "conflict_clause_ids": [str(cid) for cid in (evaluation.get("conflict_clause_ids") or [])],
        "missing_slots": [str(slot) for slot in (evaluation.get("missing_slots") or [])],
        "conflicts": [dict(c) for c in (evaluation.get("conflicts") or []) if isinstance(c, Mapping)],
        "evaluated_rule_count": len(resolved_rules),
    }


async def analyze_document_ontology_impact(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
) -> dict[str, Any]:
    """分析指定文档的本体影响范围：关联概念闭包、资产实体、全状态断言及受影响下游文档。"""
    doc = (
        await session.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
                KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
            ),
        )
    ).scalar_one_or_none()
    if doc is None:
        raise CustomException(
            status_code=404,
            detail=f"文档不存在于当前知识库: {doc_uid}",
            custom_code=40404,
        )

    doc_assertions = list(
        (
            await session.execute(
                select(KbOntologyRule)
                .where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    KbOntologyRule.doc_uid == doc_uid,
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                )
                .order_by(KbOntologyRule.id.asc()),
            )
        )
        .scalars()
        .all(),
    )

    grouped_assertions: dict[str, list[dict[str, Any]]] = {
        "approved": [],
        "candidate": [],
        "superseded": [],
        "rejected": [],
    }
    direct_concept_uids: list[str] = []
    direct_entity_uids: set[str] = set()
    for row in doc_assertions:
        serialized = _serialize_assertion(row)
        bucket_key = row.review_status.lower()
        grouped_assertions.setdefault(bucket_key, []).append(serialized)
        if row.review_status == OntologyReviewStatus.REJECTED.value:
            continue
        if row.target_concept_uid and row.target_concept_uid not in direct_concept_uids:
            direct_concept_uids.append(row.target_concept_uid)
        if serialized["subject_entity_uid"]:
            direct_entity_uids.add(serialized["subject_entity_uid"])
        if serialized["subject_ref"]:
            direct_entity_uids.add(serialized["subject_ref"])

    all_concepts = await _load_kb_concepts(session, tenant_id, kb_id)
    concept_nodes = _build_concept_nodes(all_concepts)
    concept_by_uid = {row.concept_uid: row for row in all_concepts}

    closure_concept_uids = resolve_concept_closure(concept_nodes, direct_concept_uids, direction="both") if direct_concept_uids else []
    closure_set = set(closure_concept_uids)
    parent_map, children_map = _build_hierarchy_maps(concept_nodes)
    linked_concepts = [
        _serialize_concept(concept_by_uid[uid], concept_nodes, parent_map=parent_map, children_map=children_map)
        for uid in closure_concept_uids
        if uid in concept_by_uid
    ]

    all_entities = list(
        (
            await session.execute(
                select(KbEntity)
                .where(
                    KbEntity.tenant_id == tenant_id,
                    KbEntity.kb_id == kb_id,
                    or_(KbEntity.is_deleted.is_(None), KbEntity.is_deleted == 0),
                )
                .order_by(KbEntity.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    linked_entity_rows = [entity for entity in all_entities if entity.concept_uid in closure_set or entity.entity_uid in direct_entity_uids]
    linked_entity_uids = {entity.entity_uid for entity in linked_entity_rows}
    linked_entities = [_serialize_entity(entity) for entity in linked_entity_rows]

    # 查找共享概念闭包或共享实体的其他文档断言（排除已拒绝、已删除文档与过时版本断言）。
    downstream_meta: dict[str, dict[str, set[str]]] = {}
    if closure_set or linked_entity_uids:
        other_assertion_rows = list(
            (
                await session.execute(
                    select(KbOntologyRule, KbDocument)
                    .join(
                        KbDocument,
                        (KbDocument.tenant_id == KbOntologyRule.tenant_id)
                        & (KbDocument.kb_id == KbOntologyRule.kb_id)
                        & (KbDocument.doc_uid == KbOntologyRule.doc_uid),
                    )
                    .where(
                        KbOntologyRule.tenant_id == tenant_id,
                        KbOntologyRule.kb_id == kb_id,
                        KbOntologyRule.doc_uid != doc_uid,
                        KbOntologyRule.doc_uid != "",
                        KbOntologyRule.review_status != OntologyReviewStatus.REJECTED.value,
                        or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    ),
                )
            ).all(),
        )
        for other, other_doc in other_assertion_rows:
            if int(other.doc_version or 0) > 0 and int(other.doc_version) != int(other_doc.active_version or 0):
                continue
            _, meta = _decode_all_of_json(other.all_of_json)
            other_entity_uid = str(meta["subject_entity_uid"]) if isinstance(meta.get("subject_entity_uid"), str) else None
            matched_concept = other.target_concept_uid in closure_set
            matched_entity = other.subject_ref in linked_entity_uids or (other_entity_uid is not None and other_entity_uid in linked_entity_uids)
            if not matched_concept and not matched_entity:
                continue
            entry = downstream_meta.setdefault(
                other.doc_uid,
                {
                    "reasons": set(),
                    "concepts": set(),
                    "entities": set(),
                    "refs": set(),
                },
            )
            if matched_concept:
                entry["reasons"].add("shared_concept_closure")
                entry["concepts"].add(other.target_concept_uid)
            if matched_entity:
                entry["reasons"].add("shared_entity")
                if other.subject_ref in linked_entity_uids:
                    entry["entities"].add(other.subject_ref)
                if other_entity_uid in linked_entity_uids:
                    entry["entities"].add(other_entity_uid)

    # 补充显式跨文档引用/修订边（KbDocReference）指向或源自当前文档的下游文档。
    ref_conditions: list[Any] = [
        KbDocReference.dst_doc_uid == doc_uid,
        KbDocReference.src_doc_uid == doc_uid,
    ]
    if doc.std_series_key:
        ref_conditions.append(
            (KbDocReference.dst_doc_uid.is_(None)) & (KbDocReference.dst_std_key == doc.std_series_key),
        )
    doc_refs = list(
        (
            await session.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(*ref_conditions),
                ),
            )
        )
        .scalars()
        .all(),
    )
    for ref in doc_refs:
        peer_uid = ref.src_doc_uid if ref.src_doc_uid != doc_uid else (ref.dst_doc_uid or "")
        if not peer_uid or peer_uid == doc_uid:
            continue
        entry = downstream_meta.setdefault(
            peer_uid,
            {
                "reasons": set(),
                "concepts": set(),
                "entities": set(),
                "refs": set(),
            },
        )
        entry["reasons"].add("explicit_doc_reference")
        entry["refs"].add(ref.rel_type)

    downstream_documents: list[dict[str, Any]] = []
    if downstream_meta:
        peer_docs = list(
            (
                await session.execute(
                    select(KbDocument)
                    .where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.doc_uid.in_(sorted(downstream_meta.keys())),
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    )
                    .order_by(KbDocument.doc_uid.asc()),
                )
            )
            .scalars()
            .all(),
        )
        for peer in peer_docs:
            meta_sets = downstream_meta[peer.doc_uid]
            downstream_documents.append(
                {
                    "doc_uid": peer.doc_uid,
                    "title": peer.title,
                    "lifecycle_status": peer.lifecycle_status,
                    "impact_reasons": sorted(meta_sets["reasons"]),
                    "shared_concept_uids": sorted(meta_sets["concepts"]),
                    "shared_entity_uids": sorted(meta_sets["entities"]),
                    "reference_types": sorted(meta_sets["refs"]),
                },
            )

    return {
        "doc_uid": doc.doc_uid,
        "doc_title": doc.title,
        "lifecycle_status": doc.lifecycle_status,
        "direct_concept_uids": direct_concept_uids,
        "closure_concept_uids": closure_concept_uids,
        "concepts": linked_concepts,
        "entities": linked_entities,
        "assertions": grouped_assertions,
        "downstream_documents": downstream_documents,
        "summary": {
            "direct_concepts": len(direct_concept_uids),
            "closure_concepts": len(closure_concept_uids),
            "entities": len(linked_entities),
            "approved_assertions": len(grouped_assertions["approved"]),
            "candidate_assertions": len(grouped_assertions["candidate"]),
            "superseded_assertions": len(grouped_assertions["superseded"]),
            "rejected_assertions": len(grouped_assertions["rejected"]),
            "downstream_documents": len(downstream_documents),
        },
    }


# ---------------------------------------------------------------------------
# 在线检索与入库算子实时端口回调（供 retrieval_service / document_service 注入）
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _CompiledOntologyLinker:
    """按 (tenant_id, kb_id) 水位校验缓存的概念+实体多模式自动机快照。"""

    watermark: tuple[int, str | None, int, int, str | None, int]
    concept_nodes: tuple[ConceptNode, ...]
    link_automaton: AhoCorasickAutomaton[tuple[bool, int, str, str]]
    seed_automaton: AhoCorasickAutomaton[tuple[int, str]]
    has_patterns: bool


_ONTOLOGY_LINKER_CACHE: OrderedDict[tuple[int, str, str], _CompiledOntologyLinker] = OrderedDict()
_ONTOLOGY_LINKER_CACHE_MAX_SIZE = 256


def _wm_ts_str(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return str(value.isoformat())
    return str(value)


async def _get_compiled_ontology_linker(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> _CompiledOntologyLinker:
    """按概念表与实体表的 (COUNT(*), MAX(update_time), MAX(id)) 水位缓存构建统一 Aho-Corasick 自动机。"""
    c_wm = (
        await session.execute(
            select(
                func.count(KbConcept.id),
                func.max(KbConcept.update_time),
                func.coalesce(func.max(KbConcept.id), 0),
            ).where(
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id == kb_id,
            ),
        )
    ).one()
    e_wm = (
        await session.execute(
            select(
                func.count(KbEntity.id),
                func.max(KbEntity.update_time),
                func.coalesce(func.max(KbEntity.id), 0),
            ).where(
                KbEntity.tenant_id == tenant_id,
                KbEntity.kb_id == kb_id,
            ),
        )
    ).one()
    watermark = (
        int(c_wm[0] or 0),
        _wm_ts_str(c_wm[1]),
        int(c_wm[2] or 0),
        int(e_wm[0] or 0),
        _wm_ts_str(e_wm[1]),
        int(e_wm[2] or 0),
    )

    bind = session.get_bind()
    engine = getattr(bind, "engine", bind)
    cache_key = (id(engine), tenant_id, kb_id)
    cached = _ONTOLOGY_LINKER_CACHE.get(cache_key)
    if cached is not None and cached.watermark == watermark:
        _ONTOLOGY_LINKER_CACHE.move_to_end(cache_key)
        return cached

    concepts = await _load_kb_concepts(session, tenant_id, kb_id)
    entities = list(
        (
            await session.execute(
                select(KbEntity)
                .where(
                    KbEntity.tenant_id == tenant_id,
                    KbEntity.kb_id == kb_id,
                    or_(KbEntity.is_deleted.is_(None), KbEntity.is_deleted == 0),
                )
                .order_by(KbEntity.id.asc()),
            )
        )
        .scalars()
        .all(),
    )

    nodes = tuple(_build_concept_nodes(concepts))
    link_auto: AhoCorasickAutomaton[tuple[bool, int, str, str]] = AhoCorasickAutomaton()
    seed_auto: AhoCorasickAutomaton[tuple[int, str]] = AhoCorasickAutomaton()
    has_patterns = False

    ordinal = 0
    for concept in concepts:
        c_uid = concept.concept_uid
        for token in (concept.canonical_label, concept.concept_code):
            if token:
                seed_auto.add_pattern(token, (ordinal, c_uid))
                if len(token) >= 2:
                    link_auto.add_pattern(token, (False, ordinal, c_uid, ""))
                    has_patterns = True
        ordinal += 1

    for entity in entities:
        e_uid = entity.entity_uid
        e_cuid = entity.concept_uid or ""
        aliases = _extract_entity_aliases(entity.attributes_json)
        for token in (entity.entity_name, entity.external_asset_code, *aliases):
            if token:
                if e_cuid:
                    seed_auto.add_pattern(token, (ordinal, e_cuid))
                if len(token) >= 2:
                    link_auto.add_pattern(token, (True, ordinal, e_uid, e_cuid))
                    has_patterns = True
        ordinal += 1

    link_auto.build()
    seed_auto.build()

    compiled = _CompiledOntologyLinker(
        watermark=watermark,
        concept_nodes=nodes,
        link_automaton=link_auto,
        seed_automaton=seed_auto,
        has_patterns=has_patterns,
    )
    _ONTOLOGY_LINKER_CACHE[cache_key] = compiled
    _ONTOLOGY_LINKER_CACHE.move_to_end(cache_key)
    while len(_ONTOLOGY_LINKER_CACHE) > _ONTOLOGY_LINKER_CACHE_MAX_SIZE:
        _ONTOLOGY_LINKER_CACHE.popitem(last=False)
    return compiled


async def load_concept_nodes_and_seeds(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    query: str,
) -> tuple[list[ConceptNode], list[str]]:
    """加载当前知识库受控概念图并依据问句文本单遍自动机匹配初始种子概念标识。"""
    linker = await _get_compiled_ontology_linker(session, tenant_id=tenant_id, kb_id=kb_id)
    if not linker.concept_nodes:
        return ([], [])

    lowered_query = query.lower()
    if not lowered_query:
        return (list(linker.concept_nodes), [])

    matched_by_uid: dict[str, int] = {}
    for _start, _end, _needle, (ordinal, c_uid) in linker.seed_automaton.iter_matches(lowered_query):
        if c_uid and (c_uid not in matched_by_uid or ordinal < matched_by_uid[c_uid]):
            matched_by_uid[c_uid] = ordinal

    seed_uids = [uid for uid, _ord in sorted(matched_by_uid.items(), key=lambda pair: pair[1])]
    return (list(linker.concept_nodes), seed_uids)


async def recall_chunks_by_concepts(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    query_plan: QueryPlan,
    expanded_concept_uids: Sequence[str],
    storage: RustFSClient,
    vector_store: HybridVectorStore,
    vector_target: VectorCollectionTarget | None = None,
    active_generation: int = 1,
    limit: int = 30,
) -> list[RecallHit]:
    """按扩展概念闭包查询已批准断言与 Qdrant 稀疏向量 + PG kb_chunk_evidences 词面概念召回命中。"""
    concept_uids = [str(uid).strip() for uid in expanded_concept_uids if str(uid).strip()]
    if not concept_uids:
        _, seeds = await load_concept_nodes_and_seeds(session, tenant_id, kb_id, query_plan.raw_query)
        if not seeds:
            return []
        all_concepts = await _load_kb_concepts(session, tenant_id, kb_id)
        concept_uids = resolve_concept_closure(_build_concept_nodes(all_concepts), seeds, direction="both")
        if not concept_uids:
            return []

    now_ts = shanghai_now(naive=True)
    assertion_rows = list(
        (
            await session.execute(
                select(KbOntologyRule)
                .where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    KbOntologyRule.target_concept_uid.in_(concept_uids),
                    KbOntologyRule.review_status.in_(
                        (
                            OntologyReviewStatus.APPROVED.value,
                            OntologyReviewStatus.ENFORCED.value,
                        ),
                    ),
                    KbOntologyRule.system_to.is_(None),
                    KbOntologyRule.doc_uid != "",
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                )
                .order_by(KbOntologyRule.id.asc()),
            )
        )
        .scalars()
        .all(),
    )

    visible_assertions = [
        row
        for row in assertion_rows
        if is_bitemporal_visible(
            valid_from=row.valid_from,
            valid_to=row.valid_to,
            system_from=row.system_from,
            system_to=row.system_to,
            valid_at=now_ts,
            system_at=now_ts,
        )
    ]

    today = now_ts.date()
    candidate_doc_uids = sorted({row.doc_uid for row in visible_assertions if row.doc_uid})
    eligible_docs_by_uid: dict[str, KbDocument] = {}
    effective_build_by_doc: dict[str, str] = {}
    docs_ordered: list[KbDocument] = []

    if candidate_doc_uids:
        doc_stmt = select(KbDocument).where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid.in_(candidate_doc_uids),
            KbDocument.active_version > 0,
            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
            or_(KbDocument.effective_date.is_(None), KbDocument.effective_date <= today),
        )
        docs = list((await session.execute(doc_stmt.order_by(KbDocument.doc_uid.asc()))).scalars().all())
        ptr_rows = (
            await session.execute(
                select(KbActivePointer.doc_uid, KbActivePointer.active_build_uid)
                .where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid.in_(candidate_doc_uids),
                )
                .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc()),
            )
        ).all()
        pointer_map: dict[str, str] = {}
        for p_uid, p_bld in ptr_rows:
            if p_uid not in pointer_map and p_bld:
                pointer_map[str(p_uid)] = str(p_bld)

        for doc in docs:
            resolved_build = pointer_map.get(doc.doc_uid) or doc.active_build_uid
            if not resolved_build:
                continue
            if not _is_doc_currently_visible(doc, today=today):
                continue
            eligible_docs_by_uid[doc.doc_uid] = doc
            effective_build_by_doc[doc.doc_uid] = resolved_build
            docs_ordered.append(doc)

    preferred_nodes_by_doc: dict[str, set[str]] = {}
    doc_priority: dict[str, float] = {}
    for row in visible_assertions:
        host_doc = eligible_docs_by_uid.get(row.doc_uid)
        if host_doc is None:
            continue
        if int(row.doc_version or 0) > 0 and int(row.doc_version) != int(host_doc.active_version or 0):
            continue
        doc_priority[row.doc_uid] = max(doc_priority.get(row.doc_uid, 0.0), 1.0)
        if row.node_id:
            preferred_nodes_by_doc.setdefault(row.doc_uid, set()).add(row.node_id)

    hits: list[RecallHit] = []
    seen_chunk_uids: set[str] = set()

    def _ev_row_to_chunk(ev_row: KbChunkEvidence) -> ChunkRecord | None:
        return hydrate_chunk_from_mapping(
            {
                "tenant_id": ev_row.tenant_id,
                "kb_id": ev_row.kb_id,
                "doc_uid": ev_row.doc_uid,
                "doc_version": ev_row.doc_version,
                "build_uid": ev_row.build_uid,
                "chunk_uid": ev_row.chunk_uid,
                "chunk_index": ev_row.chunk_index,
                "node_id": ev_row.node_id,
                "parent_node_id": ev_row.parent_node_id,
                "doc_title": ev_row.doc_title,
                "heading_path": ev_row.heading_path,
                "chunk_text": ev_row.chunk_text,
                "raw_text": ev_row.raw_text,
                "raw_text_offset": ev_row.raw_text_offset,
                "page_start": ev_row.page_start,
                "std_code": ev_row.std_code,
                "doc_year": ev_row.doc_year,
                "tag_facets_json": list(ev_row.tag_facets_json or []),
                "prov_boxes_json": list(ev_row.prov_boxes_json or []),
                "token_count": ev_row.token_count,
            },
            fallback_tenant_id=ev_row.tenant_id,
            fallback_kb_id=ev_row.kb_id,
            fallback_chunk_uid=ev_row.chunk_uid,
        )

    if doc_priority:
        ordered_target_docs = [doc for doc in docs_ordered if doc.doc_uid in doc_priority and doc.doc_uid in effective_build_by_doc]
        target_build_uids = list(dict.fromkeys(effective_build_by_doc[doc.doc_uid] for doc in ordered_target_docs))
        chunks_by_build: dict[str, list[ChunkRecord]] = {}
        if target_build_uids:
            batch_ev_rows = list(
                (
                    await session.execute(
                        select(KbChunkEvidence)
                        .where(
                            KbChunkEvidence.tenant_id == tenant_id,
                            KbChunkEvidence.kb_id == kb_id,
                            KbChunkEvidence.build_uid.in_(target_build_uids),
                        )
                        .order_by(KbChunkEvidence.build_uid.asc(), KbChunkEvidence.chunk_index.asc()),
                    )
                )
                .scalars()
                .all(),
            )
            for ev_row in batch_ev_rows:
                chunk_obj = _ev_row_to_chunk(ev_row)
                if chunk_obj is not None:
                    chunks_by_build.setdefault(str(ev_row.build_uid), []).append(chunk_obj)

            missing_builds = [b_uid for b_uid in target_build_uids if b_uid not in chunks_by_build]
            if missing_builds:
                fallback_map = await load_builds_chunks_map(
                    session,
                    storage=storage,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    build_uids=missing_builds,
                )
                chunks_by_build.update(fallback_map)

        for doc in ordered_target_docs:
            build_uid = effective_build_by_doc[doc.doc_uid]
            doc_chunks = chunks_by_build.get(build_uid, [])

            preferred_nodes = preferred_nodes_by_doc.get(doc.doc_uid, set())
            matched_chunks = [c for c in doc_chunks if c.node_id in preferred_nodes] if preferred_nodes else doc_chunks
            if not matched_chunks:
                matched_chunks = doc_chunks[:2]

            for idx, chunk in enumerate(matched_chunks):
                if chunk.chunk_uid in seen_chunk_uids:
                    continue
                seen_chunk_uids.add(chunk.chunk_uid)
                score = round(max(0.15, 0.95 - idx * 0.05), 6)
                hits.append(
                    RecallHit(
                        chunk=chunk,
                        score=score,
                        channel="concept_recall",
                        rank=len(hits) + 1,
                        channel_scores={"concept_recall": score},
                    ),
                )
                if len(hits) >= max(1, limit):
                    return hits

    # 若未通过显式断言命中足够切块，则按概念名称/实体别称经 Qdrant 稀疏向量与 PG 证据表补充词面概念召回。
    if len(hits) < max(1, limit):
        concepts = list(
            (
                await session.execute(
                    select(KbConcept).where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == kb_id,
                        KbConcept.concept_uid.in_(concept_uids),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        entities = list(
            (
                await session.execute(
                    select(KbEntity).where(
                        KbEntity.tenant_id == tenant_id,
                        KbEntity.kb_id == kb_id,
                        KbEntity.concept_uid.in_(concept_uids),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        terms: set[str] = set()
        for c in concepts:
            terms.add(c.canonical_label.lower())
            terms.add(c.concept_code.lower())
        for e in entities:
            terms.add(e.entity_name.lower())
            terms.add(e.external_asset_code.lower())
            for alias in _extract_entity_aliases(e.attributes_json):
                terms.add(alias.lower())
        terms = {t for t in terms if len(t) >= 2}

        if terms:
            sorted_terms = sorted(terms)[:32]
            concept_plan = QueryPlan(
                raw_query=" ".join(sorted_terms),
                expanded_terms=sorted_terms,
            )
            resolved_target = vector_target or VectorCollectionTarget(
                tenant_id=tenant_id,
                kb_id=kb_id,
                generation=int(active_generation),
                dimensions=DEFAULT_DENSE_VECTOR_DIM,
                model="embedding-default",
                allow_lexical_fallback=True,
            )
            sparse_batch = await run_hybrid_vector_batch_search(
                vector_store,
                target=resolved_target,
                query_plan=concept_plan,
                dense_vector=None,
                include_sparse=True,
                limit=max(1, limit),
            )
            point_ids = [pid for pid, _ in sparse_batch.sparse_hits]
            hydrated: dict[str, ChunkRecord] = {}
            if point_ids:
                ev_rows = list(
                    (
                        await session.execute(
                            select(KbChunkEvidence).where(
                                KbChunkEvidence.tenant_id == tenant_id,
                                KbChunkEvidence.kb_id == kb_id,
                                KbChunkEvidence.point_id.in_(point_ids),
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                for ev_row in ev_rows:
                    chunk_obj = _ev_row_to_chunk(ev_row)
                    if chunk_obj is not None:
                        hydrated[str(ev_row.point_id)] = chunk_obj
                        hydrated[str(ev_row.chunk_uid)] = chunk_obj
                unresolved_ids = [pid for pid in point_ids if pid not in hydrated]
                if unresolved_ids:
                    fallback_ev_rows = list(
                        (
                            await session.execute(
                                select(KbChunkEvidence).where(
                                    KbChunkEvidence.tenant_id == tenant_id,
                                    KbChunkEvidence.kb_id == kb_id,
                                    KbChunkEvidence.chunk_uid.in_(unresolved_ids),
                                ),
                            )
                        )
                        .scalars()
                        .all(),
                    )
                    for ev_row in fallback_ev_rows:
                        chunk_obj = _ev_row_to_chunk(ev_row)
                        if chunk_obj is not None:
                            hydrated[str(ev_row.point_id)] = chunk_obj
                            hydrated[str(ev_row.chunk_uid)] = chunk_obj
            sparse_hits = materialize_channel_hits(sparse_batch.sparse_hits, hydrated, channel="bm25", limit=max(1, limit))
            for sparse_hit in sparse_hits:
                if sparse_hit.chunk.chunk_uid in seen_chunk_uids:
                    continue
                lowered_text = sparse_hit.chunk.chunk_text.lower()
                matched_count = sum(1 for term in terms if term in lowered_text)
                if matched_count <= 0:
                    continue
                seen_chunk_uids.add(sparse_hit.chunk.chunk_uid)
                score = round(min(0.85, 0.45 + matched_count * 0.12), 6)
                hits.append(
                    RecallHit(
                        chunk=sparse_hit.chunk,
                        score=score,
                        channel="concept_recall",
                        rank=len(hits) + 1,
                        channel_scores={"concept_recall": score},
                    ),
                )
                if len(hits) >= max(1, limit):
                    break

    return hits


async def load_applicability_rules_for_hits(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    hits: Sequence[RecallHit],
    include_abolished: bool = False,
) -> dict[str, list[ClauseApplicabilityRule]]:
    """为已通过可见性门控的检索命中加载当前生效 APPROVED 适用性规则映射。"""
    if not hits:
        return {}

    doc_uids = sorted({hit.chunk.doc_uid for hit in hits if hit.chunk.doc_uid})
    if not doc_uids:
        return {}

    now_ts = shanghai_now(naive=True)
    today = now_ts.date()
    doc_rows = list(
        (
            await session.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid.in_(doc_uids),
                    KbDocument.active_version > 0,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    visible_docs: dict[str, KbDocument] = {}
    allowed_statuses = {DocumentLifecycleStatus.ACTIVE.value}
    if include_abolished:
        allowed_statuses.add(DocumentLifecycleStatus.ABOLISHED.value)
    for doc_row in doc_rows:
        if doc_row.lifecycle_status not in allowed_statuses:
            continue
        if not include_abolished and not _is_doc_currently_visible(doc_row, today=today):
            continue
        visible_docs[doc_row.doc_uid] = doc_row

    if not visible_docs:
        return {}

    assertion_rows = list(
        (
            await session.execute(
                select(KbOntologyRule)
                .where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    KbOntologyRule.doc_uid.in_(sorted(visible_docs.keys())),
                    KbOntologyRule.review_status.in_(
                        (
                            OntologyReviewStatus.APPROVED.value,
                            OntologyReviewStatus.ENFORCED.value,
                        ),
                    ),
                    KbOntologyRule.system_to.is_(None),
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                )
                .order_by(KbOntologyRule.id.asc()),
            )
        )
        .scalars()
        .all(),
    )

    rules_by_doc: dict[str, list[tuple[int, str | None, ClauseApplicabilityRule]]] = {}
    for row in assertion_rows:
        if not is_bitemporal_visible(
            valid_from=row.valid_from,
            valid_to=row.valid_to,
            system_from=row.system_from,
            system_to=row.system_to,
            valid_at=now_ts,
            system_at=now_ts,
        ):
            continue
        rules_by_doc.setdefault(row.doc_uid, []).append(
            (int(row.doc_version or 0), row.node_id, _assertion_to_rule(row)),
        )

    if not rules_by_doc:
        return {}

    mapped: dict[str, list[ClauseApplicabilityRule]] = {}
    for hit in hits:
        host_doc = visible_docs.get(hit.chunk.doc_uid)
        if host_doc is None or int(host_doc.active_version or 0) != int(hit.chunk.doc_version):
            continue
        doc_entries = [
            (node_id, rule) for doc_ver, node_id, rule in rules_by_doc.get(hit.chunk.doc_uid, []) if doc_ver <= 0 or doc_ver == hit.chunk.doc_version
        ]
        if not doc_entries:
            continue
        chunk_rules = [rule for node_id, rule in doc_entries if node_id is None or node_id == hit.chunk.node_id]
        if not chunk_rules:
            chunk_rules = [rule for _, rule in doc_entries]
        mapped[hit.chunk.chunk_uid] = chunk_rules

    return mapped


def _scan_chunks_with_automaton(
    automaton: AhoCorasickAutomaton[tuple[bool, int, str, str]],
    chunk_pairs: list[tuple[str, str]],
) -> dict[str, dict[str, list[str]]]:
    """使用单遍 Aho-Corasick 自动机批量扫描切块文本并按原始注册序产出概念/实体链接。"""
    links: dict[str, dict[str, list[str]]] = {}
    for chunk_uid, text_val in chunk_pairs:
        if not text_val:
            continue
        lowered = text_val.lower()
        concept_ord: dict[str, int] = {}
        entity_ord: dict[str, int] = {}
        for _start, _end, _needle, (is_entity, ordinal, uid, entity_concept_uid) in automaton.iter_matches(lowered):
            if is_entity:
                if uid not in entity_ord or ordinal < entity_ord[uid]:
                    entity_ord[uid] = ordinal
                if entity_concept_uid and (entity_concept_uid not in concept_ord or ordinal < concept_ord[entity_concept_uid]):
                    concept_ord[entity_concept_uid] = ordinal
            elif uid not in concept_ord or ordinal < concept_ord[uid]:
                concept_ord[uid] = ordinal
        if concept_ord or entity_ord:
            links[chunk_uid] = {
                "concept_uids": [uid for uid, _ord in sorted(concept_ord.items(), key=lambda pair: pair[1])],
                "entity_uids": [uid for uid, _ord in sorted(entity_ord.items(), key=lambda pair: pair[1])],
            }
    return links


async def link_chunks_to_ontology(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    chunks: Sequence[ChunkRecord],
) -> dict[str, dict[str, list[str]]]:
    """入库阶段基于水位缓存 Aho-Corasick 自动机单遍将切块链接到已注册受控概念与资产实体。"""
    if not chunks:
        return {}

    linker = await _get_compiled_ontology_linker(session, tenant_id=tenant_id, kb_id=kb_id)
    if not linker.has_patterns:
        return {}

    chunk_pairs = [(chunk.chunk_uid, chunk.chunk_text) for chunk in chunks]
    total_chars = sum(len(text_val) for _, text_val in chunk_pairs)
    if len(chunk_pairs) >= 32 or total_chars >= 16_384:
        return await asyncio.to_thread(_scan_chunks_with_automaton, linker.link_automaton, chunk_pairs)
    return _scan_chunks_with_automaton(linker.link_automaton, chunk_pairs)


_RULE_TRIGGER_KEYWORDS: tuple[str, ...] = (
    "须",
    "应当",
    "必须",
    "禁止",
    "不得",
    "复核",
    "审批",
    "周期",
    "时限",
    "shall",
    "must",
    "required",
)


async def extract_candidate_assertions_from_kb(
    session: AsyncSession,
    tenant_id: str,
    kb_id: str,
    *,
    max_rules: int = 20,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """扫描当前知识库生效文档切块中的规范性条款（优先 PG KbChunkEvidence JOIN KbActivePointer LIMIT 300），自动抽取候选规则断言。"""
    active_gen = (
        await session.execute(
            select(KbBinding.active_generation).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()

    ev_stmt = (
        select(
            KbChunkEvidence.doc_uid,
            KbChunkEvidence.doc_version,
            KbChunkEvidence.build_uid,
            KbChunkEvidence.node_id,
            KbChunkEvidence.doc_title,
            KbChunkEvidence.heading_path,
            KbChunkEvidence.chunk_text,
            KbChunkEvidence.raw_text,
            KbChunkEvidence.raw_text_offset,
            KbChunkEvidence.page_start,
        )
        .select_from(KbChunkEvidence)
        .join(
            KbActivePointer,
            and_(
                KbActivePointer.tenant_id == KbChunkEvidence.tenant_id,
                KbActivePointer.kb_id == KbChunkEvidence.kb_id,
                KbActivePointer.doc_uid == KbChunkEvidence.doc_uid,
                KbActivePointer.active_build_uid == KbChunkEvidence.build_uid,
            ),
        )
        .join(
            KbDocument,
            and_(
                KbDocument.tenant_id == KbActivePointer.tenant_id,
                KbDocument.kb_id == KbActivePointer.kb_id,
                KbDocument.doc_uid == KbActivePointer.doc_uid,
            ),
        )
        .where(
            KbChunkEvidence.tenant_id == tenant_id,
            KbChunkEvidence.kb_id == kb_id,
            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
        )
    )
    if active_gen is not None:
        ev_stmt = ev_stmt.where(KbActivePointer.generation == int(active_gen))

    pg_rows = (
        await session.execute(
            ev_stmt.order_by(KbChunkEvidence.id.asc()).limit(300),
        )
    ).all()

    candidate_chunks: list[tuple[str, int, str, str, str, str, str, int]] = []
    if pg_rows:
        for row in pg_rows:
            resolved_raw = resolve_evidence_raw_text(row.chunk_text, row.raw_text, row.raw_text_offset)
            candidate_chunks.append(
                (
                    str(row.doc_uid),
                    int(row.doc_version),
                    str(row.build_uid),
                    str(row.node_id or ""),
                    str(row.doc_title or ""),
                    str(row.heading_path or ""),
                    (resolved_raw or row.chunk_text or "").strip(),
                    int(row.page_start or 1),
                ),
            )
    else:
        docs = list(
            (
                await session.execute(
                    select(KbDocument.doc_uid, KbDocument.active_build_uid).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                    ),
                )
            ).all(),
        )
        doc_uids = [str(doc_uid) for doc_uid, _ in docs]
        pointer_map: dict[str, str] = {}
        if doc_uids:
            for p_uid, p_bld in (
                await session.execute(
                    select(KbActivePointer.doc_uid, KbActivePointer.active_build_uid)
                    .where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.doc_uid.in_(doc_uids),
                    )
                    .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc()),
                )
            ).all():
                if p_uid not in pointer_map and p_bld:
                    pointer_map[str(p_uid)] = str(p_bld)

        active_build_uids = [str(eff) for doc_uid, legacy_bld in docs if (eff := (pointer_map.get(str(doc_uid)) or legacy_bld))]
        if not active_build_uids:
            return {"scanned_chunks": 0, "created_concepts": 0, "created_assertions": 0, "items": []}

        owns_storage = storage_client is None
        storage = storage_client or RustFSClient.from_settings(settings or get_config())
        try:
            chunks_by_build = await load_builds_chunks_map(
                session,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                build_uids=active_build_uids,
            )
            for b_uid in active_build_uids:
                for item in chunks_by_build.get(b_uid, []):
                    candidate_chunks.append(
                        (
                            item.doc_uid,
                            int(item.doc_version),
                            item.build_uid,
                            item.node_id,
                            item.doc_title,
                            item.heading_path,
                            (item.raw_text or item.chunk_text or "").strip(),
                            int(item.page_start),
                        ),
                    )
                    if len(candidate_chunks) >= 300:
                        break
                if len(candidate_chunks) >= 300:
                    break
        finally:
            if owns_storage:
                await storage.close()

    if not candidate_chunks:
        return {"scanned_chunks": 0, "created_concepts": 0, "created_assertions": 0, "items": []}

    existing_concepts = list(
        (
            await session.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    created_concepts = 0
    if not existing_concepts:
        default_concept = KbConcept(
            concept_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            concept_code="kb_governed_clause",
            canonical_label="通用受控条款对象",
            parent_concept_uid=None,
            relation_kind=ConceptRelationType.IS_A.value,
            attributes_schema_json={},
            review_status=OntologyReviewStatus.APPROVED.value,
        )
        session.add(default_concept)
        existing_concepts.append(default_concept)
        created_concepts += 1

    existing_refs = set(
        (
            await session.execute(
                select(KbOntologyRule.subject_ref).where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )

    created_rules: list[KbOntologyRule] = []
    target_concept = existing_concepts[0]
    concept_match_pairs = [(c, c.canonical_label.lower(), c.concept_code.lower()) for c in existing_concepts]
    now_naive = shanghai_now(naive=True)

    for c_doc_uid, c_doc_ver, c_build_uid, c_node_id, c_doc_title, c_heading_path, raw_text, c_page_start in candidate_chunks:
        if len(created_rules) >= max_rules:
            break
        if len(raw_text) < 12:
            continue
        lowered = raw_text.lower()
        if not any(kw in lowered for kw in _RULE_TRIGGER_KEYWORDS):
            continue

        heading = c_heading_path.strip() or c_doc_title
        subject_ref = f"{c_doc_title}#{c_node_id}"[:180]
        if subject_ref in existing_refs:
            continue

        matched_concept = target_concept
        for concept, c_label_low, c_code_low in concept_match_pairs:
            if c_label_low in lowered or c_code_low in lowered:
                matched_concept = concept
                break

        predicate = "EXCLUDES" if ("禁止" in raw_text or "不得" in raw_text) else "APPLIES_TO"
        summary_text = raw_text.replace("\n", " ").strip()[:180]
        rule = KbOntologyRule(
            rule_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            module_code="default",
            doc_uid=c_doc_uid,
            doc_version=c_doc_ver,
            build_uid=c_build_uid,
            node_id=c_node_id,
            subject_ref=subject_ref,
            predicate=predicate,
            target_concept_uid=matched_concept.concept_uid,
            all_of_json=[
                {"field": "source_section", "op": "eq", "value": heading[:64]},
                {"__meta__": True, "conclusion": summary_text},
            ],
            except_if_json=[],
            evidence_refs_json=[f"{c_doc_title} 第 {c_page_start} 页"],
            review_status=OntologyReviewStatus.CANDIDATE.value,
            valid_from=now_naive,
            valid_to=None,
            system_from=now_naive,
            system_to=None,
        )
        session.add(rule)
        existing_refs.add(subject_ref)
        created_rules.append(rule)

    await session.flush()
    created_items = [_serialize_assertion(rule) for rule in created_rules]
    await session.commit()
    return {
        "scanned_chunks": len(candidate_chunks),
        "created_concepts": created_concepts,
        "created_assertions": len(created_items),
        "items": created_items,
    }


__all__ = [
    "analyze_document_ontology_impact",
    "create_assertion",
    "create_concept",
    "create_entity",
    "evaluate_applicability",
    "extract_candidate_assertions_from_kb",
    "link_chunks_to_ontology",
    "list_assertions",
    "list_concepts",
    "list_entities",
    "load_applicability_rules_for_hits",
    "load_concept_nodes_and_seeds",
    "recall_chunks_by_concepts",
    "review_assertion",
    "update_concept",
]
