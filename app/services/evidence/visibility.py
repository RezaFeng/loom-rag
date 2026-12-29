# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:45:00
# @Author  : yangyuexiong
# @File    : visibility.py
"""证据域统一只读三重门控与 Fail-Closed 依赖校验（严禁任何数据库写操作或 ORM 属性修改）。"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from typing import NoReturn

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus
from app.core.telemetry import get_bound_trace_id
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbDocBuild, KbDocument
from app.models.release import KbBinding


@dataclass(frozen=True, slots=True)
class VisibleDocumentRef:
    """通过三重门控核验的文档生效构建权威只读快照。"""

    doc: KbDocument
    tenant_id: str
    kb_id: str
    doc_uid: str
    active_generation: int
    active_version: int
    active_build_uid: str
    lifecycle_status: str
    docpack_object_key: str | None
    raw_object_key: str | None


def raise_pg_unavailable(
    exc: Exception,
    *,
    stage: str = "evidence_visibility",
    trace_id: str | None = None,
) -> NoReturn:
    """核心元数据库不可用时严格 fail-closed，返回 503/50310 与 trace_id。"""
    resolved_trace = trace_id or get_bound_trace_id()
    raise CustomException(
        status_code=503,
        detail="核心元数据库不可用，无法核验权限与生效版本（已按 fail-closed 策略拒绝读取）",
        custom_code=50310,
        data={
            "error_code": "PG_UNAVAILABLE",
            "stage": stage,
            "retryable": True,
            "trace_id": resolved_trace,
        },
    ) from exc


def raise_index_unavailable(
    exc: Exception,
    *,
    stage: str = "evidence_search",
    trace_id: str | None = None,
) -> NoReturn:
    """检索引擎不可用时严格 fail-closed，返回 503/50310 与 trace_id。"""
    resolved_trace = trace_id or get_bound_trace_id()
    raise CustomException(
        status_code=503,
        detail="检索引擎不可用，已按 fail-closed 策略拒绝检索请求",
        custom_code=50310,
        data={
            "error_code": "VECTOR_STORE_UNAVAILABLE",
            "stage": stage,
            "retryable": True,
            "trace_id": resolved_trace,
        },
    ) from exc


def intersect_authorized_kbs(
    *,
    authorized_kb_ids: frozenset[str],
    requested_kb_ids: Sequence[str] | None = None,
    default_kb_id: str | None = None,
) -> list[str]:
    """第一重门控：校验主体授权知识库集合与请求目标知识库的交集，空集或越权立即 403/40301 拒绝。"""
    has_wildcard = "*" in authorized_kb_ids
    if not authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获任何知识库访问授权",
            custom_code=40301,
        )

    candidates: list[str] = []
    if requested_kb_ids:
        seen: set[str] = set()
        for raw in requested_kb_ids:
            cleaned = str(raw).strip()
            if not cleaned:
                continue
            if not has_wildcard and cleaned not in authorized_kb_ids:
                raise CustomException(
                    status_code=403,
                    detail=f"当前请求未获目标知识库访问授权: kb_id={cleaned}",
                    custom_code=40301,
                )
            if cleaned not in seen:
                seen.add(cleaned)
                candidates.append(cleaned)
    elif default_kb_id is not None and default_kb_id.strip():
        cleaned_default = default_kb_id.strip()
        if not has_wildcard and cleaned_default not in authorized_kb_ids:
            raise CustomException(
                status_code=403,
                detail="当前请求未获目标知识库访问授权",
                custom_code=40301,
            )
        candidates.append(cleaned_default)
    elif not has_wildcard:
        candidates.extend(sorted(authorized_kb_ids))

    if not candidates:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )
    return candidates


def is_lifecycle_visible(
    doc: KbDocument,
    *,
    include_abolished: bool = False,
    today: date | None = None,
) -> bool:
    """第三重门控纯函数：判定文档生命周期、替代状态与生效日期是否允许读取。"""
    lifecycle = str(doc.lifecycle_status or "")
    if lifecycle == DocumentLifecycleStatus.DELETED.value:
        return False

    allowed_statuses = {DocumentLifecycleStatus.ACTIVE.value}
    if include_abolished:
        allowed_statuses.add(DocumentLifecycleStatus.ABOLISHED.value)
        allowed_statuses.add(DocumentLifecycleStatus.SUPERSEDED_CASCADE.value)

    if lifecycle not in allowed_statuses:
        return False

    resolved_today = today or shanghai_now().date()
    return not (not include_abolished and doc.effective_date is not None and doc.effective_date > resolved_today)


def is_document_currently_visible(
    doc: KbDocument,
    *,
    pointer: KbActivePointer | None,
    has_any_pointer: bool = False,
    active_generation: int = 1,
    include_abolished: bool = False,
    today: date | None = None,
) -> bool:
    """判定文档在当前绑定代际下是否具备生效构建且对读侧可见。"""
    if not is_lifecycle_visible(doc, include_abolished=include_abolished, today=today):
        return False
    if pointer is not None and pointer.active_build_uid and int(pointer.active_doc_version or 0) > 0:
        return True
    if has_any_pointer:
        return False
    return bool(active_generation == 1 and doc.active_build_uid and int(doc.active_version or 0) > 0)


async def resolve_active_generation(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    trace_id: str | None = None,
) -> int:
    """读取知识库当前绑定代际（缺失绑定行时默认代际 1）；数据库异常时严格 fail-closed。"""
    try:
        gen = (
            await db.execute(
                select(KbBinding.active_generation).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="resolve_active_generation", trace_id=trace_id)
    return int(gen) if gen is not None and int(gen) >= 1 else 1


_IN_CLAUSE_BATCH_SIZE = 5000


def _iter_id_batches(values: Sequence[str], batch_size: int = _IN_CLAUSE_BATCH_SIZE) -> Iterable[Sequence[str]]:
    """将标识符序列按有界窗口切分，规避 asyncpg 单条 SQL 超过 32767 参数崩溃。"""
    for start in range(0, len(values), batch_size):
        yield values[start : start + batch_size]


async def query_visible_documents_batch(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
    doc_uids: Iterable[str] | None = None,
    today: date | None = None,
    trace_id: str | None = None,
) -> dict[str, VisibleDocumentRef]:
    """批量执行三重门控，返回当前授权知识库与生效代际下所有可见文档的权威快照映射。"""
    if authorized_kb_ids is not None:
        intersect_authorized_kbs(authorized_kb_ids=authorized_kb_ids, default_kb_id=kb_id)

    if include_abolished and not allow_historical:
        raise CustomException(
            status_code=403,
            detail="查询历史废止文档需要历史模式授权",
            custom_code=40302,
        )

    active_generation = await resolve_active_generation(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        trace_id=trace_id,
    )
    resolved_today = today or shanghai_now().date()

    doc_uid_list: list[str] | None = None
    if doc_uids is not None:
        doc_uid_list = sorted({str(uid).strip() for uid in doc_uids if str(uid).strip()})
        if not doc_uid_list:
            return {}

    try:
        docs: list[KbDocument] = []
        if doc_uid_list is not None:
            for uid_batch in _iter_id_batches(doc_uid_list):
                batch_rows = (
                    (
                        await db.execute(
                            select(KbDocument).where(
                                KbDocument.tenant_id == tenant_id,
                                KbDocument.kb_id == kb_id,
                                KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                                KbDocument.doc_uid.in_(uid_batch),
                            ),
                        )
                    )
                    .scalars()
                    .all()
                )
                docs.extend(batch_rows)
        else:
            docs = list(
                (
                    await db.execute(
                        select(KbDocument).where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                        ),
                    )
                )
                .scalars()
                .all(),
            )
        if not docs:
            return {}

        candidate_uids = [doc.doc_uid for doc in docs]
        ptr_rows: list[KbActivePointer] = []
        for uid_batch in _iter_id_batches(candidate_uids):
            batch_ptrs = (
                (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.doc_uid.in_(uid_batch),
                        ),
                    )
                )
                .scalars()
                .all()
            )
            ptr_rows.extend(batch_ptrs)
        pointers_for_gen: dict[str, KbActivePointer] = {}
        docs_with_any_pointer: set[str] = set()
        for ptr_row in ptr_rows:
            docs_with_any_pointer.add(ptr_row.doc_uid)
            if int(ptr_row.generation) == active_generation:
                pointers_for_gen[ptr_row.doc_uid] = ptr_row

        resolved_builds: dict[str, tuple[KbDocument, int, str]] = {}
        for doc in docs:
            if not is_lifecycle_visible(doc, include_abolished=include_abolished, today=resolved_today):
                continue
            ptr_match = pointers_for_gen.get(doc.doc_uid)
            if ptr_match is not None and ptr_match.active_build_uid and int(ptr_match.active_doc_version or 0) > 0:
                resolved_builds[doc.doc_uid] = (doc, int(ptr_match.active_doc_version), str(ptr_match.active_build_uid))
            elif doc.doc_uid not in docs_with_any_pointer and active_generation == 1 and doc.active_build_uid and int(doc.active_version or 0) > 0:
                resolved_builds[doc.doc_uid] = (doc, int(doc.active_version), str(doc.active_build_uid))

        if not resolved_builds:
            return {}

        build_uids = sorted({build_uid for _, _, build_uid in resolved_builds.values()})
        build_rows: list[KbDocBuild] = []
        for build_batch in _iter_id_batches(build_uids):
            batch_builds = (
                (
                    await db.execute(
                        select(KbDocBuild).where(
                            KbDocBuild.tenant_id == tenant_id,
                            KbDocBuild.kb_id == kb_id,
                            KbDocBuild.build_uid.in_(build_batch),
                        ),
                    )
                )
                .scalars()
                .all()
            )
            build_rows.extend(batch_builds)
        build_by_uid = {row.build_uid: row for row in build_rows}
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="query_visible_documents_batch", trace_id=trace_id)

    visible: dict[str, VisibleDocumentRef] = {}
    for doc_uid, (doc, active_version, active_build_uid) in resolved_builds.items():
        build = build_by_uid.get(active_build_uid)
        docpack_key = (build.docpack_object_key if build is not None and build.docpack_object_key else None) or doc.docpack_object_key
        raw_key = (build.raw_object_key if build is not None and build.raw_object_key else None) or doc.raw_object_key
        visible[doc_uid] = VisibleDocumentRef(
            doc=doc,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            active_generation=active_generation,
            active_version=active_version,
            active_build_uid=active_build_uid,
            lifecycle_status=str(doc.lifecycle_status),
            docpack_object_key=docpack_key,
            raw_object_key=raw_key,
        )
    return visible


async def resolve_visible_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
    today: date | None = None,
    trace_id: str | None = None,
) -> VisibleDocumentRef:
    """单篇文档三重门控解析：未授权 403/40301，已删除/已废止/未生效 404/40401，依赖故障 503/50310。"""
    visible_map = await query_visible_documents_batch(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
        doc_uids=[doc_uid],
        today=today,
        trace_id=trace_id,
    )
    resolved = visible_map.get(doc_uid)
    if resolved is None:
        raise CustomException(
            status_code=404,
            detail=f"文档不存在或当前不可见: doc_uid={doc_uid}",
            custom_code=40401,
        )
    return resolved


__all__ = [
    "VisibleDocumentRef",
    "intersect_authorized_kbs",
    "is_document_currently_visible",
    "is_lifecycle_visible",
    "query_visible_documents_batch",
    "raise_index_unavailable",
    "raise_pg_unavailable",
    "resolve_active_generation",
    "resolve_visible_document",
]
