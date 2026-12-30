# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:48:00
# @Author  : yangyuexiong
# @File    : tables.py
"""证据域纯只读结构化表格目录与列存查询服务（共享 evidence.visibility 三重门控，零数据库写操作）。"""

from __future__ import annotations

import asyncio
import threading
from collections import OrderedDict
from typing import Any

import pyarrow as pa
from sqlalchemy import and_, case, exists, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus
from app.documents.table_store import (
    PARQUET_MAGIC,
    deserialize_columnar_table,
    deserialize_parquet_arrow_table,
    execute_arrow_table_query,
    execute_table_query,
)
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbDocument
from app.models.taxonomy import KbTableMeta
from app.services.evidence.visibility import (
    intersect_authorized_kbs,
    raise_pg_unavailable,
    resolve_active_generation,
    resolve_visible_document,
)
from app.services.vocabulary.governance import validate_table_query_against_ontology

_ARROW_TABLE_CACHE_MAX_BYTES = 128 * 1024 * 1024
_ARROW_TABLE_CACHE: OrderedDict[tuple[str, str, str, str, str, str], tuple[pa.Table, dict[str, Any], int]] = OrderedDict()
_ARROW_TABLE_CACHE_BYTES = 0
_ARROW_TABLE_CACHE_LOCK = threading.Lock()


def _storage_cache_scope(storage: RustFSClient) -> str:
    """为对象存储实例构造稳定的缓存作用域键，避免不同测试存储实例间串读。"""
    local_root = getattr(storage, "_local_root", None)
    endpoint = getattr(storage, "_endpoint", None) or getattr(storage, "endpoint_url", None)
    bucket = str(getattr(storage, "bucket_parquet", "parquet"))
    if local_root:
        return f"local:{local_root}:{bucket}"
    if endpoint:
        return f"s3:{endpoint}:{bucket}"
    return f"obj:{id(storage)}:{bucket}"


def _arrow_cache_get(
    key: tuple[str, str, str, str, str, str],
) -> tuple[pa.Table, dict[str, Any]] | None:
    """从 128 MB 字节上限 LRU 缓存读取已反序列化的 PyArrow 表（仅允许在可见性校验通过后调用）。"""
    with _ARROW_TABLE_CACHE_LOCK:
        entry = _ARROW_TABLE_CACHE.get(key)
        if entry is None:
            return None
        _ARROW_TABLE_CACHE.move_to_end(key)
        arrow_table, table_meta, _size = entry
        return (arrow_table, table_meta)


def _arrow_cache_put(
    key: tuple[str, str, str, str, str, str],
    arrow_table: pa.Table,
    table_meta: dict[str, Any],
) -> None:
    """将反序列化后的 PyArrow 表写入 128 MB 字节上限 LRU 缓存，超限时按 LRU 驱逐。"""
    global _ARROW_TABLE_CACHE_BYTES
    entry_bytes = max(1, int(getattr(arrow_table, "nbytes", 0) or 0))
    if entry_bytes > _ARROW_TABLE_CACHE_MAX_BYTES:
        return
    with _ARROW_TABLE_CACHE_LOCK:
        existing = _ARROW_TABLE_CACHE.pop(key, None)
        if existing is not None:
            _ARROW_TABLE_CACHE_BYTES = max(0, _ARROW_TABLE_CACHE_BYTES - existing[2])
        while _ARROW_TABLE_CACHE and _ARROW_TABLE_CACHE_BYTES + entry_bytes > _ARROW_TABLE_CACHE_MAX_BYTES:
            _evicted_key, evicted_val = _ARROW_TABLE_CACHE.popitem(last=False)
            _ARROW_TABLE_CACHE_BYTES = max(0, _ARROW_TABLE_CACHE_BYTES - evicted_val[2])
        _ARROW_TABLE_CACHE[key] = (arrow_table, table_meta, entry_bytes)
        _ARROW_TABLE_CACHE_BYTES += entry_bytes


def clear_arrow_table_cache() -> None:
    """清空结构化表格 PyArrow LRU 缓存。"""
    global _ARROW_TABLE_CACHE_BYTES
    with _ARROW_TABLE_CACHE_LOCK:
        _ARROW_TABLE_CACHE.clear()
        _ARROW_TABLE_CACHE_BYTES = 0


def _resolve_storage_client(
    storage_client: RustFSClient | None,
    settings: BaseConfig,
) -> RustFSClient:
    """解析已注入的对象存储客户端，缺省时按当前应用配置构造。"""
    if storage_client is not None:
        return storage_client
    return RustFSClient.from_settings(settings)


def _serialize_table_meta_fields(
    table: KbTableMeta,
    *,
    doc_title: str,
    active_version: int,
    active_build_uid: str,
) -> dict[str, Any]:
    """将已通过三重门控校验的 KbTableMeta 与标量文档字段组装为标准响应字典。"""
    schema_dict = dict(table.schema_json or {})
    raw_column_names = schema_dict.get("column_names")
    column_names = [str(col) for col in raw_column_names] if isinstance(raw_column_names, list) else []
    return {
        "table_uid": table.table_uid,
        "tenant_id": table.tenant_id,
        "kb_id": table.kb_id,
        "doc_uid": table.doc_uid,
        "doc_title": doc_title,
        "doc_version": int(active_version),
        "build_uid": active_build_uid,
        "active_build_uid": active_build_uid,
        "table_title": table.table_title,
        "kv_context": dict(table.kv_context_json) if isinstance(table.kv_context_json, dict) else None,
        "table_schema": schema_dict,
        "columns": column_names,
        "row_count": int(table.row_count),
        "parquet_object_key": table.parquet_object_key,
    }


async def list_structured_tables(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str | None = None,
    limit: int = 50,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
) -> list[dict[str, Any]]:
    """按三重门控（授权范围、生效代际指针、生命周期与生效期）以单次 JOIN 列出可用结构化表格（无文档 IN 列表上限）。"""
    if authorized_kb_ids is not None:
        intersect_authorized_kbs(authorized_kb_ids=authorized_kb_ids, default_kb_id=kb_id)

    if include_abolished and not allow_historical:
        raise CustomException(
            status_code=403,
            detail="查询历史废止文档需要历史模式授权",
            custom_code=40302,
        )

    capped_limit = max(1, min(int(limit), 200))
    cleaned_doc_uid = doc_uid.strip() if doc_uid is not None and doc_uid.strip() else None
    active_generation = await resolve_active_generation(
        session,
        tenant_id=tenant_id,
        kb_id=kb_id,
    )
    resolved_today = shanghai_now().date()
    allowed_statuses = [DocumentLifecycleStatus.ACTIVE.value]
    if include_abolished:
        allowed_statuses.append(DocumentLifecycleStatus.ABOLISHED.value)
        allowed_statuses.append(DocumentLifecycleStatus.SUPERSEDED_CASCADE.value)

    ptr_gen = aliased(KbActivePointer)
    doc_where: list[Any] = [
        KbTableMeta.tenant_id == tenant_id,
        KbTableMeta.kb_id == kb_id,
        KbDocument.lifecycle_status.in_(allowed_statuses),
    ]
    if not include_abolished:
        doc_where.append(or_(KbDocument.effective_date.is_(None), KbDocument.effective_date <= resolved_today))
    if cleaned_doc_uid is not None:
        doc_where.append(KbTableMeta.doc_uid == cleaned_doc_uid)

    if active_generation == 1:
        has_any_ptr = exists(
            select(1).where(
                KbActivePointer.tenant_id == KbDocument.tenant_id,
                KbActivePointer.kb_id == KbDocument.kb_id,
                KbActivePointer.doc_uid == KbDocument.doc_uid,
            ),
        )
        active_build_uid_expr: Any = case(
            (ptr_gen.id.is_not(None), ptr_gen.active_build_uid),
            (~has_any_ptr, KbDocument.active_build_uid),
            else_=None,
        )
        active_version_expr: Any = case(
            (ptr_gen.id.is_not(None), ptr_gen.active_doc_version),
            (~has_any_ptr, KbDocument.active_version),
            else_=0,
        )
        stmt = (
            select(
                KbTableMeta,
                KbDocument.title,
                active_version_expr.label("active_version"),
                active_build_uid_expr.label("active_build_uid"),
            )
            .select_from(KbTableMeta)
            .join(
                KbDocument,
                and_(
                    KbDocument.tenant_id == KbTableMeta.tenant_id,
                    KbDocument.kb_id == KbTableMeta.kb_id,
                    KbDocument.doc_uid == KbTableMeta.doc_uid,
                ),
            )
            .outerjoin(
                ptr_gen,
                and_(
                    ptr_gen.tenant_id == KbDocument.tenant_id,
                    ptr_gen.kb_id == KbDocument.kb_id,
                    ptr_gen.doc_uid == KbDocument.doc_uid,
                    ptr_gen.generation == active_generation,
                ),
            )
            .where(
                *doc_where,
                active_build_uid_expr.is_not(None),
                active_build_uid_expr != "",
                active_version_expr > 0,
                KbTableMeta.build_uid == active_build_uid_expr,
            )
            .order_by(KbTableMeta.id.asc())
            .limit(capped_limit)
        )
    else:
        active_build_uid_expr = ptr_gen.active_build_uid
        active_version_expr = ptr_gen.active_doc_version
        stmt = (
            select(
                KbTableMeta,
                KbDocument.title,
                active_version_expr.label("active_version"),
                active_build_uid_expr.label("active_build_uid"),
            )
            .select_from(KbTableMeta)
            .join(
                KbDocument,
                and_(
                    KbDocument.tenant_id == KbTableMeta.tenant_id,
                    KbDocument.kb_id == KbTableMeta.kb_id,
                    KbDocument.doc_uid == KbTableMeta.doc_uid,
                ),
            )
            .join(
                ptr_gen,
                and_(
                    ptr_gen.tenant_id == KbDocument.tenant_id,
                    ptr_gen.kb_id == KbDocument.kb_id,
                    ptr_gen.doc_uid == KbDocument.doc_uid,
                    ptr_gen.generation == active_generation,
                ),
            )
            .where(
                *doc_where,
                active_build_uid_expr.is_not(None),
                active_build_uid_expr != "",
                active_version_expr > 0,
                KbTableMeta.build_uid == active_build_uid_expr,
            )
            .order_by(KbTableMeta.id.asc())
            .limit(capped_limit)
        )

    try:
        rows = list((await session.execute(stmt)).all())
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="list_structured_tables")

    results: list[dict[str, Any]] = []
    for table, doc_title, active_version, active_build_uid in rows:
        if not active_build_uid or table.build_uid != active_build_uid:
            continue
        results.append(
            _serialize_table_meta_fields(
                table,
                doc_title=str(doc_title),
                active_version=int(active_version),
                active_build_uid=str(active_build_uid),
            ),
        )
    return results


async def query_structured_table(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    table_uid: str,
    query_spec: dict[str, Any],
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
) -> dict[str, Any]:
    """经共享三重门控核验生效构建后，对目标结构化表格执行只读查询 DSL。"""
    try:
        table = (
            await session.execute(
                select(KbTableMeta).where(
                    KbTableMeta.table_uid == table_uid,
                    KbTableMeta.tenant_id == tenant_id,
                    KbTableMeta.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="query_structured_table")

    if table is None:
        raise CustomException(
            status_code=404,
            detail=f"结构化表格不存在或当前不可见: table_uid={table_uid}",
            custom_code=40440,
        )

    try:
        visible = await resolve_visible_document(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=table.doc_uid,
            authorized_kb_ids=authorized_kb_ids,
            include_abolished=include_abolished,
            allow_historical=allow_historical,
        )
    except CustomException as exc:
        if exc.status_code == 404:
            raise CustomException(
                status_code=404,
                detail=f"结构化表格不存在或当前不可见: table_uid={table_uid}",
                custom_code=40440,
            ) from exc
        raise

    if table.build_uid != visible.active_build_uid:
        raise CustomException(
            status_code=404,
            detail=f"结构化表格所属构建已过期或当前不可见: table_uid={table_uid}",
            custom_code=40440,
        )

    table_uid_str = str(table.table_uid)
    table_doc_uid = str(table.doc_uid)
    doc_title = str(visible.doc.title)
    doc_version = int(visible.active_version)
    active_build_uid = str(visible.active_build_uid)
    table_title = table.table_title
    parquet_object_key = str(table.parquet_object_key)
    schema_dict = dict(table.schema_json or {})
    raw_column_names = schema_dict.get("column_names")
    table_columns = [str(col) for col in raw_column_names] if isinstance(raw_column_names, list) else []

    if query_spec.get("join") is not None or query_spec.get("expected_units") is not None:
        await validate_table_query_against_ontology(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            table_columns=table_columns,
            query_spec=query_spec,
        )

    if session.in_transaction():
        await session.rollback()

    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    cache_key = (
        _storage_cache_scope(storage),
        tenant_id,
        kb_id,
        table_uid_str,
        active_build_uid,
        parquet_object_key,
    )
    cached_arrow = _arrow_cache_get(cache_key)
    if cached_arrow is not None:
        if owns_storage:
            await storage.close()
        arrow_table, table_meta = cached_arrow
        query_result = await asyncio.to_thread(execute_arrow_table_query, arrow_table, table_meta, query_spec)
    else:
        try:
            try:
                blob = await storage.get_object(storage.bucket_parquet, parquet_object_key)
            except FileNotFoundError as exc:
                raise CustomException(
                    status_code=404,
                    detail=f"结构化表格列存对象缺失: table_uid={table_uid}",
                    custom_code=40441,
                ) from exc
        finally:
            if owns_storage:
                await storage.close()

        if blob[:4] == PARQUET_MAGIC:
            arrow_table, table_meta = await asyncio.to_thread(deserialize_parquet_arrow_table, blob)
            _arrow_cache_put(cache_key, arrow_table, table_meta)
            query_result = await asyncio.to_thread(execute_arrow_table_query, arrow_table, table_meta, query_spec)
        else:
            columnar_payload = await asyncio.to_thread(deserialize_columnar_table, blob)
            query_result = await asyncio.to_thread(execute_table_query, columnar_payload, query_spec)

    return {
        "table_uid": table_uid_str,
        "doc_uid": table_doc_uid,
        "doc_title": doc_title,
        "doc_version": doc_version,
        "build_uid": active_build_uid,
        "active_build_uid": active_build_uid,
        "table_title": table_title,
        **query_result,
    }


__all__ = [
    "clear_arrow_table_cache",
    "list_structured_tables",
    "query_structured_table",
]
