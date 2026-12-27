# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:48:00
# @Author  : yangyuexiong
# @File    : tables.py
"""证据域纯只读结构化表格目录与列存查询服务（共享 evidence.visibility 三重门控，零数据库写操作）。"""

from __future__ import annotations

import asyncio
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.documents.table_store import (
    PARQUET_MAGIC,
    deserialize_columnar_table,
    deserialize_parquet_arrow_table,
    execute_arrow_table_query,
    execute_table_query,
)
from app.integrations.storage import RustFSClient
from app.models.taxonomy import KbTableMeta
from app.services.evidence.visibility import (
    VisibleDocumentRef,
    query_visible_documents_batch,
    raise_pg_unavailable,
    resolve_visible_document,
)
from app.services.vocabulary.governance import validate_table_query_against_ontology


def _resolve_storage_client(
    storage_client: RustFSClient | None,
    settings: BaseConfig,
) -> RustFSClient:
    """解析已注入的对象存储客户端，缺省时按当前应用配置构造。"""
    if storage_client is not None:
        return storage_client
    return RustFSClient.from_settings(settings)


def _serialize_table_meta(table: KbTableMeta, visible: VisibleDocumentRef) -> dict[str, Any]:
    """将已通过三重门控校验的 KbTableMeta 与可见文档快照组装为标准响应字典。"""
    schema_dict = dict(table.schema_json or {})
    raw_column_names = schema_dict.get("column_names")
    column_names = [str(col) for col in raw_column_names] if isinstance(raw_column_names, list) else []
    return {
        "table_uid": table.table_uid,
        "tenant_id": table.tenant_id,
        "kb_id": table.kb_id,
        "doc_uid": table.doc_uid,
        "doc_title": visible.doc.title,
        "doc_version": int(visible.active_version),
        "build_uid": visible.active_build_uid,
        "active_build_uid": visible.active_build_uid,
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
    """按三重门控（授权范围、生效代际指针、生命周期与生效期）列出可用结构化表格。"""
    capped_limit = max(1, min(int(limit), 200))
    filter_uids = [doc_uid.strip()] if doc_uid is not None and doc_uid.strip() else None
    visible_docs = await query_visible_documents_batch(
        session,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
        doc_uids=filter_uids,
    )
    if not visible_docs:
        return []

    active_build_uids = sorted({ref.active_build_uid for ref in visible_docs.values()})
    try:
        stmt = (
            select(KbTableMeta)
            .where(
                KbTableMeta.tenant_id == tenant_id,
                KbTableMeta.kb_id == kb_id,
                KbTableMeta.doc_uid.in_(sorted(visible_docs.keys())),
                KbTableMeta.build_uid.in_(active_build_uids),
            )
            .order_by(KbTableMeta.id.asc())
            .limit(capped_limit)
        )
        rows = list((await session.execute(stmt)).scalars().all())
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="list_structured_tables")

    results: list[dict[str, Any]] = []
    for table in rows:
        visible = visible_docs.get(table.doc_uid)
        if visible is None or table.build_uid != visible.active_build_uid:
            continue
        results.append(_serialize_table_meta(table, visible))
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
    "list_structured_tables",
    "query_structured_table",
]
