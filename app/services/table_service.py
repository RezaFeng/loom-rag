# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 02:35:00
# @Author  : yangyuexiong
# @File    : table_service.py
"""结构化表格双轨持久化、多租户生效构建可见性列表与只读列存查询服务。"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from loguru import logger
from sqlalchemy import delete, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus
from app.documents.table_store import (
    DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
    PARQUET_MAGIC,
    build_table_columnar_key,
    deserialize_columnar_table,
    deserialize_parquet_arrow_table,
    execute_arrow_table_query,
    execute_table_query,
    extract_structured_tables,
    serialize_columnar_table,
)
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbDocument
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord, UnifiedDOM
from app.utils.uuid_tools import deterministic_uuid5


def _resolve_storage_client(
    storage_client: RustFSClient | None,
    settings: BaseConfig,
) -> RustFSClient:
    """解析已注入的对象存储客户端，缺省时按当前应用配置构造。"""
    if storage_client is not None:
        return storage_client
    return RustFSClient.from_settings(settings)


def _serialize_table_meta(table: KbTableMeta, doc: KbDocument) -> dict[str, Any]:
    """将已通过可见性校验的 KbTableMeta 与 KbDocument 组装为标准响应字典。"""
    schema_dict = dict(table.schema_json or {})
    raw_column_names = schema_dict.get("column_names")
    column_names = [str(col) for col in raw_column_names] if isinstance(raw_column_names, list) else []
    return {
        "table_uid": table.table_uid,
        "tenant_id": table.tenant_id,
        "kb_id": table.kb_id,
        "doc_uid": table.doc_uid,
        "doc_title": doc.title,
        "doc_version": int(table.doc_version),
        "build_uid": table.build_uid,
        "table_title": table.table_title,
        "kv_context": dict(table.kv_context_json) if isinstance(table.kv_context_json, dict) else None,
        "table_schema": schema_dict,
        "columns": column_names,
        "row_count": int(table.row_count),
        "parquet_object_key": table.parquet_object_key,
    }


async def persist_structured_tables_for_build(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    dom: UnifiedDOM,
    chunks: Sequence[ChunkRecord] | None = None,
    storage: RustFSClient,
    min_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
) -> list[dict[str, Any]]:
    """在文档入库构建阶段抽取达标大表、上传列存压缩对象并登记 KbTableMeta 目录行。

    本函数不主动提交事务，由调用方在原子构建事务中统一 commit/rollback；同一
    ``build_uid`` 重试时会先清理旧登记记录确保幂等。
    """
    extracted_tables = extract_structured_tables(
        dom,
        chunks=chunks,
        min_rows=min_rows,
    )

    await session.execute(
        delete(KbTableMeta).where(
            KbTableMeta.tenant_id == tenant_id,
            KbTableMeta.kb_id == kb_id,
            KbTableMeta.doc_uid == doc_uid,
            KbTableMeta.build_uid == build_uid,
        ),
    )

    persisted_summaries: list[dict[str, Any]] = []
    for table in extracted_tables:
        table_uid = deterministic_uuid5(
            "table",
            tenant_id,
            kb_id,
            doc_uid,
            build_uid,
            table.node_id,
            table.table_index,
        )
        object_key = build_table_columnar_key(
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uid=build_uid,
            table_uid=table_uid,
        )
        columnar_payload = table.to_columnar_payload(table_uid=table_uid)
        parquet_blob = await asyncio.to_thread(serialize_columnar_table, columnar_payload)
        await storage.put_object(
            storage.bucket_parquet,
            object_key,
            parquet_blob,
            content_type="application/vnd.apache.parquet",
            metadata={
                "tenant_id": tenant_id,
                "kb_id": kb_id,
                "doc_uid": doc_uid,
                "build_uid": build_uid,
                "table_uid": table_uid,
            },
        )
        session.add(
            KbTableMeta(
                table_uid=table_uid,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                table_title=table.table_title,
                kv_context_json=table.kv_context,
                schema_json=table.schema_json,
                row_count=table.row_count,
                parquet_object_key=object_key,
            ),
        )
        persisted_summaries.append(
            {
                "table_uid": table_uid,
                "table_title": table.table_title,
                "row_count": table.row_count,
                "parquet_object_key": object_key,
            },
        )

    return persisted_summaries


async def delete_structured_tables_for_document(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    storage: RustFSClient | None = None,
) -> int:
    """删除文档关联的全部结构化表格目录记录，并按需尽力清理对象存储列存文件。"""
    rows = list(
        (
            await session.execute(
                select(KbTableMeta).where(
                    KbTableMeta.tenant_id == tenant_id,
                    KbTableMeta.kb_id == kb_id,
                    KbTableMeta.doc_uid == doc_uid,
                ),
            )
        )
        .scalars()
        .all(),
    )
    if not rows:
        return 0

    object_keys = [row.parquet_object_key for row in rows if row.parquet_object_key]
    await session.execute(
        delete(KbTableMeta).where(
            KbTableMeta.tenant_id == tenant_id,
            KbTableMeta.kb_id == kb_id,
            KbTableMeta.doc_uid == doc_uid,
        ),
    )

    if storage is not None:
        for key in object_keys:
            try:
                await storage.delete_object(storage.bucket_parquet, key)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"清理已删除文档的结构化表格列存对象失败（忽略继续）: key={key}, err={exc}")

    return len(rows)


async def list_structured_tables(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """按租户/知识库隔离与当前生效 ACTIVE 构建可见性列出全部可用结构化表格。

    Args:
        session: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 可选按所属文档标识过滤。
        limit: 最大返回条目数，自动钳制在 ``[1, 200]``。

    Returns:
        结构化表格元数据字典列表。
    """
    capped_limit = max(1, min(int(limit), 200))
    today = shanghai_now().date()
    stmt = (
        select(KbTableMeta, KbDocument)
        .join(
            KbDocument,
            (KbDocument.tenant_id == KbTableMeta.tenant_id) & (KbDocument.kb_id == KbTableMeta.kb_id) & (KbDocument.doc_uid == KbTableMeta.doc_uid),
        )
        .where(
            KbTableMeta.tenant_id == tenant_id,
            KbTableMeta.kb_id == kb_id,
            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
            KbDocument.active_build_uid.is_not(None),
            KbTableMeta.build_uid == KbDocument.active_build_uid,
            or_(KbDocument.effective_date.is_(None), KbDocument.effective_date <= today),
        )
        .order_by(KbTableMeta.id.asc())
        .limit(capped_limit)
    )
    if doc_uid is not None and doc_uid.strip():
        stmt = stmt.where(KbTableMeta.doc_uid == doc_uid.strip())

    rows = (await session.execute(stmt)).all()
    return [_serialize_table_meta(table, doc) for table, doc in rows]


async def query_structured_table(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    table_uid: str,
    query_spec: dict[str, Any],
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """校验多租户与 ACTIVE 生效构建可见性后，对目标结构化表格执行只读查询 DSL。

    Args:
        session: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        table_uid: 结构化表格唯一标识。
        query_spec: 只读查询 DSL 字典（支持 select/filters/group_by/aggregations/order_by/limit/auto_correct_columns）。
        storage_client: 可选注入的 RustFS 对象存储客户端。
        settings: 可选应用配置实例。

    Returns:
        包含清洗后结果行、原始展示行、全量 ``summary_stats`` 与纠偏映射的响应字典。

    Raises:
        CustomException: 表格不存在/跨租户/非生效构建（404）或查询 DSL 非法（400）时抛出。
    """
    today = shanghai_now().date()
    stmt = (
        select(KbTableMeta, KbDocument)
        .join(
            KbDocument,
            (KbDocument.tenant_id == KbTableMeta.tenant_id) & (KbDocument.kb_id == KbTableMeta.kb_id) & (KbDocument.doc_uid == KbTableMeta.doc_uid),
        )
        .where(
            KbTableMeta.table_uid == table_uid,
            KbTableMeta.tenant_id == tenant_id,
            KbTableMeta.kb_id == kb_id,
            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
            KbDocument.active_build_uid.is_not(None),
            KbTableMeta.build_uid == KbDocument.active_build_uid,
            or_(KbDocument.effective_date.is_(None), KbDocument.effective_date <= today),
        )
    )
    row = (await session.execute(stmt)).one_or_none()
    if row is None:
        raise CustomException(
            status_code=404,
            detail=f"结构化表格不存在或当前不可见: table_uid={table_uid}",
            custom_code=40440,
        )

    table, doc = row
    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        try:
            blob = await storage.get_object(storage.bucket_parquet, table.parquet_object_key)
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
        "table_uid": table.table_uid,
        "doc_uid": table.doc_uid,
        "doc_title": doc.title,
        "build_uid": table.build_uid,
        "table_title": table.table_title,
        **query_result,
    }


__all__ = [
    "delete_structured_tables_for_document",
    "list_structured_tables",
    "persist_structured_tables_for_build",
    "query_structured_table",
]
