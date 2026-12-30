# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 23:10:00
# @Author  : yangyuexiong
# @File    : tables.py
"""构建与发布域结构化表格双轨持久化与清理原语（publication 域独占写 kb_tables_meta）。"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from loguru import logger
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.documents.table_store import (
    DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
    build_table_columnar_key,
    extract_structured_tables,
    serialize_columnar_table,
)
from app.integrations.storage import RustFSClient
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord, UnifiedDOM
from app.utils.uuid_tools import deterministic_uuid5

_PARQUET_UPLOAD_CONCURRENCY = 16


async def extract_and_upload_structured_tables(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    dom: UnifiedDOM,
    chunks: Sequence[ChunkRecord] | None = None,
    storage: RustFSClient,
    min_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
) -> tuple[list[dict[str, Any]], list[str]]:
    """在事务外抽取达标结构化大表并并发上传列存 Parquet 对象至 RustFS，返回元数据载荷与已写入对象键清单。"""
    extracted_tables = extract_structured_tables(
        dom,
        chunks=chunks,
        min_rows=min_rows,
    )
    if not extracted_tables:
        return [], []

    upload_sem = asyncio.Semaphore(_PARQUET_UPLOAD_CONCURRENCY)

    async def _upload_one(table: Any) -> tuple[dict[str, Any], str]:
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
        async with upload_sem:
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
        payload = {
            "table_uid": table_uid,
            "table_title": table.table_title,
            "kv_context_json": table.kv_context,
            "schema_json": table.schema_json,
            "row_count": table.row_count,
            "parquet_object_key": object_key,
        }
        return payload, object_key

    results = await asyncio.gather(*(_upload_one(table) for table in extracted_tables))
    table_payloads = [payload for payload, _ in results]
    parquet_keys = [obj_key for _, obj_key in results]
    return table_payloads, parquet_keys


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
    """在文档入库构建阶段抽取达标大表、上传列存压缩对象并登记 KbTableMeta 目录行。"""
    table_payloads, _ = await extract_and_upload_structured_tables(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        build_uid=build_uid,
        dom=dom,
        chunks=chunks,
        storage=storage,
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
    for tbl in table_payloads:
        session.add(
            KbTableMeta(
                table_uid=str(tbl["table_uid"]),
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                table_title=str(tbl["table_title"]),
                kv_context_json=dict(tbl["kv_context_json"]) if isinstance(tbl.get("kv_context_json"), dict) else None,
                schema_json=dict(tbl["schema_json"]) if isinstance(tbl.get("schema_json"), dict) else {},
                row_count=int(tbl["row_count"]),
                parquet_object_key=str(tbl["parquet_object_key"]),
            ),
        )
        persisted_summaries.append(
            {
                "table_uid": tbl["table_uid"],
                "table_title": tbl["table_title"],
                "row_count": tbl["row_count"],
                "parquet_object_key": tbl["parquet_object_key"],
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
    auto_commit: bool = False,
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
    if auto_commit:
        await session.commit()

    if storage is not None and object_keys:
        try:
            _, failed_batch = await storage.delete_objects(storage.bucket_parquet, object_keys)
            for key, err_msg in failed_batch:
                logger.warning(f"清理已删除文档的结构化表格列存对象失败（忽略继续）: key={key}, err={err_msg}")
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"批量清理已删除文档的结构化表格列存对象失败（忽略继续）: count={len(object_keys)}, err={exc}")

    return len(rows)


__all__ = [
    "delete_structured_tables_for_document",
    "extract_and_upload_structured_tables",
    "persist_structured_tables_for_build",
]
