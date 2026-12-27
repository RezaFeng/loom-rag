# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:05:00
# @Author  : yangyuexiong
# @File    : cleanup.py
"""引用安全的退役/丢弃构建异步回收服务（严格保护生效指针、在途任务、共享原件与在用代际产物，PR07-AC07）。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import BuildStatus, IngestRunStatus
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.integrations.opensearch import OpenSearchGateway, build_chunk_index_name
from app.integrations.storage import RustFSClient
from app.models.document import KbActivePointer, KbDocBuild, KbDocVersion, KbIngestRun
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord
from app.retrieval.index_backend import HybridChunkIndexStore

DEFAULT_BUILD_RETENTION_SECONDS = 3600
_CLEANABLE_BUILD_STATUSES: frozenset[str] = frozenset(
    {
        BuildStatus.RETIRED.value,
        BuildStatus.DISCARDED.value,
    },
)
_ACTIVE_RUN_STATUSES: tuple[str, ...] = (
    IngestRunStatus.QUEUED.value,
    IngestRunStatus.RUNNING.value,
    IngestRunStatus.RETRY_WAIT.value,
)


@dataclass(frozen=True, slots=True)
class BuildCleanupReport:
    """单次构建引用核查与产物回收执行报告。"""

    build_uid: str
    cleaned: bool
    retryable: bool = False
    retry_after_seconds: int | None = None
    skipped_reason: str | None = None
    deleted_opensearch_chunks: int = 0
    deleted_storage_objects: tuple[str, ...] = ()
    preserved_raw_object_key: str | None = None
    preserved_shared_objects: tuple[str, ...] = ()
    failed_storage_objects: tuple[str, ...] = ()
    last_error: str | None = None


async def cleanup_build_artifacts(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    storage: RustFSClient | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    index_store: HybridChunkIndexStore | None = None,
    retention_seconds: int = DEFAULT_BUILD_RETENTION_SECONDS,
    clock: Clock = default_clock,
) -> BuildCleanupReport:
    """按 PG 权威引用核查后回收单个已退役或已丢弃且过保留期的构建产物与索引块。

    硬性安全不变量：
    1. 任一代际 ``KbActivePointer`` 仍指向 ``build_uid`` 时严禁删除；
    2. 非 ``RETIRED``/``DISCARDED`` 状态或仍被在途 ``KbIngestRun`` 引用时严禁删除；
    3. 未过保留期（``retention_seconds``）的构建延后回收（``retryable=True``）；
    4. 共享原件（``raw_object_key``）与被其他构建引用的对象绝不删除；
    5. 对象存储删除失败时返回 ``cleaned=False, retryable=True``，等待重放安全重试。
    """
    now = normalize_clock_time(clock())
    clean_build_uid = build_uid.strip()
    if not clean_build_uid:
        return BuildCleanupReport(
            build_uid="",
            cleaned=False,
            retryable=False,
            skipped_reason="empty_build_uid",
        )

    # 1. 核查全代际生效指针（跨代际保护）
    active_pointer = (
        await db.execute(
            select(KbActivePointer.id)
            .where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.active_build_uid == clean_build_uid,
            )
            .limit(1),
        )
    ).scalar_one_or_none()
    if active_pointer is not None:
        return BuildCleanupReport(
            build_uid=clean_build_uid,
            cleaned=False,
            retryable=False,
            skipped_reason="active_pointer_referenced",
        )

    # 2. 核查在途任务引用
    active_run = (
        await db.execute(
            select(KbIngestRun.run_uid)
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.build_uid == clean_build_uid,
                KbIngestRun.run_status.in_(_ACTIVE_RUN_STATUSES),
            )
            .limit(1),
        )
    ).scalar_one_or_none()
    if active_run is not None:
        return BuildCleanupReport(
            build_uid=clean_build_uid,
            cleaned=False,
            retryable=True,
            skipped_reason="active_run_referenced",
        )

    # 3. 核查构建记录状态与保留期
    build = (
        await db.execute(
            select(KbDocBuild).where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == clean_build_uid,
            ),
        )
    ).scalar_one_or_none()

    docpack_object_key: str | None = None
    raw_object_key: str | None = None
    parquet_keys: list[str] = []
    preserved_shared: list[str] = []

    if build is not None:
        build_status = str(build.build_status)
        if build_status not in _CLEANABLE_BUILD_STATUSES:
            return BuildCleanupReport(
                build_uid=clean_build_uid,
                cleaned=False,
                retryable=False,
                skipped_reason=f"build_status_protected:{build_status}",
            )

        if retention_seconds > 0 and build.update_time is not None:
            updated_at = normalize_clock_time(build.update_time)
            elapsed = now - updated_at
            retention_delta = timedelta(seconds=int(retention_seconds))
            if elapsed < retention_delta:
                remaining_seconds = max(1, int((retention_delta - elapsed).total_seconds()))
                return BuildCleanupReport(
                    build_uid=clean_build_uid,
                    cleaned=False,
                    retryable=True,
                    retry_after_seconds=remaining_seconds,
                    skipped_reason="within_retention_period",
                    preserved_raw_object_key=str(build.raw_object_key) if build.raw_object_key else None,
                )

        raw_object_key = str(build.raw_object_key).strip() if build.raw_object_key else None
        candidate_docpack = str(build.docpack_object_key).strip() if build.docpack_object_key else None
        manifest = dict(build.manifest_json or {})
        raw_parquet_list = manifest.get("parquet_object_keys")
        candidate_parquets: list[str] = [str(k).strip() for k in raw_parquet_list if str(k).strip()] if isinstance(raw_parquet_list, list) else []

        table_parquets = [
            str(k).strip()
            for k in (
                await db.execute(
                    select(KbTableMeta.parquet_object_key).where(
                        KbTableMeta.tenant_id == tenant_id,
                        KbTableMeta.kb_id == kb_id,
                        KbTableMeta.build_uid == clean_build_uid,
                    ),
                )
            )
            .scalars()
            .all()
            if k and str(k).strip()
        ]
        for key in table_parquets:
            if key not in candidate_parquets:
                candidate_parquets.append(key)

        # 检查是否被其他构建共享（若共享则保留）
        if candidate_docpack:
            other_docpack_ref = (
                await db.execute(
                    select(KbDocBuild.build_uid)
                    .where(
                        KbDocBuild.docpack_object_key == candidate_docpack,
                        KbDocBuild.build_uid != clean_build_uid,
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()
            if other_docpack_ref is not None:
                preserved_shared.append(candidate_docpack)
            else:
                docpack_object_key = candidate_docpack

        for pq_key in candidate_parquets:
            other_pq_ref = (
                await db.execute(
                    select(KbTableMeta.table_uid)
                    .where(
                        KbTableMeta.parquet_object_key == pq_key,
                        KbTableMeta.build_uid != clean_build_uid,
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()
            if other_pq_ref is not None:
                preserved_shared.append(pq_key)
            else:
                parquet_keys.append(pq_key)

        # 显式核查共享原件（raw_object_key 永不由构建清理删除）
        if raw_object_key:
            _ = (
                await db.execute(
                    select(KbDocVersion.id)
                    .where(
                        KbDocVersion.raw_object_key == raw_object_key,
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()

    # 读取同文档当前仍生效的构建集合，确保内存索引清理不误伤生效构建
    active_doc_builds = {
        str(uid)
        for uid in (
            await db.execute(
                select(KbActivePointer.active_build_uid).where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid == doc_uid,
                ),
            )
        )
        .scalars()
        .all()
        if uid
    }

    build_generation = int(build.generation) if build is not None and build.generation is not None else None

    # 释放只读事务后再执行 OpenSearch 与 RustFS 外部 I/O
    if db.in_transaction():
        await db.rollback()

    # 4. 清理 OpenSearch 中该退役/丢弃构建的陈旧切块（严格按 build_uid 与所属代际过滤）
    deleted_os_chunks = 0
    if opensearch_gateway is not None:
        index_name = build_chunk_index_name(tenant_id, kb_id)
        os_filters: list[dict[str, Any]] = [
            {"term": {"tenant_id": tenant_id}},
            {"term": {"kb_id": kb_id}},
            {"term": {"build_uid": clean_build_uid}},
        ]
        if build_generation is not None:
            os_filters.append({"term": {"generation": build_generation}})
        try:
            del_resp = await opensearch_gateway.delete_by_query(
                index=index_name,
                body={
                    "query": {
                        "bool": {
                            "filter": os_filters,
                        },
                    },
                },
                refresh=True,
            )
            deleted_os_chunks = int(del_resp.get("deleted", 0)) if isinstance(del_resp, dict) else 0
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"构建清理 OpenSearch 失败（可重试）: build_uid={clean_build_uid}, err={exc}")
            return BuildCleanupReport(
                build_uid=clean_build_uid,
                cleaned=False,
                retryable=True,
                skipped_reason="opensearch_delete_failed",
                preserved_raw_object_key=raw_object_key,
                preserved_shared_objects=tuple(preserved_shared),
                last_error=str(exc),
            )

    if index_store is not None and clean_build_uid not in active_doc_builds:
        if len(active_doc_builds) <= 1:
            index_store.delete_document_builds(
                tenant_id,
                kb_id,
                doc_uid,
                keep_build_uid=next(iter(active_doc_builds), None),
            )
        else:
            preserved_chunks = [
                item
                for item in index_store.list_doc_chunks(tenant_id, kb_id, doc_uid)
                if item.build_uid in active_doc_builds and item.build_uid != clean_build_uid
            ]
            index_store.delete_document_builds(tenant_id, kb_id, doc_uid)
            by_build: dict[str, list[ChunkRecord]] = {}
            for chunk in preserved_chunks:
                by_build.setdefault(chunk.build_uid, []).append(chunk)
            for active_uid, active_chunks in by_build.items():
                index_store.upsert_build(tenant_id, kb_id, doc_uid, active_uid, active_chunks)

    # 5. 清理 RustFS 中仅归属本构建的产物（DocPack 与 Parquet），严禁触碰共享原件
    deleted_objects: list[str] = []
    failed_objects: list[str] = []
    last_error: str | None = None
    if storage is not None:
        targets: list[tuple[str, str]] = []
        if docpack_object_key:
            targets.append((storage.bucket_docpack, docpack_object_key))
        targets.extend((storage.bucket_parquet, pq_key) for pq_key in parquet_keys)

        for bucket, obj_key in targets:
            try:
                await storage.delete_object(bucket, obj_key)
                deleted_objects.append(f"{bucket}/{obj_key}")
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"构建清理 RustFS 对象删除失败（保留事件待重试）: build_uid={clean_build_uid}, target={bucket}/{obj_key}, err={exc}")
                failed_objects.append(f"{bucket}/{obj_key}")
                last_error = str(exc)

    if failed_objects:
        return BuildCleanupReport(
            build_uid=clean_build_uid,
            cleaned=False,
            retryable=True,
            skipped_reason="storage_delete_failed",
            deleted_opensearch_chunks=deleted_os_chunks,
            deleted_storage_objects=tuple(deleted_objects),
            preserved_raw_object_key=raw_object_key,
            preserved_shared_objects=tuple(preserved_shared),
            failed_storage_objects=tuple(failed_objects),
            last_error=last_error,
        )

    return BuildCleanupReport(
        build_uid=clean_build_uid,
        cleaned=True,
        retryable=False,
        deleted_opensearch_chunks=deleted_os_chunks,
        deleted_storage_objects=tuple(deleted_objects),
        preserved_raw_object_key=raw_object_key,
        preserved_shared_objects=tuple(preserved_shared),
    )


__all__ = [
    "DEFAULT_BUILD_RETENTION_SECONDS",
    "BuildCleanupReport",
    "cleanup_build_artifacts",
]
