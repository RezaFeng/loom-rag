# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:05:00
# @Author  : yangyuexiong
# @File    : cleanup.py
"""引用安全的退役/丢弃构建异步回收服务（对称清理 Qdrant 点集、PG kb_chunk_evidences 与未共享对象，PR23-AC05）。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import BuildStatus, IngestRunStatus
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore
from app.models.document import KbActivePointer, KbDocBuild, KbIngestRun
from app.models.taxonomy import KbTableMeta
from app.services.publication.mutations import delete_build_chunk_evidences_in_tx
from app.services.publication.targets import try_build_vector_target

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
    deleted_vector_points: int = 0
    deleted_pg_evidences: int = 0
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
    vector_store: HybridVectorStore | None = None,
    retention_seconds: int = DEFAULT_BUILD_RETENTION_SECONDS,
    clock: Clock = default_clock,
) -> BuildCleanupReport:
    """按 PG 权威引用核查后对称回收退役/废弃构建的 Qdrant 向量点、PG 证据行与对象产物。"""
    del doc_uid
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

        if candidate_parquets:
            shared_parquets = {
                str(k).strip()
                for k in (
                    await db.execute(
                        select(KbTableMeta.parquet_object_key).where(
                            KbTableMeta.parquet_object_key.in_(candidate_parquets),
                            KbTableMeta.build_uid != clean_build_uid,
                        ),
                    )
                )
                .scalars()
                .all()
                if k and str(k).strip()
            }
            for pq_key in candidate_parquets:
                if pq_key in shared_parquets:
                    preserved_shared.append(pq_key)
                else:
                    parquet_keys.append(pq_key)

    target = await try_build_vector_target(db, build) if build is not None else None

    # 释放只读事务后再执行 Qdrant 与 RustFS 外部 I/O
    if db.in_transaction():
        await db.rollback()

    # 4. 清理 Qdrant 中该退役/丢弃构建的陈旧向量点
    deleted_vector_points = 0
    if vector_store is not None and target is not None:
        try:
            deleted_vector_points = await vector_store.delete_build(target, build_uid=clean_build_uid)
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"构建清理 Qdrant 向量点失败（可重试）: build_uid={clean_build_uid}, err={exc}")
            return BuildCleanupReport(
                build_uid=clean_build_uid,
                cleaned=False,
                retryable=True,
                skipped_reason="vector_store_delete_failed",
                preserved_raw_object_key=raw_object_key,
                preserved_shared_objects=tuple(preserved_shared),
                last_error=str(exc),
            )

    # 5. 短事务对称删除 PG kb_chunk_evidences 行（删除前二次校验无生效指针引用）
    deleted_pg_evidences = 0
    recheck_pointer = (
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
    if recheck_pointer is None:
        deleted_pg_evidences = await delete_build_chunk_evidences_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uid=clean_build_uid,
        )
        await db.commit()
    else:
        await db.rollback()
        return BuildCleanupReport(
            build_uid=clean_build_uid,
            cleaned=False,
            retryable=False,
            skipped_reason="active_pointer_referenced",
        )

    # 6. 清理 RustFS 中仅归属本构建的产物（DocPack 与 Parquet），严禁触碰共享原件
    deleted_objects: list[str] = []
    failed_objects: list[str] = []
    last_error: str | None = None
    if storage is not None:
        targets_by_bucket: dict[str, list[str]] = {}
        if docpack_object_key:
            targets_by_bucket.setdefault(storage.bucket_docpack, []).append(docpack_object_key)
        if parquet_keys:
            targets_by_bucket.setdefault(storage.bucket_parquet, []).extend(parquet_keys)

        for bucket, bucket_keys in targets_by_bucket.items():
            try:
                deleted_batch, failed_batch = await storage.delete_objects(bucket, bucket_keys)
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"构建清理 RustFS 批量对象删除失败（保留事件待重试）: build_uid={clean_build_uid}, bucket={bucket}, err={exc}")
                failed_objects.extend(f"{bucket}/{obj_key}" for obj_key in bucket_keys)
                last_error = str(exc)
                continue
            deleted_objects.extend(f"{bucket}/{obj_key}" for obj_key in deleted_batch)
            for obj_key, err_msg in failed_batch:
                logger.warning(f"构建清理 RustFS 对象删除失败（保留事件待重试）: build_uid={clean_build_uid}, target={bucket}/{obj_key}, err={err_msg}")
                failed_objects.append(f"{bucket}/{obj_key}")
                last_error = err_msg

    if failed_objects:
        return BuildCleanupReport(
            build_uid=clean_build_uid,
            cleaned=False,
            retryable=True,
            skipped_reason="storage_delete_failed",
            deleted_vector_points=deleted_vector_points,
            deleted_pg_evidences=deleted_pg_evidences,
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
        deleted_vector_points=deleted_vector_points,
        deleted_pg_evidences=deleted_pg_evidences,
        deleted_storage_objects=tuple(deleted_objects),
        preserved_raw_object_key=raw_object_key,
        preserved_shared_objects=tuple(preserved_shared),
    )


__all__ = [
    "DEFAULT_BUILD_RETENTION_SECONDS",
    "BuildCleanupReport",
    "cleanup_build_artifacts",
]
