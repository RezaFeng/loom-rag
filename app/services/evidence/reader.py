# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:55:00
# @Author  : yangyuexiong
# @File    : reader.py
"""证据域纯只读文档详情、列表、原件、DOM、DocPack、切块与页图预览服务（零数据库写操作）。"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from collections.abc import Collection
from typing import Any

from loguru import logger
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    DocReferenceStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
)
from app.documents.docpack import DocPackRangeReader
from app.documents.preview import (
    ExternalPngRenderer,
    extract_page_excerpt_from_tree,
    is_valid_png,
    render_page_preview,
)
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import (
    KbActivePointer,
    KbDocBuild,
    KbDocChunk,
    KbDocTree,
    KbDocument,
    KbIngestRun,
)
from app.models.lineage import KbDocReference
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store
from app.schemas.pagination import page_size, query_result
from app.services.evidence.visibility import (
    is_document_currently_visible,
    raise_pg_unavailable,
    resolve_active_generation,
    resolve_visible_document,
)
from app.services.ingestion.transitions import derive_document_ingest_status


def _resolve_storage_client(
    storage_client: RustFSClient | None,
    settings: BaseConfig,
) -> RustFSClient:
    """解析注入的对象存储客户端，缺省时按当前配置创建。"""
    if storage_client is not None:
        return storage_client
    return RustFSClient.from_settings(settings)


def build_page_preview_key(doc_uid: str, doc_version: int, page_no: int, *, build_uid: str | None = None) -> str:
    """构造按构建隔离的页级预览 PNG 缓存对象键。"""
    if build_uid:
        return f"previews/{doc_uid}/{build_uid}/v{doc_version}/page_{page_no}.png"
    return f"previews/{doc_uid}/v{doc_version}/page_{page_no}.png"


def _compute_ingest_run_progress(
    run_status: str,
    current_stage: str,
    checkpoint: dict[str, Any],
) -> int:
    """依据任务状态、执行阶段与检查点计算 0–100 的进度百分比。"""
    if run_status == IngestRunStatus.SUCCEEDED.value:
        return 100
    if run_status in {
        IngestRunStatus.FAILED.value,
        IngestRunStatus.CANCELLED.value,
        IngestRunStatus.SUPERSEDED.value,
        IngestRunStatus.POISONED.value,
    }:
        raw = checkpoint.get("progress_pct")
        return max(0, min(99, int(raw))) if isinstance(raw, int) else 0
    if run_status == IngestRunStatus.QUEUED.value:
        return 10
    if run_status == IngestRunStatus.RETRY_WAIT.value:
        return 15
    raw_pct = checkpoint.get("progress_pct")
    if isinstance(raw_pct, int) and 0 <= raw_pct <= 99:
        return raw_pct
    stage_pct = {
        "queued": 5,
        "loading_source": 15,
        "parsing": 35,
        "chunking": 55,
        "embedding": 70,
        "indexing": 85,
        "publishing": 95,
        "completed": 100,
    }
    return stage_pct.get(current_stage, 25)


def _is_ingest_run_retryable(
    run_status: str | None,
    ingest_status: str | None,
    lifecycle_status: str | None,
) -> bool:
    """判断当前入库任务失败或取消后是否允许人工重试。"""
    if lifecycle_status == DocumentLifecycleStatus.DELETED.value:
        return False
    if run_status in {
        IngestRunStatus.FAILED.value,
        IngestRunStatus.CANCELLED.value,
        IngestRunStatus.POISONED.value,
    }:
        return True
    return ingest_status == DocumentIngestStatus.FAILED.value


def _serialize_latest_run(
    latest_run: KbIngestRun | None,
    *,
    doc_ingest_status: str,
    lifecycle_status: str,
) -> dict[str, Any] | None:
    """将最近一次入库任务序列化为与生效版本解耦的结构化摘要。"""
    if latest_run is None:
        return None
    cp = dict(latest_run.checkpoint_json or {})
    progress_pct = _compute_ingest_run_progress(
        str(latest_run.run_status),
        str(latest_run.current_stage),
        cp,
    )
    return {
        "run_uid": latest_run.run_uid,
        "doc_version": int(latest_run.doc_version),
        "generation": int(latest_run.generation),
        "build_uid": latest_run.build_uid,
        "run_status": str(latest_run.run_status),
        "current_stage": str(latest_run.current_stage),
        "outcome": latest_run.outcome,
        "progress_pct": progress_pct,
        "error_code": latest_run.error_code,
        "error_detail": latest_run.error_detail,
        "retryable": _is_ingest_run_retryable(
            str(latest_run.run_status),
            doc_ingest_status,
            lifecycle_status,
        ),
        "warnings_count": len(latest_run.warnings_json or []),
    }


def _serialize_chunk(chunk: ChunkRecord) -> dict[str, Any]:
    """将 ChunkRecord 序列化为 REST API 切块分页响应条目。"""
    return {
        "chunk_uid": chunk.chunk_uid,
        "doc_uid": chunk.doc_uid,
        "doc_version": int(chunk.doc_version),
        "build_uid": chunk.build_uid,
        "active_build_uid": chunk.build_uid,
        "chunk_index": int(chunk.chunk_index),
        "node_id": chunk.node_id,
        "parent_node_id": chunk.parent_node_id,
        "doc_title": chunk.doc_title,
        "heading_path": chunk.heading_path,
        "page_no": int(chunk.page_start),
        "page_start": int(chunk.page_start),
        "page_end": int(chunk.page_start),
        "chunk_text": chunk.chunk_text,
        "raw_text": chunk.raw_text,
        "std_code": chunk.std_code,
        "doc_year": chunk.doc_year,
        "tag_facets": list(chunk.tag_facets),
        "concept_uids": list(chunk.concept_uids),
        "entity_uids": list(chunk.entity_uids),
        "token_count": int(chunk.token_count),
        "prov_boxes": [dict(box) for box in chunk.prov_boxes],
    }


async def get_document_detail(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
) -> dict[str, Any]:
    """按租户与知识库隔离范围查询单篇文档热状态详情，显式并列返回生效版本、可见性与最新任务。"""
    active_generation = await resolve_active_generation(db, tenant_id=tenant_id, kb_id=kb_id)
    try:
        doc = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                ),
            )
        ).scalar_one_or_none()
        if doc is None:
            raise CustomException(
                status_code=404,
                detail=f"文档不存在: doc_uid={doc_uid}",
                custom_code=40401,
            )

        latest_run = (
            await db.execute(
                select(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.doc_uid == doc_uid,
                )
                .order_by(KbIngestRun.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()

        pointer_rows = list(
            (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.doc_uid == doc_uid,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        pointer_for_gen = next((ptr for ptr in pointer_rows if int(ptr.generation) == active_generation), None)
        has_any_pointer = bool(pointer_rows)

        if doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
            resolved_active_build_uid = None
            resolved_active_version = 0
        elif pointer_for_gen is not None and pointer_for_gen.active_build_uid:
            resolved_active_build_uid = str(pointer_for_gen.active_build_uid)
            resolved_active_version = int(pointer_for_gen.active_doc_version or doc.active_version or 0)
        elif not has_any_pointer and active_generation == 1 and doc.active_build_uid:
            resolved_active_build_uid = str(doc.active_build_uid)
            resolved_active_version = int(doc.active_version or 0)
        else:
            resolved_active_build_uid = None
            resolved_active_version = int(doc.active_version or 0) if not has_any_pointer else 0

        resolved_docpack_key: str | None = None
        if resolved_active_build_uid:
            resolved_docpack_key = (
                await db.execute(
                    select(KbDocBuild.docpack_object_key).where(
                        KbDocBuild.tenant_id == tenant_id,
                        KbDocBuild.kb_id == kb_id,
                        KbDocBuild.build_uid == resolved_active_build_uid,
                    ),
                )
            ).scalar_one_or_none()
        if resolved_docpack_key is None and resolved_active_build_uid is not None:
            resolved_docpack_key = doc.docpack_object_key
    except CustomException:
        raise
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="get_document_detail")

    cp = dict(latest_run.checkpoint_json or {}) if latest_run is not None else {}
    resolved_ingest_status = (
        derive_document_ingest_status(latest_run, active_version=resolved_active_version) if latest_run is not None else str(doc.ingest_status)
    )
    visible = is_document_currently_visible(
        doc,
        pointer=pointer_for_gen,
        has_any_pointer=has_any_pointer,
        active_generation=active_generation,
    )
    latest_run_summary = _serialize_latest_run(
        latest_run,
        doc_ingest_status=resolved_ingest_status,
        lifecycle_status=str(doc.lifecycle_status),
    )

    return {
        "doc_uid": doc.doc_uid,
        "tenant_id": doc.tenant_id,
        "kb_id": doc.kb_id,
        "client_doc_id": doc.client_doc_id,
        "title": doc.title,
        "mime_type": doc.mime_type,
        "std_series_key": doc.std_series_key,
        "std_year": doc.std_year,
        "doc_sha256": doc.doc_sha256,
        "latest_version": int(doc.latest_version),
        "active_version": resolved_active_version,
        "active_build_uid": resolved_active_build_uid,
        "visible": visible,
        "lifecycle_status": doc.lifecycle_status,
        "effective_date": doc.effective_date.isoformat() if doc.effective_date is not None else None,
        "superseded_by_doc_uid": doc.superseded_by_doc_uid,
        "ingest_status": resolved_ingest_status,
        "processing_epoch": int(doc.processing_epoch),
        "crash_count": int(doc.crash_count),
        "docpack_object_key": resolved_docpack_key,
        "latest_run_uid": latest_run.run_uid if latest_run is not None else None,
        "latest_run": latest_run_summary,
        "pipeline_name": str(cp.get("pipeline_name")) if cp.get("pipeline_name") else None,
        "compiled_digest": str(cp.get("compiled_digest")) if cp.get("compiled_digest") else None,
        "operator_traces": list(cp.get("operator_traces") or []) if isinstance(cp.get("operator_traces"), list) else [],
        "vision_metrics": dict(cp.get("vision_metrics") or {}) if isinstance(cp.get("vision_metrics"), dict) else {},
        "repair_metrics": dict(cp.get("repair_metrics") or {}) if isinstance(cp.get("repair_metrics"), dict) else {},
        "ontology_metrics": dict(cp.get("ontology_metrics") or {}) if isinstance(cp.get("ontology_metrics"), dict) else {},
    }


async def get_document_raw_file(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """经共享三重门控核验生效构建后，读取文档当前生效版本的原始上传文件字节流。"""
    visible = await resolve_visible_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
    )
    try:
        build = (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.doc_uid == doc_uid,
                    KbDocBuild.build_uid == visible.active_build_uid,
                ),
            )
        ).scalar_one_or_none()
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="get_document_raw_file")

    raw_object_key = (build.raw_object_key if build is not None and build.raw_object_key else None) or visible.raw_object_key
    if not raw_object_key:
        raise CustomException(
            status_code=404,
            detail=f"文档原件不存在: doc_uid={doc_uid}",
            custom_code=40404,
        )

    manifest = dict(build.manifest_json or {}) if build is not None else {}
    doc_title = str(visible.doc.title)
    doc_mime_type = str(visible.doc.mime_type or "application/octet-stream")
    if db.in_transaction():
        await db.rollback()
    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        try:
            raw_bytes = await storage.get_object(storage.bucket_raw, raw_object_key)
        except FileNotFoundError as exc:
            raise CustomException(
                status_code=404,
                detail=f"文档原件对象不存在: doc_uid={doc_uid}",
                custom_code=40404,
            ) from exc
    finally:
        if owns_storage:
            await storage.close()

    return {
        "doc_uid": visible.doc_uid,
        "doc_version": int(visible.active_version),
        "build_uid": visible.active_build_uid,
        "active_build_uid": visible.active_build_uid,
        "content": raw_bytes,
        "media_type": manifest.get("mime_type") or doc_mime_type,
        "filename": manifest.get("title") or doc_title or f"{visible.doc_uid}.bin",
    }


async def get_document_dom(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
) -> dict[str, Any]:
    """经共享三重门控查询文档当前生效构建的统一 DOM 目录树（DELETED/ABOLISHED 严格 404/40401）。"""
    visible = await resolve_visible_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
    )
    try:
        tree = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.tenant_id == tenant_id,
                    KbDocTree.kb_id == kb_id,
                    KbDocTree.doc_uid == doc_uid,
                    KbDocTree.build_uid == visible.active_build_uid,
                ),
            )
        ).scalar_one_or_none()
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="get_document_dom")

    if tree is None:
        raise CustomException(
            status_code=404,
            detail=f"文档 DOM 目录树尚未生成: doc_uid={doc_uid}",
            custom_code=40402,
        )
    return {
        "doc_uid": tree.doc_uid,
        "doc_version": int(visible.active_version),
        "build_uid": visible.active_build_uid,
        "active_build_uid": visible.active_build_uid,
        "total_tokens": int(tree.total_tokens),
        "tree": dict(tree.tree_json or {}),
        "warnings": list(tree.warnings_json or []),
    }


async def read_document_docpack(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    entry_name: str | None = None,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """经共享三重门控按 HTTP Range 随机读取文档当前生效构建的 Indexed ZIP64 归档包（DELETED/ABOLISHED 严格 404/40401）。"""
    visible = await resolve_visible_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
    )
    docpack_key = visible.docpack_object_key
    if not docpack_key:
        raise CustomException(
            status_code=404,
            detail=f"文档归档包尚未生成: doc_uid={doc_uid}",
            custom_code=40404,
        )

    if db.in_transaction():
        await db.rollback()
    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        try:
            docpack_index = await DocPackRangeReader.read_index(
                storage,
                storage.bucket_docpack,
                docpack_key,
            )
        except FileNotFoundError as exc:
            raise CustomException(
                status_code=404,
                detail=f"文档归档包对象不存在: doc_uid={doc_uid}",
                custom_code=40404,
            ) from exc

        entries_list = [meta.to_dict() for meta in docpack_index.entries.values()]
        result: dict[str, Any] = {
            "doc_uid": visible.doc_uid,
            "doc_version": int(visible.active_version),
            "build_uid": visible.active_build_uid,
            "active_build_uid": visible.active_build_uid,
            "docpack_object_key": docpack_key,
            "entries": entries_list,
            "entry_name": None,
            "content_type": None,
            "content_encoding": None,
            "size_bytes": None,
            "sha256": None,
            "content": None,
        }
        if entry_name is None:
            return result

        try:
            entry_bytes = await DocPackRangeReader.read_entry(
                storage,
                storage.bucket_docpack,
                docpack_key,
                entry_name,
                index=docpack_index,
            )
        except KeyError as exc:
            raise CustomException(
                status_code=404,
                detail=f"归档包中不存在指定条目: entry={entry_name}",
                custom_code=40405,
            ) from exc
        except FileNotFoundError as exc:
            raise CustomException(
                status_code=404,
                detail=f"文档归档包对象不存在: doc_uid={doc_uid}",
                custom_code=40404,
            ) from exc
        except ValueError as exc:
            raise CustomException(
                status_code=400,
                detail=f"非法的归档条目路径: {exc}",
                custom_code=40031,
            ) from exc
    finally:
        if owns_storage:
            await storage.close()

    meta = docpack_index.get(entry_name)
    default_content_type = "application/json" if entry_name.lower().endswith(".json") else "application/octet-stream"
    resolved_content_type = meta.content_type if meta is not None else default_content_type
    resolved_sha256 = meta.sha256 if meta is not None else hashlib.sha256(entry_bytes).hexdigest()

    decoded_content: Any
    content_encoding: str
    if resolved_content_type.startswith("application/json") or entry_name.lower().endswith(".json"):
        decoded_content = json.loads(entry_bytes.decode("utf-8"))
        content_encoding = "json"
    elif resolved_content_type.startswith("text/") or entry_name.lower().endswith((".html", ".htm", ".txt", ".md", ".svg")):
        decoded_content = entry_bytes.decode("utf-8")
        content_encoding = "utf-8"
    else:
        decoded_content = base64.b64encode(entry_bytes).decode("ascii")
        content_encoding = "base64"

    result.update(
        {
            "entry_name": meta.name if meta is not None else entry_name,
            "content_type": resolved_content_type,
            "content_encoding": content_encoding,
            "size_bytes": len(entry_bytes),
            "sha256": resolved_sha256,
            "content": decoded_content,
        },
    )
    return result


async def list_document_chunks(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    page: int = 1,
    size: int = 20,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """经共享三重门控分页查询文档当前生效构建的检索切块（DELETED/ABOLISHED 严格 404/40401）。"""
    visible = await resolve_visible_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
    )
    effective_build_uid = visible.active_build_uid
    index_store = store or chunk_index_store
    if not index_store.has_build(tenant_id, kb_id, doc_uid, effective_build_uid):
        try:
            chunk_rows = list(
                (
                    await db.execute(
                        select(KbDocChunk)
                        .where(
                            KbDocChunk.tenant_id == tenant_id,
                            KbDocChunk.kb_id == kb_id,
                            KbDocChunk.doc_uid == doc_uid,
                            KbDocChunk.build_uid == effective_build_uid,
                        )
                        .order_by(KbDocChunk.chunk_index.asc()),
                    )
                )
                .scalars()
                .all(),
            )
        except (SQLAlchemyError, OSError) as exc:
            raise_pg_unavailable(exc, stage="list_document_chunks")
        if chunk_rows:
            index_store.hydrate_build_from_rows(
                tenant_id,
                kb_id,
                doc_uid,
                effective_build_uid,
                chunk_rows,
            )

    all_chunks = index_store.list_doc_chunks(
        tenant_id,
        kb_id,
        doc_uid,
        build_uid=effective_build_uid,
    )
    offset, limit = page_size(page, size)
    sliced = [_serialize_chunk(chunk) for chunk in all_chunks[offset : offset + limit]]
    return query_result(records=sliced, now_page=page, total=len(all_chunks))


async def get_document_page_preview(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    page_no: int,
    authorized_kb_ids: frozenset[str] | None = None,
    include_abolished: bool = False,
    allow_historical: bool = False,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    external_renderer: ExternalPngRenderer | None = None,
    enable_cli_renderer: bool = True,
) -> dict[str, Any]:
    """经共享三重门控渲染或读取文档当前生效构建指定页码的预览图（PNG 或离线 SVG）。"""
    if page_no < 1:
        raise CustomException(
            status_code=400,
            detail="page_no 必须大于等于 1",
            custom_code=40002,
        )

    visible = await resolve_visible_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
    )
    doc_title = str(visible.doc.title)
    doc_mime_type = str(visible.doc.mime_type or "application/octet-stream")
    active_version = int(visible.active_version)
    active_build_uid = str(visible.active_build_uid)
    docpack_object_key = visible.docpack_object_key
    raw_object_key = visible.raw_object_key

    # 先完成 PG 目录树/切块摘要只读查询并立即释放只读事务，避免在 RustFS I/O 期间保持 idle in transaction。
    excerpt = ""
    total_pages: int | None = None
    try:
        tree = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.tenant_id == tenant_id,
                    KbDocTree.kb_id == kb_id,
                    KbDocTree.doc_uid == doc_uid,
                    KbDocTree.build_uid == active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        if tree is not None and isinstance(tree.tree_json, dict):
            excerpt, total_pages = extract_page_excerpt_from_tree(tree.tree_json, page_no)

        if not excerpt:
            page_chunks = list(
                (
                    await db.execute(
                        select(KbDocChunk)
                        .where(
                            KbDocChunk.tenant_id == tenant_id,
                            KbDocChunk.kb_id == kb_id,
                            KbDocChunk.doc_uid == doc_uid,
                            KbDocChunk.build_uid == active_build_uid,
                            KbDocChunk.page_no == page_no,
                        )
                        .order_by(KbDocChunk.chunk_index.asc()),
                    )
                )
                .scalars()
                .all(),
            )
            if page_chunks:
                excerpt = "\n".join(str(row.raw_text or row.content_text) for row in page_chunks if (row.raw_text or row.content_text))[:1600]
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="get_document_page_preview")
    if db.in_transaction():
        await db.rollback()

    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    preview_cache_key = build_page_preview_key(
        visible.doc_uid,
        active_version,
        page_no,
        build_uid=active_build_uid,
    )

    cached_png: bytes | None = None
    cached_source = "rustfs_cache"
    try:
        if await storage.exists(storage.bucket_docpack, preview_cache_key):
            try:
                candidate_png = await storage.get_object(storage.bucket_docpack, preview_cache_key)
                if is_valid_png(candidate_png):
                    cached_png = candidate_png
            except FileNotFoundError:
                cached_png = None

        if cached_png is None and docpack_object_key:
            try:
                docpack_index = await DocPackRangeReader.read_index(
                    storage,
                    storage.bucket_docpack,
                    docpack_object_key,
                )
                for candidate_entry in (f"pages/page_{page_no}.png", f"previews/page_{page_no}.png"):
                    if docpack_index.get(candidate_entry) is not None:
                        entry_bytes = await DocPackRangeReader.read_entry(
                            storage,
                            storage.bucket_docpack,
                            docpack_object_key,
                            candidate_entry,
                            index=docpack_index,
                        )
                        if is_valid_png(entry_bytes):
                            cached_png = entry_bytes
                            cached_source = "docpack_cache"
                            break
            except (FileNotFoundError, KeyError, ValueError):
                cached_png = None

        raw_bytes: bytes | None = None
        if cached_png is None and raw_object_key and (doc_mime_type.lower().strip() in {"application/pdf", "image/png"} or external_renderer is not None):
            try:
                raw_bytes = await storage.get_object(storage.bucket_raw, raw_object_key)
            except FileNotFoundError:
                raw_bytes = None

        rendered = await asyncio.to_thread(
            render_page_preview,
            doc_title=doc_title,
            page_no=page_no,
            excerpt=excerpt,
            total_pages=total_pages,
            cached_png=cached_png,
            cached_source=cached_source,
            raw_bytes=raw_bytes,
            mime_type=doc_mime_type,
            enable_cli_renderer=enable_cli_renderer,
            external_renderer=external_renderer,
        )

        if rendered.media_type == "image/png" and rendered.renderer in {"pdftoppm", "pdfium", "external_renderer"}:
            try:
                await storage.put_object(
                    storage.bucket_docpack,
                    preview_cache_key,
                    rendered.content,
                    content_type="image/png",
                )
            except OSError:
                logger.debug(f"缓存页预览 PNG 失败，忽略继续返回: key={preview_cache_key}")
    finally:
        if owns_storage:
            await storage.close()

    return {
        "doc_uid": visible.doc_uid,
        "doc_version": int(visible.active_version),
        "build_uid": visible.active_build_uid,
        "active_build_uid": visible.active_build_uid,
        "content": rendered.content,
        "media_type": rendered.media_type,
        "etag": rendered.etag,
        "renderer": rendered.renderer,
        "page_no": rendered.page_no,
    }


async def list_documents(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: Collection[str],
    all_kbs: bool = False,
    q: str | None = None,
    lifecycle_status: str | None = None,
    ingest_status: str | None = None,
    include_deleted: bool = False,
    page: int = 1,
    size: int = 50,
) -> dict[str, Any]:
    """按租户与授权知识库隔离范围分页列出真实文档，并列返回 active_version、active_build_uid、visible 与 latest_run。"""
    try:
        stmt = select(KbDocument).where(KbDocument.tenant_id == tenant_id)
        if all_kbs:
            if "*" not in authorized_kb_ids:
                stmt = stmt.where(KbDocument.kb_id.in_(list(authorized_kb_ids)))
        else:
            stmt = stmt.where(KbDocument.kb_id == kb_id)

        if not include_deleted:
            stmt = stmt.where(KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value)
        if lifecycle_status and lifecycle_status.strip():
            stmt = stmt.where(KbDocument.lifecycle_status == lifecycle_status.strip().upper())

        all_docs = list((await db.execute(stmt.order_by(KbDocument.id.desc()))).scalars().all())
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="list_documents")

    if q and q.strip():
        keyword = q.strip().lower()
        all_docs = [doc for doc in all_docs if keyword in doc.title.lower() or (doc.std_series_key and keyword in doc.std_series_key.lower())]

    ingest_status_filter = ingest_status.strip().upper() if ingest_status and ingest_status.strip() else None
    if ingest_status_filter and all_docs:
        try:
            all_doc_uids = [doc.doc_uid for doc in all_docs]
            all_kb_ids = sorted({doc.kb_id for doc in all_docs})
            filter_gen_by_kb: dict[str, int] = {}
            for target_kb in all_kb_ids:
                filter_gen_by_kb[target_kb] = await resolve_active_generation(db, tenant_id=tenant_id, kb_id=target_kb)
            filter_ptrs = list(
                (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.doc_uid.in_(all_doc_uids),
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            filter_ptr_by_doc: dict[str, KbActivePointer] = {}
            filter_docs_with_ptr: set[str] = set()
            for ptr_row in filter_ptrs:
                filter_docs_with_ptr.add(ptr_row.doc_uid)
                if int(ptr_row.generation) == filter_gen_by_kb.get(ptr_row.kb_id, 1):
                    filter_ptr_by_doc[ptr_row.doc_uid] = ptr_row
            filter_latest_run_by_doc: dict[str, KbIngestRun] = {}
            for run in (
                (
                    await db.execute(
                        select(KbIngestRun).where(KbIngestRun.tenant_id == tenant_id, KbIngestRun.doc_uid.in_(all_doc_uids)).order_by(KbIngestRun.id.desc()),
                    )
                )
                .scalars()
                .all()
            ):
                if run.doc_uid not in filter_latest_run_by_doc:
                    filter_latest_run_by_doc[run.doc_uid] = run
        except (SQLAlchemyError, OSError) as exc:
            raise_pg_unavailable(exc, stage="list_documents")

        filtered_docs: list[KbDocument] = []
        for doc in all_docs:
            ptr_match = filter_ptr_by_doc.get(doc.doc_uid)
            if doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
                derived_active_ver = 0
            elif ptr_match is not None and ptr_match.active_build_uid:
                derived_active_ver = int(ptr_match.active_doc_version or doc.active_version or 0)
            elif doc.doc_uid not in filter_docs_with_ptr and filter_gen_by_kb.get(doc.kb_id, 1) == 1 and doc.active_build_uid:
                derived_active_ver = int(doc.active_version or 0)
            else:
                derived_active_ver = 0
            latest_run = filter_latest_run_by_doc.get(doc.doc_uid)
            derived_status = derive_document_ingest_status(latest_run, active_version=derived_active_ver) if latest_run is not None else str(doc.ingest_status)
            if derived_status.upper() == ingest_status_filter:
                filtered_docs.append(doc)
        all_docs = filtered_docs

    total = len(all_docs)
    offset = (max(1, page) - 1) * max(1, size)
    page_docs = all_docs[offset : offset + size]
    if not page_docs:
        return {"records": [], "now_page": page, "total": total}

    doc_uids = [doc.doc_uid for doc in page_docs]
    kb_ids_in_page = sorted({doc.kb_id for doc in page_docs})
    active_gen_by_kb: dict[str, int] = {}
    for target_kb in kb_ids_in_page:
        active_gen_by_kb[target_kb] = await resolve_active_generation(db, tenant_id=tenant_id, kb_id=target_kb)

    try:
        ptr_rows = list(
            (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.doc_uid.in_(doc_uids),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        pointers_by_doc: dict[str, KbActivePointer] = {}
        docs_with_any_pointer: set[str] = set()
        for ptr_row in ptr_rows:
            docs_with_any_pointer.add(ptr_row.doc_uid)
            if int(ptr_row.generation) == active_gen_by_kb.get(ptr_row.kb_id, 1):
                pointers_by_doc[ptr_row.doc_uid] = ptr_row

        resolved_active_build_by_doc: dict[str, str] = {}
        resolved_active_version_by_doc: dict[str, int] = {}
        for doc in page_docs:
            ptr_match = pointers_by_doc.get(doc.doc_uid)
            if doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
                resolved_active_version_by_doc[doc.doc_uid] = 0
                continue
            if ptr_match is not None and ptr_match.active_build_uid:
                resolved_active_build_by_doc[doc.doc_uid] = str(ptr_match.active_build_uid)
                resolved_active_version_by_doc[doc.doc_uid] = int(ptr_match.active_doc_version or doc.active_version or 0)
            elif doc.doc_uid not in docs_with_any_pointer and active_gen_by_kb.get(doc.kb_id, 1) == 1 and doc.active_build_uid:
                resolved_active_build_by_doc[doc.doc_uid] = str(doc.active_build_uid)
                resolved_active_version_by_doc[doc.doc_uid] = int(doc.active_version or 0)
            else:
                resolved_active_version_by_doc[doc.doc_uid] = 0

        active_build_uids = sorted(set(resolved_active_build_by_doc.values()))
        builds_by_uid: dict[str, KbDocBuild] = {}
        trees_by_build: dict[str, KbDocTree] = {}
        table_counts_by_build: dict[str, int] = {}
        chunk_tags_by_build: dict[str, list[str]] = {}
        max_page_by_build: dict[str, int] = {}

        if active_build_uids:
            for b in (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid.in_(active_build_uids)))).scalars().all():
                builds_by_uid[b.build_uid] = b
            for t in (await db.execute(select(KbDocTree).where(KbDocTree.build_uid.in_(active_build_uids)))).scalars().all():
                trees_by_build[t.build_uid] = t
            for tbl in (await db.execute(select(KbTableMeta).where(KbTableMeta.build_uid.in_(active_build_uids)))).scalars().all():
                table_counts_by_build[tbl.build_uid] = table_counts_by_build.get(tbl.build_uid, 0) + 1
            chunk_rows = (
                await db.execute(
                    select(KbDocChunk.build_uid, KbDocChunk.page_no, KbDocChunk.tags_json).where(
                        KbDocChunk.build_uid.in_(active_build_uids),
                    ),
                )
            ).all()
            for b_uid, pg_no, t_json in chunk_rows:
                max_page_by_build[b_uid] = max(max_page_by_build.get(b_uid, 1), int(pg_no or 1))
                if isinstance(t_json, list):
                    existing_tags = chunk_tags_by_build.setdefault(b_uid, [])
                    for raw_t in t_json:
                        label = str(raw_t).split(":", 1)[-1].strip()
                        if label and label not in existing_tags and len(existing_tags) < 12:
                            existing_tags.append(label)

        latest_run_by_doc: dict[str, KbIngestRun] = {}
        for run in (
            (
                await db.execute(
                    select(KbIngestRun).where(KbIngestRun.tenant_id == tenant_id, KbIngestRun.doc_uid.in_(doc_uids)).order_by(KbIngestRun.id.desc()),
                )
            )
            .scalars()
            .all()
        ):
            if run.doc_uid not in latest_run_by_doc:
                latest_run_by_doc[run.doc_uid] = run

        amends_by_dst: dict[str, str] = {}
        for ref in (
            (
                await db.execute(
                    select(KbDocReference).where(
                        KbDocReference.tenant_id == tenant_id,
                        KbDocReference.dst_doc_uid.in_(doc_uids),
                        KbDocReference.rel_type == DocRelationType.AMENDS.value,
                        KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    ),
                )
            )
            .scalars()
            .all()
        ):
            if ref.dst_doc_uid and ref.dst_doc_uid not in amends_by_dst:
                amends_by_dst[ref.dst_doc_uid] = f"含局部修订（{ref.dst_clause or '关联修订单'}）"
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="list_documents")

    records: list[dict[str, Any]] = []
    for doc in page_docs:
        active_build_uid = resolved_active_build_by_doc.get(doc.doc_uid)
        active_version = resolved_active_version_by_doc.get(doc.doc_uid, 0)
        build = builds_by_uid.get(active_build_uid or "")
        tree = trees_by_build.get(active_build_uid or "")
        latest_run = latest_run_by_doc.get(doc.doc_uid)
        manifest = dict(build.manifest_json or {}) if build is not None else {}
        checkpoint = dict(latest_run.checkpoint_json or {}) if latest_run is not None else {}

        page_count = max_page_by_build.get(active_build_uid or "", 1)
        if tree is not None and isinstance(tree.tree_json, dict):
            probes = tree.tree_json.get("page_probes")
            if isinstance(probes, list) and len(probes) > page_count:
                page_count = len(probes)

        manifest_tags = [str(t).split(":", 1)[-1].strip() for t in (manifest.get("caller_tags") or checkpoint.get("caller_tags") or []) if str(t).strip()]
        merged_tags = list(dict.fromkeys([*manifest_tags, *chunk_tags_by_build.get(active_build_uid or "", [])]))
        directory_id = str(manifest.get("directory_id") or checkpoint.get("directory_id") or "")
        updated_ts = doc.update_time or doc.create_time or shanghai_now()

        resolved_ingest_status = derive_document_ingest_status(latest_run, active_version=active_version) if latest_run is not None else str(doc.ingest_status)
        run_status = str(latest_run.run_status) if latest_run is not None else None
        current_stage = str(latest_run.current_stage) if latest_run is not None else None
        if latest_run is not None:
            ingest_progress = _compute_ingest_run_progress(
                str(latest_run.run_status),
                str(latest_run.current_stage),
                checkpoint,
            )
        elif resolved_ingest_status in {
            DocumentIngestStatus.COMPLETED.value,
            DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value,
        }:
            ingest_progress = 100
        elif resolved_ingest_status == DocumentIngestStatus.QUEUED.value:
            ingest_progress = 10
        elif resolved_ingest_status == DocumentIngestStatus.PROCESSING.value:
            ingest_progress = 45
        else:
            ingest_progress = 0

        warnings_list: list[Any] = []
        if tree is not None and isinstance(tree.warnings_json, list):
            warnings_list = tree.warnings_json
        elif latest_run is not None and isinstance(latest_run.warnings_json, list) and latest_run.warnings_json:
            warnings_list = latest_run.warnings_json
        elif isinstance(checkpoint.get("precheck_warnings"), list):
            warnings_list = checkpoint["precheck_warnings"]

        visible = is_document_currently_visible(
            doc,
            pointer=pointers_by_doc.get(doc.doc_uid),
            has_any_pointer=doc.doc_uid in docs_with_any_pointer,
            active_generation=active_gen_by_kb.get(doc.kb_id, 1),
        )
        latest_run_summary = _serialize_latest_run(
            latest_run,
            doc_ingest_status=resolved_ingest_status,
            lifecycle_status=str(doc.lifecycle_status),
        )
        resolved_docpack_key = (build.docpack_object_key if build is not None and build.docpack_object_key else None) or doc.docpack_object_key

        records.append(
            {
                "doc_uid": doc.doc_uid,
                "kb_id": doc.kb_id,
                "title": doc.title,
                "mime_type": doc.mime_type,
                "std_series_key": doc.std_series_key,
                "std_year": int(doc.std_year) if doc.std_year is not None else None,
                "active_version": active_version,
                "active_build_uid": active_build_uid,
                "visible": visible,
                "latest_version": int(doc.latest_version),
                "lifecycle_status": doc.lifecycle_status,
                "ingest_status": resolved_ingest_status,
                "chunk_count": int(build.chunk_count) if build is not None else 0,
                "table_count": int(table_counts_by_build.get(active_build_uid or "", 0)),
                "page_count": max(1, page_count),
                "total_tokens": int(tree.total_tokens) if tree is not None else 0,
                "tags": merged_tags,
                "directory_id": directory_id,
                "run_uid": latest_run.run_uid if latest_run is not None else None,
                "run_status": run_status,
                "current_stage": current_stage,
                "ingest_progress": ingest_progress,
                "error_code": latest_run.error_code if latest_run is not None else None,
                "error_detail": latest_run.error_detail if latest_run is not None else None,
                "warnings_count": len(warnings_list),
                "retryable": _is_ingest_run_retryable(run_status, resolved_ingest_status, doc.lifecycle_status),
                "latest_run": latest_run_summary,
                "amendment_note": amends_by_dst.get(doc.doc_uid),
                "docpack_object_key": resolved_docpack_key,
                "updated_at": updated_ts.isoformat(),
            },
        )
    return {"records": records, "now_page": page, "total": total}


__all__ = [
    "build_page_preview_key",
    "get_document_detail",
    "get_document_dom",
    "get_document_page_preview",
    "get_document_raw_file",
    "list_document_chunks",
    "list_documents",
    "read_document_docpack",
]
