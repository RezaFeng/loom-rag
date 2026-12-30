# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : document_service.py
"""文档提交受理、重解析、协作取消、逻辑删除编排、任务查询与孤儿对象对账服务（零直接写库）。"""

import asyncio
import base64
import binascii
import contextlib
import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    BuildStatus,
    DocReferenceStatus,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    LineageRelType,
)
from app.db import session as db_session
from app.db.redis_client import get_redis_pool
from app.documents.precheck import precheck_upload, precheck_upload_file
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore
from app.integrations.vision_spi import VisionProviderRegistry
from app.models.document import (
    KbActivePointer,
    KbDocBuild,
    KbDocTree,
    KbDocument,
    KbDocVersion,
    KbIngestRun,
    KbIngestSubmission,
)
from app.models.lineage import KbDocReference
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.models.taxonomy import KbTableMeta
from app.services.documents.raw_objects import (
    abandon_raw_write,
    commit_raw_reference_in_tx,
    due_raw_reclaims,
    raw_reclaim_available,
    reclaim_raw_object,
    register_raw_write,
)
from app.services.documents.transitions import delete_or_abolish_document
from app.services.ingestion.admission import consume_bulk_admission_in_tx, reserve_bulk_admission
from app.services.ingestion.transitions import (
    accept_submission,
    cancel_or_supersede_run,
    derive_document_ingest_status,
)
from app.services.publication.delivery import dispatch_single_outbox_event
from app.services.publication.tables import delete_structured_tables_for_document
from app.services.releases import ensure_default_binding
from app.services.vocabulary import (
    delete_canonical_tag_row,
    list_canonical_tag_rows,
    update_canonical_tag_row,
)
from app.utils.uuid_tools import generate_uuid7

_OUTBOX_REDACTED_PLACEHOLDER = "***REDACTED***"
_OUTBOX_REDACTED_KEYS: frozenset[str] = frozenset(
    {
        "webhook_secret",
        "secret",
        "authorization",
        "token",
        "api_key",
        "password",
        "passwd",
        "access_key",
        "secret_key",
        "signing_key",
        "signature",
        "bearer",
    },
)


def _redact_sensitive_payload(value: Any) -> Any:
    """递归脱敏发件箱载荷中的密钥、令牌与口令等敏感字段。"""
    if isinstance(value, dict):
        sanitized: dict[str, Any] = {}
        for key, item in value.items():
            if str(key).strip().lower() in _OUTBOX_REDACTED_KEYS:
                sanitized[key] = _OUTBOX_REDACTED_PLACEHOLDER
            else:
                sanitized[key] = _redact_sensitive_payload(item)
        return sanitized
    if isinstance(value, list):
        return [_redact_sensitive_payload(item) for item in value]
    return value


def _resolve_raw_bytes(
    *,
    content: str | None = None,
    content_base64: str | None = None,
    raw_bytes: bytes | None = None,
) -> bytes:
    """将请求传入的原始字节、Base64 字符串或 UTF-8 文本规范化为字节流。"""
    if raw_bytes is not None:
        if not raw_bytes:
            raise CustomException(
                status_code=400,
                detail="上传文档内容不能为空",
                custom_code=40001,
            )
        return raw_bytes
    if content_base64 is not None:
        compact = "".join(content_base64.split())
        if not compact:
            raise CustomException(
                status_code=400,
                detail="content_base64 不能为空白字符串",
                custom_code=40001,
            )
        try:
            decoded = base64.b64decode(compact, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise CustomException(
                status_code=400,
                detail="content_base64 不是合法的 Base64 编码",
                custom_code=40001,
            ) from exc
        if not decoded:
            raise CustomException(
                status_code=400,
                detail="content_base64 解码后的内容不能为空",
                custom_code=40001,
            )
        return decoded
    if content is not None:
        encoded = content.encode("utf-8")
        if not encoded:
            raise CustomException(
                status_code=400,
                detail="上传文档内容不能为空",
                custom_code=40001,
            )
        return encoded
    raise CustomException(
        status_code=400,
        detail="content 与 content_base64 至少需提供一项",
        custom_code=40001,
    )


def _resolve_storage_client(
    storage_client: RustFSClient | None,
    settings: BaseConfig,
) -> RustFSClient:
    """返回已注入的对象存储客户端，未注入时按应用配置构造默认客户端。"""
    if storage_client is not None:
        return storage_client
    return RustFSClient.from_settings(settings)


def _compute_ingest_run_progress(
    run_status: str,
    current_stage: str,
    checkpoint: dict[str, Any] | None = None,
) -> int:
    """根据入库执行状态、阶段与窗口检查点计算确定性进度百分比（0–100）。"""
    if run_status == IngestRunStatus.SUCCEEDED.value:
        return 100
    if run_status in {IngestRunStatus.FAILED.value, IngestRunStatus.CANCELLED.value}:
        return 0
    if run_status == IngestRunStatus.QUEUED.value or current_stage == "queued":
        return 10
    if current_stage == "loading_source":
        return 25
    if current_stage == "executing_pipeline":
        cp = checkpoint if isinstance(checkpoint, dict) else {}
        win_cps = cp.get("window_checkpoints")
        if isinstance(win_cps, list) and win_cps:
            return min(85, 35 + len(win_cps) * 10)
        return 45
    if current_stage == "persisting_bundle":
        return 90
    if current_stage == "completed":
        return 100
    return 50


def _is_ingest_run_retryable(
    run_status: str | None,
    doc_ingest_status: str | None,
    doc_lifecycle_status: str | None,
) -> bool:
    """判断当前文档/执行记录是否处于允许人工或系统重试的状态。"""
    if doc_lifecycle_status == DocumentLifecycleStatus.DELETED.value:
        return False
    if doc_ingest_status == DocumentIngestStatus.POISONED.value:
        return False
    return run_status in {IngestRunStatus.FAILED.value, IngestRunStatus.CANCELLED.value} or doc_ingest_status == DocumentIngestStatus.FAILED.value


def _build_submission_request_digest(
    *,
    tenant_id: str,
    kb_id: str,
    raw_sha256: str,
    mode: str,
    target_doc_uid: str | None,
    expected_version: int | None,
    client_doc_id: str | None,
    title: str,
    mime_type: str,
    directory_id: str | None,
    vision_policy: str,
    effective_date: date | None,
    caller_tags: list[str] | None,
    force_reparse: bool,
    batch_uid: UUID | None,
) -> str:
    """构造规范化入库提交请求摘要（用于 Idempotency-Key 同键异摘要 409/40930 冲突校验）。"""
    canonical = {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "raw_sha256": raw_sha256,
        "mode": mode,
        "target_doc_uid": target_doc_uid or "",
        "expected_version": expected_version,
        "client_doc_id": client_doc_id or "",
        "title": title,
        "mime_type": mime_type,
        "directory_id": directory_id or "",
        "vision_policy": vision_policy,
        "effective_date": effective_date.isoformat() if effective_date is not None else "",
        "caller_tags": sorted({str(tag).strip() for tag in (caller_tags or []) if str(tag).strip()}),
        "force_reparse": bool(force_reparse),
    }
    if batch_uid is not None:
        canonical["batch_uid"] = str(batch_uid)
    encoded = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


async def _build_replay_receipt(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    submission_key: str,
    doc_uid: str,
    doc_version: int,
    run_uid: str,
    precheck_warnings: list[dict[str, Any]],
) -> dict[str, Any]:
    """根据既有提交记录构造幂等重放响应体，不产生任何新任务或新发件箱事件。"""
    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one_or_none()
    run = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one_or_none()

    run_status = str(run.run_status) if run is not None else IngestRunStatus.QUEUED.value
    run_build_uid = run.build_uid if run is not None else None
    release_code = run.release_code if run is not None else ""
    binding_row = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    active_gen = int(binding_row.active_generation) if binding_row is not None else 1
    active_ptr = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
                KbActivePointer.generation == active_gen,
            ),
        )
    ).scalar_one_or_none()
    if active_ptr is not None and active_ptr.active_build_uid:
        active_version = int(active_ptr.active_doc_version or 0)
    elif doc is not None and active_gen == 1:
        active_version = int(doc.active_version or 0)
    else:
        active_version = 0
    lifecycle_status = doc.lifecycle_status if doc is not None else DocumentLifecycleStatus.DRAFT.value
    ingest_status = (
        derive_document_ingest_status(run, active_version=active_version)
        if run is not None
        else (doc.ingest_status if doc is not None else DocumentIngestStatus.QUEUED.value)
    )
    chunk_count = 0
    warnings = list(precheck_warnings)
    http_status = 202

    if run_status == IngestRunStatus.SUCCEEDED.value and run_build_uid is not None:
        http_status = 200
        build_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == run_build_uid))).scalar_one_or_none()
        if build_row is not None:
            chunk_count = int(build_row.chunk_count or 0)
        tree_row = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.doc_uid == doc_uid,
                    KbDocTree.build_uid == run_build_uid,
                ),
            )
        ).scalar_one_or_none()
        if tree_row is not None and isinstance(tree_row.warnings_json, list):
            warnings = list(tree_row.warnings_json)

    return {
        "http_status": http_status,
        "submission_key": submission_key,
        "doc_uid": doc_uid,
        "run_uid": run_uid,
        "build_uid": run_build_uid,
        "release_code": release_code,
        "doc_version": int(doc_version),
        "active_version": active_version,
        "lifecycle_status": lifecycle_status,
        "ingest_status": ingest_status,
        "chunk_count": chunk_count,
        "warnings": warnings,
        "idempotent_hit": True,
    }


async def submit_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    content: str | None = None,
    content_base64: str | None = None,
    raw_bytes: bytes | None = None,
    raw_file_path: Path | None = None,
    raw_byte_size: int | None = None,
    raw_sha256: str | None = None,
    batch_uid: UUID | None = None,
    mime_type: str = "text/markdown",
    client_doc_id: str | None = None,
    mode: Literal["auto", "create", "replace"] = "auto",
    target_doc_uid: str | None = None,
    expected_version: int | None = None,
    submission_key: str | None = None,
    effective_date: date | None = None,
    vision_policy: str = "strict",
    caller_tags: list[str] | None = None,
    directory_id: str | None = None,
    force_reparse: bool = False,
    existing_doc_uid: str | None = None,
    wait_timeout_ms: int = 0,
    actor: str = "system",
    trace_id: str | None = None,
    settings: BaseConfig | None = None,
    storage_client: RustFSClient | None = None,
    vision_registry: VisionProviderRegistry | None = None,
) -> dict[str, Any]:
    """执行文档同步预检、原件持久化（事务外）、PR04 原子受理（Outbox）与可选只读观察等待。"""
    cfg = settings or get_config()
    storage = _resolve_storage_client(storage_client, cfg)

    resolved_target_doc_uid = (target_doc_uid or existing_doc_uid or "").strip() or None
    effective_mode: Literal["auto", "create", "replace"] = mode
    if effective_mode == "auto" and resolved_target_doc_uid is not None:
        effective_mode = "replace"

    if effective_mode == "create" and (resolved_target_doc_uid is not None or expected_version is not None):
        raise CustomException(
            status_code=400,
            detail="mode=create 新增模式下禁止指定 target_doc_uid 或 expected_version",
            custom_code=40011,
        )
    if effective_mode == "replace" and resolved_target_doc_uid is None and not client_doc_id:
        raise CustomException(
            status_code=400,
            detail="mode=replace 换版模式必须提供 target_doc_uid 或 client_doc_id",
            custom_code=40012,
        )

    effective_vision_providers: list[str] = list(cfg.KB_VISION_PROVIDERS)
    if vision_registry is not None and vision_registry.is_available():
        for kind in vision_registry.list_kinds():
            if kind.value not in effective_vision_providers:
                effective_vision_providers.append(kind.value)

    resolved_raw_bytes: bytes | None = None
    if raw_file_path is not None:
        if raw_byte_size is not None:
            resolved_byte_size = int(raw_byte_size)
        else:
            resolved_byte_size = await asyncio.to_thread(lambda: int(raw_file_path.stat().st_size))
        if raw_sha256:
            doc_sha256 = raw_sha256.strip().lower()
        else:

            def _hash_file() -> str:
                hasher = hashlib.sha256()
                with raw_file_path.open("rb") as handle:
                    while True:
                        chunk = handle.read(1024 * 1024)
                        if not chunk:
                            break
                        hasher.update(chunk)
                return hasher.hexdigest()

            doc_sha256 = await asyncio.to_thread(_hash_file)
        precheck_warnings = await asyncio.to_thread(
            precheck_upload_file,
            raw_file_path,
            byte_size=resolved_byte_size,
            mime_type=mime_type,
            max_upload_bytes=int(cfg.KB_MAX_UPLOAD_BYTES),
            vision_providers=effective_vision_providers,
            vision_policy=vision_policy,
            filename=title,
        )
    else:
        resolved_raw_bytes = _resolve_raw_bytes(
            content=content,
            content_base64=content_base64,
            raw_bytes=raw_bytes,
        )
        resolved_byte_size = len(resolved_raw_bytes)
        if raw_bytes is None and resolved_byte_size > int(cfg.KB_MAX_INLINE_JSON_BYTES):
            raise CustomException(
                status_code=413,
                detail=f"内联文档大小 {resolved_byte_size} 字节超过上限 {int(cfg.KB_MAX_INLINE_JSON_BYTES)} 字节，请改用 multipart 流式上传",
                custom_code=41301,
            )
        precheck_warnings = await asyncio.to_thread(
            precheck_upload,
            raw_bytes=resolved_raw_bytes,
            mime_type=mime_type,
            max_upload_bytes=int(cfg.KB_MAX_UPLOAD_BYTES),
            vision_providers=effective_vision_providers,
            vision_policy=vision_policy,
            filename=title,
        )
        doc_sha256 = hashlib.sha256(resolved_raw_bytes).hexdigest()

    cleaned_submission_key = (submission_key or "").strip() or None
    effective_submission_key = cleaned_submission_key or f"srv-{generate_uuid7()}"
    request_digest = _build_submission_request_digest(
        tenant_id=tenant_id,
        kb_id=kb_id,
        raw_sha256=doc_sha256,
        mode=effective_mode,
        target_doc_uid=resolved_target_doc_uid,
        expected_version=expected_version,
        client_doc_id=client_doc_id,
        title=title,
        mime_type=mime_type,
        directory_id=directory_id,
        vision_policy=vision_policy,
        effective_date=effective_date,
        caller_tags=caller_tags,
        force_reparse=force_reparse,
        batch_uid=batch_uid,
    )

    # 显式传入 Idempotency-Key 时在写 RustFS 之前先做单次 (tenant_id, submission_key) 幂等与跨库冲突核验
    if cleaned_submission_key is not None:
        matched_subs = list(
            (
                await db.execute(
                    select(KbIngestSubmission).where(
                        KbIngestSubmission.tenant_id == tenant_id,
                        KbIngestSubmission.submission_key == cleaned_submission_key,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        existing_sub = next((sub for sub in matched_subs if str(sub.kb_id) == kb_id), None)
        if existing_sub is None:
            if any(str(sub.kb_id) != kb_id for sub in matched_subs):
                raise CustomException(
                    status_code=409,
                    detail=f"提交幂等键跨知识库复用冲突: submission_key={cleaned_submission_key}",
                    custom_code=40930,
                )
        else:
            if existing_sub.request_digest != request_digest:
                raise CustomException(
                    status_code=409,
                    detail=f"提交幂等键冲突（同键异摘要）: submission_key={cleaned_submission_key}",
                    custom_code=40930,
                )
            return await _build_replay_receipt(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                submission_key=existing_sub.submission_key,
                doc_uid=existing_sub.doc_uid,
                doc_version=int(existing_sub.doc_version),
                run_uid=existing_sub.run_uid,
                precheck_warnings=precheck_warnings,
            )

    # 跨库/越权替换校验：严禁跨 KB 修改目标文档
    existing_doc: KbDocument | None = None
    if resolved_target_doc_uid is not None:
        existing_doc = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == resolved_target_doc_uid,
                ),
            )
        ).scalar_one_or_none()
        if existing_doc is None:
            foreign_doc = (
                await db.execute(
                    select(KbDocument.tenant_id, KbDocument.kb_id).where(KbDocument.doc_uid == resolved_target_doc_uid).limit(1),
                )
            ).one_or_none()
            if foreign_doc is not None:
                raise CustomException(
                    status_code=403,
                    detail=f"目标文档不属于当前授权知识库，拒绝跨库替换: target_doc_uid={resolved_target_doc_uid}",
                    custom_code=40301,
                )
            raise CustomException(
                status_code=404,
                detail=f"待替换目标文档不存在: target_doc_uid={resolved_target_doc_uid}",
                custom_code=40401,
            )
    elif client_doc_id:
        existing_doc = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.client_doc_id == client_doc_id,
                ),
            )
        ).scalar_one_or_none()

    if effective_mode == "create" and existing_doc is not None:
        raise CustomException(
            status_code=409,
            detail=f"新增模式下业务文档标识已存在: client_doc_id={client_doc_id}",
            custom_code=40913,
        )
    if effective_mode == "replace":
        if existing_doc is None:
            raise CustomException(
                status_code=404,
                detail=f"待替换目标文档不存在: client_doc_id={client_doc_id or ''}",
                custom_code=40401,
            )
        if existing_doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
            raise CustomException(
                status_code=409,
                detail=f"已删除文档禁止换版: doc_uid={existing_doc.doc_uid}",
                custom_code=40911,
            )
    if existing_doc is not None and expected_version is not None and int(existing_doc.latest_version) != int(expected_version):
        raise CustomException(
            status_code=409,
            detail=(
                f"文档换版期望版本冲突: doc_uid={existing_doc.doc_uid}, expected_version={expected_version}, actual_version={int(existing_doc.latest_version)}"
            ),
            custom_code=40914,
        )

    binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()

    # auto 模式下且未显式强制换版/重解析时，保留同 client_doc_id + 同内容摘要的幂等短路
    latest_run = None
    if (
        effective_mode == "auto"
        and cleaned_submission_key is None
        and binding is not None
        and not force_reparse
        and existing_doc is not None
        and existing_doc.doc_sha256 == doc_sha256
        and existing_doc.lifecycle_status != DocumentLifecycleStatus.DELETED.value
    ):
        latest_run = (
            await db.execute(
                select(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.doc_uid == existing_doc.doc_uid,
                    KbIngestRun.doc_version == existing_doc.latest_version,
                    KbIngestRun.generation == binding.active_generation,
                    KbIngestRun.release_code == binding.active_release_code,
                )
                .order_by(KbIngestRun.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()
    if existing_doc is not None and latest_run is not None and latest_run.run_status in (IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value):
        return {
            "http_status": 202,
            "submission_key": effective_submission_key,
            "doc_uid": existing_doc.doc_uid,
            "run_uid": latest_run.run_uid,
            "build_uid": latest_run.build_uid,
            "release_code": latest_run.release_code,
            "doc_version": latest_run.doc_version,
            "active_version": existing_doc.active_version,
            "lifecycle_status": existing_doc.lifecycle_status,
            "ingest_status": existing_doc.ingest_status,
            "chunk_count": 0,
            "warnings": precheck_warnings,
            "idempotent_hit": True,
        }
    effective_active_build_uid: str | None = None
    if existing_doc is not None and latest_run is not None:
        ptr_build_uid = (
            await db.execute(
                select(KbActivePointer.active_build_uid)
                .where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid == existing_doc.doc_uid,
                    KbActivePointer.generation == latest_run.generation,
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        effective_active_build_uid = str(ptr_build_uid) if ptr_build_uid else existing_doc.active_build_uid

    if (
        existing_doc is not None
        and latest_run is not None
        and existing_doc.active_version == latest_run.doc_version
        and effective_active_build_uid is not None
        and effective_active_build_uid == latest_run.build_uid
    ):
        latest_build = (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.build_uid == effective_active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        latest_tree = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.doc_uid == existing_doc.doc_uid,
                    KbDocTree.build_uid == effective_active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        return {
            "http_status": 200,
            "submission_key": effective_submission_key,
            "doc_uid": existing_doc.doc_uid,
            "run_uid": latest_run.run_uid,
            "build_uid": effective_active_build_uid,
            "release_code": latest_run.release_code,
            "doc_version": int(existing_doc.latest_version),
            "active_version": int(existing_doc.active_version),
            "lifecycle_status": existing_doc.lifecycle_status,
            "ingest_status": (
                DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value if latest_run.outcome == "DEGRADED" else DocumentIngestStatus.COMPLETED.value
            ),
            "chunk_count": int(latest_build.chunk_count) if latest_build is not None else 0,
            "warnings": list(latest_tree.warnings_json or []) if latest_tree is not None else [],
            "idempotent_hit": True,
        }

    # 在开启 PG 短事务之前提取标量快照并结束前置只读会话，严禁跨远端存储 I/O 持有数据库事务锁
    binding_release_code = str(binding.active_release_code) if binding is not None else None
    binding_generation = int(binding.active_generation) if binding is not None else None
    doc_active_version = int(existing_doc.active_version) if existing_doc is not None else 0
    doc_lifecycle_status = str(existing_doc.lifecycle_status) if existing_doc is not None else DocumentLifecycleStatus.DRAFT.value
    if db.in_transaction():
        await db.rollback()

    async with reserve_bulk_admission(db, tenant_id=tenant_id, batch_uid=batch_uid, byte_size=resolved_byte_size, settings=cfg) as admission_uid:
        write = await register_raw_write(db, RustFSClient.build_raw_key(doc_sha256), lease_seconds=cfg.KB_RAW_OBJECT_LEASE_GRACE_SECONDS)
        raw_object_key = write.object_key
        storage_settled = True
        try:
            if not await storage.exists(storage.bucket_raw, raw_object_key):
                storage_settled = False
                if raw_file_path is not None:
                    await storage.put_file(storage.bucket_raw, raw_object_key, raw_file_path, content_type=mime_type)
                else:
                    if resolved_raw_bytes is None:
                        raise RuntimeError("resolved_raw_bytes 不能为空")
                    await storage.put_object(storage.bucket_raw, raw_object_key, resolved_raw_bytes, content_type=mime_type)
                storage_settled = True

            if binding_release_code is None or binding_generation is None:
                ensured_binding, _release = await ensure_default_binding(db, tenant_id, kb_id)
                binding_release_code = str(ensured_binding.active_release_code)
                binding_generation = int(ensured_binding.active_generation)

            if db.in_transaction():
                await db.rollback()
            async with db.begin():
                await consume_bulk_admission_in_tx(db, admission_uid)
                await commit_raw_reference_in_tx(db, write)
                accept_res = await accept_submission(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    submission_key=effective_submission_key,
                    request_digest=request_digest,
                    title=title,
                    mime_type=mime_type,
                    raw_sha256=doc_sha256,
                    raw_object_key=raw_object_key,
                    release_code=binding_release_code,
                    generation=binding_generation,
                    byte_size=resolved_byte_size,
                    batch_uid=str(batch_uid) if batch_uid else None,
                    intent="reparse" if force_reparse else effective_mode,
                    client_doc_id=client_doc_id,
                    doc_uid=resolved_target_doc_uid,
                    expected_version=expected_version,
                    forbid_existing=(effective_mode == "create"),
                    require_existing=(effective_mode == "replace"),
                    directory_uid=directory_id,
                    effective_date=effective_date,
                    caller_tags=list(caller_tags or []),
                    checkpoint_json={
                        "wait_timeout_ms": wait_timeout_ms,
                        "vision_policy": vision_policy,
                        "caller_tags": list(caller_tags or []),
                        "directory_id": directory_id or "",
                        "precheck_warnings": precheck_warnings,
                    },
                    actor=actor,
                    trace_id=trace_id,
                    auto_commit=False,
                )
        except BaseException:
            await db.rollback()
            try:
                await abandon_raw_write(db, write, grace_seconds=cfg.KB_RAW_OBJECT_LEASE_GRACE_SECONDS, storage_settled=storage_settled)
            except Exception:  # noqa: BLE001
                logger.exception("原件回收意图登记失败，等待已登记写入到期: key={}", raw_object_key)
            raise

    accept_data = accept_res.data
    if accept_data is None:
        raise RuntimeError("accept_submission 未返回有效受理结果")

    if accept_data.idempotent_replay:
        return await _build_replay_receipt(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            submission_key=accept_data.submission_key,
            doc_uid=accept_data.doc_uid,
            doc_version=accept_data.doc_version,
            run_uid=accept_data.run_uid,
            precheck_warnings=precheck_warnings,
        )

    run_uid = accept_data.run_uid
    receipt: dict[str, Any] = {
        "http_status": 202,
        "submission_key": accept_data.submission_key,
        "doc_uid": accept_data.doc_uid,
        "run_uid": run_uid,
        "build_uid": accept_data.build_uid,
        "release_code": binding_release_code,
        "doc_version": accept_data.doc_version,
        "active_version": doc_active_version,
        "lifecycle_status": doc_lifecycle_status,
        "ingest_status": DocumentIngestStatus.QUEUED.value,
        "chunk_count": 0,
        "warnings": precheck_warnings,
        "idempotent_hit": False,
    }
    if wait_timeout_ms == 0:
        return receipt

    return await _wait_for_ingest_run(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=accept_data.doc_uid,
        run_uid=run_uid,
        receipt=receipt,
        precheck_warnings=precheck_warnings,
        wait_timeout_ms=wait_timeout_ms,
        settings=cfg,
    )


async def _wait_for_ingest_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    receipt: dict[str, Any],
    precheck_warnings: list[dict[str, Any]],
    wait_timeout_ms: int,
    settings: BaseConfig,
) -> dict[str, Any]:
    """只读观察等待入库任务终态：轮询仅投影标量列，成功时一次性读取告警；启用 Redis 时优先 pubsub 唤醒并保留有界轮询兜底。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_timeout_ms / 1000
    # 释放请求级会话持有的池化连接，轮询阶段仅按独立短会话只读观察，超时直接返回 202 不取消任务。
    await db.close()

    query = (
        select(
            KbDocument.active_version,
            KbDocument.active_build_uid,
            KbDocument.lifecycle_status,
            KbDocument.ingest_status,
            KbActivePointer.active_build_uid.label("pointer_build_uid"),
            KbActivePointer.active_doc_version.label("pointer_doc_version"),
            KbIngestRun.build_uid,
            KbIngestRun.run_status,
            KbIngestRun.outcome,
            KbIngestRun.error_code,
            KbIngestRun.error_detail,
            KbDocBuild.chunk_count,
        )
        .select_from(KbIngestRun)
        .join(KbDocument, KbDocument.doc_uid == KbIngestRun.doc_uid)
        .outerjoin(
            KbActivePointer,
            (KbActivePointer.tenant_id == KbIngestRun.tenant_id)
            & (KbActivePointer.kb_id == KbIngestRun.kb_id)
            & (KbActivePointer.doc_uid == KbIngestRun.doc_uid)
            & (KbActivePointer.generation == KbIngestRun.generation),
        )
        .outerjoin(KbDocBuild, KbDocBuild.build_uid == KbIngestRun.build_uid)
        .where(
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
        )
    )

    pubsub: Any = None
    channel_name = f"ingest:done:{run_uid}"
    if settings.REDIS_ENABLED:
        try:
            redis_client = await get_redis_pool()
            pubsub = redis_client.pubsub()
            await pubsub.subscribe(channel_name)
        except Exception as exc:  # noqa: BLE001
            logger.debug("入库完成通知 pubsub 不可用，自动回退有界轮询: run_uid={}, err={}", run_uid, exc)
            if pubsub is not None:
                with contextlib.suppress(Exception):
                    await pubsub.aclose()
                pubsub = None

    delay = 0.05
    try:
        while True:
            succeeded_warnings: list[dict[str, Any]] | None = None
            async with db_session.AsyncSessionLocal() as poll_db:
                snapshot = (await poll_db.execute(query)).one_or_none()
                if snapshot is None:
                    raise CustomException(
                        status_code=404,
                        detail=f"入库任务不存在: run_uid={run_uid}",
                        custom_code=40401,
                    )
                pointer_build_uid = snapshot.pointer_build_uid
                pointer_doc_version = snapshot.pointer_doc_version
                active_version = int(pointer_doc_version or snapshot.active_version or 0)
                active_build_uid = pointer_build_uid or snapshot.active_build_uid
                lifecycle_status = snapshot.lifecycle_status
                run_build_uid = snapshot.build_uid
                run_status = snapshot.run_status
                run_outcome = snapshot.outcome
                error_code = snapshot.error_code
                error_detail = snapshot.error_detail
                chunk_count = int(snapshot.chunk_count or 0)

                is_ready_succeeded = (
                    run_status == IngestRunStatus.SUCCEEDED.value
                    and run_build_uid is not None
                    and (active_build_uid == run_build_uid or lifecycle_status == DocumentLifecycleStatus.PENDING_EFFECTIVE.value)
                )
                if is_ready_succeeded:
                    raw_warnings = (
                        await poll_db.execute(
                            select(KbDocTree.warnings_json)
                            .where(
                                KbDocTree.doc_uid == doc_uid,
                                KbDocTree.build_uid == run_build_uid,
                            )
                            .limit(1),
                        )
                    ).scalar_one_or_none()
                    succeeded_warnings = list(raw_warnings) if isinstance(raw_warnings, list) else precheck_warnings

            if run_status == IngestRunStatus.SUCCEEDED.value:
                ingest_status = DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value if run_outcome == "DEGRADED" else DocumentIngestStatus.COMPLETED.value
            else:
                ingest_status = snapshot.ingest_status

            receipt.update(
                build_uid=run_build_uid,
                active_version=active_version,
                lifecycle_status=lifecycle_status,
                ingest_status=ingest_status,
            )
            if run_status in {IngestRunStatus.FAILED.value, IngestRunStatus.POISONED.value}:
                raw_code = str(error_code or "")
                code = int(raw_code) if raw_code.isdigit() else 50020
                raise CustomException(
                    status_code=code // 100 if 400 <= code // 100 <= 599 else 500,
                    detail=error_detail or f"文档异步入库执行失败: run_uid={run_uid}",
                    custom_code=code,
                )
            if run_status in {IngestRunStatus.CANCELLED.value, IngestRunStatus.SUPERSEDED.value}:
                return {
                    **receipt,
                    "http_status": 200,
                }
            if is_ready_succeeded:
                return {
                    **receipt,
                    "http_status": 200,
                    "chunk_count": chunk_count,
                    "warnings": succeeded_warnings if succeeded_warnings is not None else precheck_warnings,
                }

            remaining = deadline - loop.time()
            if remaining <= 0:
                return receipt
            wait_sec = min(delay, remaining)
            if pubsub is not None:
                try:
                    msg = await asyncio.wait_for(
                        pubsub.get_message(ignore_subscribe_messages=True, timeout=wait_sec),
                        timeout=wait_sec + 0.05,
                    )
                    if msg is not None:
                        continue
                except TimeoutError:
                    pass
                except Exception as exc:  # noqa: BLE001
                    logger.debug("入库完成通知 pubsub 读取异常，切换有界轮询: run_uid={}, err={}", run_uid, exc)
                    with contextlib.suppress(Exception):
                        await pubsub.aclose()
                    pubsub = None
                    await asyncio.sleep(wait_sec)
            else:
                await asyncio.sleep(wait_sec)
            delay = min(0.5, delay * 2)
    finally:
        if pubsub is not None:
            with contextlib.suppress(Exception):
                await pubsub.unsubscribe(channel_name)
            with contextlib.suppress(Exception):
                close_fn = getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)
                if close_fn is not None:
                    await close_fn()


async def delete_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    actor: str = "system:delete_document",
    is_admin: bool = False,
    settings: BaseConfig | None = None,
    vector_store: HybridVectorStore | None = None,
    storage_client: RustFSClient | None = None,
) -> dict[str, Any]:
    """委托 documents 与 publication 领域命令逻辑删除文档、撤销生效指针、清理表格并派发删除发件箱。"""
    delete_res = await delete_or_abolish_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        target_status=DocumentLifecycleStatus.DELETED,
        actor=actor,
        is_admin=is_admin,
        reason="api_document_delete",
        auto_commit=True,
    )
    delete_data = delete_res.data
    if delete_data is None:
        raise CustomException(
            status_code=500,
            detail=f"文档删除结果缺失: doc_uid={doc_uid}",
            custom_code=50001,
        )

    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        await delete_structured_tables_for_document(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            storage=storage,
            auto_commit=True,
        )
    finally:
        if owns_storage:
            await storage.close()

    if delete_data.cleanup_outbox_dedup_key:
        outbox_event = (
            await db.execute(
                select(KbOutboxEvent).where(
                    KbOutboxEvent.dedup_key == delete_data.cleanup_outbox_dedup_key,
                ),
            )
        ).scalar_one_or_none()
        if outbox_event is not None:
            await dispatch_single_outbox_event(
                db,
                outbox_event,
                vector_store=vector_store,
                settings=settings,
            )

    return {
        "doc_uid": doc_uid,
        "lifecycle_status": delete_data.lifecycle_status,
        "deleted": True,
    }


async def cancel_ingest_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    actor: str = "operator",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """按租户与知识库隔离范围委托 PR04 cancel_or_supersede_run 协作取消精确入库任务。"""
    result = await cancel_or_supersede_run(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        run_uid=run_uid,
        target_status=IngestRunStatus.CANCELLED,
        actor=actor,
        reason="收到协作取消请求，将在窗口边界安全中止",
        trace_id=trace_id,
        auto_commit=True,
    )
    run = result.data
    if run is None:
        raise CustomException(
            status_code=404,
            detail=f"入库执行记录不存在: run_uid={run_uid}",
            custom_code=40403,
        )
    return {
        "run_uid": run.run_uid,
        "tenant_id": run.tenant_id,
        "kb_id": run.kb_id,
        "doc_uid": run.doc_uid,
        "run_status": str(run.run_status),
        "current_stage": str(run.current_stage),
        "cancelled": True,
        "already_terminal": not result.applied,
    }


async def get_ingest_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
) -> dict[str, Any]:
    """按租户与知识库隔离范围查询单次入库执行详情（含阶段、进度、告警、失败原因与可重试状态）。"""
    run = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one_or_none()
    if run is None:
        raise CustomException(
            status_code=404,
            detail=f"入库执行记录不存在: run_uid={run_uid}",
            custom_code=40403,
        )

    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == run.doc_uid,
            ),
        )
    ).scalar_one_or_none()
    tree = (
        (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.tenant_id == tenant_id,
                    KbDocTree.kb_id == kb_id,
                    KbDocTree.doc_uid == run.doc_uid,
                    KbDocTree.build_uid == run.build_uid,
                ),
            )
        ).scalar_one_or_none()
        if run.build_uid
        else None
    )

    checkpoint = dict(run.checkpoint_json or {}) if isinstance(run.checkpoint_json, dict) else {}
    warnings: list[dict[str, Any]] = []
    if tree is not None and isinstance(tree.warnings_json, list):
        warnings = [dict(item) for item in tree.warnings_json if isinstance(item, dict)]
    elif isinstance(checkpoint.get("precheck_warnings"), list):
        warnings = [dict(item) for item in checkpoint["precheck_warnings"] if isinstance(item, dict)]

    active_ptr = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == run.doc_uid,
                KbActivePointer.generation == int(run.generation),
            ),
        )
    ).scalar_one_or_none()
    resolved_active_version = (
        int(active_ptr.active_doc_version or 0)
        if active_ptr is not None and active_ptr.active_build_uid
        else (int(doc.active_version or 0) if doc is not None and int(run.generation) == 1 else 0)
    )
    doc_ingest_status = derive_document_ingest_status(run, active_version=resolved_active_version)
    doc_lifecycle_status = doc.lifecycle_status if doc is not None else None

    return {
        "run_uid": run.run_uid,
        "tenant_id": run.tenant_id,
        "kb_id": run.kb_id,
        "doc_uid": run.doc_uid,
        "doc_version": int(run.doc_version),
        "generation": int(run.generation),
        "release_code": run.release_code,
        "build_uid": run.build_uid,
        "run_epoch": int(run.run_epoch),
        "run_status": run.run_status,
        "outcome": run.outcome,
        "current_stage": run.current_stage,
        "stage": run.current_stage,
        "checkpoint": run.checkpoint_json,
        "error_code": run.error_code,
        "error_detail": run.error_detail,
        "progress_pct": _compute_ingest_run_progress(run.run_status, run.current_stage, checkpoint),
        "warnings": warnings,
        "retryable": _is_ingest_run_retryable(run.run_status, doc_ingest_status, doc_lifecycle_status),
        "ingest_status": doc_ingest_status,
    }


async def list_outbox_events(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str | None = None,
    authorized_kb_ids: frozenset[str] | set[str] | None = None,
    after_seq: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """按自增序号游标增量拉取授权知识库范围内的发件箱事件（支持单向隔离网拉取模式与稳定去重键）。"""
    stmt = select(KbOutboxEvent).where(
        KbOutboxEvent.tenant_id == tenant_id,
        KbOutboxEvent.id > after_seq,
    )
    if kb_id is not None and kb_id.strip():
        cleaned_kb = kb_id.strip()
        if authorized_kb_ids is not None and "*" not in authorized_kb_ids and cleaned_kb not in authorized_kb_ids:
            raise CustomException(
                status_code=403,
                detail="当前请求未获目标知识库事件访问授权",
                custom_code=40301,
            )
        stmt = stmt.where(KbOutboxEvent.kb_id == cleaned_kb)
    elif authorized_kb_ids is not None and "*" not in authorized_kb_ids:
        allowed_kbs = sorted({item.strip() for item in authorized_kb_ids if item.strip()})
        if not allowed_kbs:
            return {"events": [], "next_seq": after_seq, "has_more": False}
        stmt = stmt.where(KbOutboxEvent.kb_id.in_(allowed_kbs))

    rows = list(
        (await db.execute(stmt.order_by(KbOutboxEvent.id.asc()).limit(limit + 1))).scalars().all(),
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    events = [
        {
            "seq": int(row.id),
            "kb_id": row.kb_id,
            "dedup_key": row.dedup_key,
            "doc_uid": row.doc_uid,
            "doc_version": int(row.doc_version),
            "build_uid": row.build_uid,
            "event_type": row.event_type,
            "payload": _redact_sensitive_payload(dict(row.payload_json or {})),
            "target_mask": int(row.target_mask),
            "done_mask": int(row.done_mask),
            "retry_count": int(row.retry_count),
        }
        for row in page_rows
    ]
    next_seq = events[-1]["seq"] if events else after_seq
    return {
        "events": events,
        "next_seq": next_seq,
        "has_more": has_more,
    }


async def list_canonical_tags(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """查询当前知识库受控概念标签池与替代血缘拦截记录列表。"""
    tags = await list_canonical_tag_rows(db, tenant_id=tenant_id, kb_id=kb_id)
    tombstone_rows = list(
        (
            await db.execute(
                select(KbDocReference)
                .where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.dst_std_key.is_not(None),
                    KbDocReference.rel_type.in_([LineageRelType.SUPERSEDES.value, LineageRelType.AMENDS.value]),
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                )
                .order_by(KbDocReference.id.desc()),
            )
        )
        .scalars()
        .all(),
    )
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "tags": tags,
        "tombstones": [
            {
                "id": int(row.id),
                "target_std_key": str(row.dst_std_key or ""),
                "target_max_year": int(row.target_max_year) if row.target_max_year is not None else None,
                "declared_by_doc_uid": row.src_doc_uid,
                "rel_type": row.rel_type,
                "effective_date": row.effective_date.isoformat() if row.effective_date is not None else None,
            }
            for row in tombstone_rows
        ],
    }


async def reparse_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    submission_key: str | None = None,
    wait_timeout_ms: int = 0,
    actor: str = "operator",
    trace_id: str | None = None,
    settings: BaseConfig | None = None,
    storage_client: RustFSClient | None = None,
    vision_registry: VisionProviderRegistry | None = None,
) -> dict[str, Any]:
    """零原件下载重解析：通过 head_object 核验原件并复用既有源版本元数据直接受理新一版蓝绿构建。"""
    del vision_registry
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
        raise CustomException(status_code=404, detail=f"文档不存在: doc_uid={doc_uid}", custom_code=40401)
    if doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
        raise CustomException(
            status_code=409,
            detail=f"已删除文档禁止换版: doc_uid={doc.doc_uid}",
            custom_code=40911,
        )

    doc_uid_val = str(doc.doc_uid)
    doc_title = str(doc.title)
    doc_mime = str(doc.mime_type)
    doc_client_id = doc.client_doc_id
    doc_effective_date = doc.effective_date
    doc_raw_key = str(doc.raw_object_key)
    doc_sha256_val = str(doc.doc_sha256)
    doc_active_version = int(doc.active_version or 0)
    doc_lifecycle_status = str(doc.lifecycle_status)

    latest_ver = (
        await db.execute(
            select(KbDocVersion)
            .where(
                KbDocVersion.tenant_id == tenant_id,
                KbDocVersion.kb_id == kb_id,
                KbDocVersion.doc_uid == doc_uid_val,
            )
            .order_by(KbDocVersion.doc_version.desc())
            .limit(1),
        )
    ).scalar_one_or_none()

    caller_tags: list[str] = []
    directory_id: str | None = doc.directory_uid
    directory_snapshot: dict[str, Any] | None = None
    source_meta: dict[str, Any] = {}
    version_byte_size = 0
    if latest_ver is not None:
        version_byte_size = int(latest_ver.byte_size or 0)
        if latest_ver.raw_sha256:
            doc_sha256_val = str(latest_ver.raw_sha256)
        if latest_ver.raw_object_key:
            doc_raw_key = str(latest_ver.raw_object_key)
        if isinstance(latest_ver.caller_tags_json, list):
            caller_tags = [str(t) for t in latest_ver.caller_tags_json if str(t).strip()]
        if isinstance(latest_ver.directory_snapshot_json, dict):
            directory_snapshot = dict(latest_ver.directory_snapshot_json)
        if isinstance(latest_ver.source_meta_json, dict):
            source_meta = dict(latest_ver.source_meta_json)

    binding_row = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    binding_release_code = str(binding_row.active_release_code) if binding_row is not None else None
    binding_generation = int(binding_row.active_generation) if binding_row is not None else None
    active_gen = binding_generation if binding_generation is not None else 1
    active_ptr = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid_val,
                KbActivePointer.generation == active_gen,
            ),
        )
    ).scalar_one_or_none()
    resolved_build_uid = (
        str(active_ptr.active_build_uid)
        if active_ptr is not None and active_ptr.active_build_uid
        else (str(doc.active_build_uid) if active_gen == 1 and doc.active_build_uid else None)
    )
    if resolved_build_uid:
        build = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == resolved_build_uid))).scalar_one_or_none()
        if build is not None and isinstance(build.manifest_json, dict):
            raw_tags = build.manifest_json.get("caller_tags")
            if isinstance(raw_tags, list):
                caller_tags = [str(t) for t in raw_tags if str(t).strip()]
            raw_dir = build.manifest_json.get("directory_id")
            if isinstance(raw_dir, str) and raw_dir:
                directory_id = raw_dir

    cleaned_submission_key = (submission_key or "").strip() or None
    effective_submission_key = cleaned_submission_key or f"srv-{generate_uuid7()}"
    request_digest = _build_submission_request_digest(
        tenant_id=tenant_id,
        kb_id=kb_id,
        raw_sha256=doc_sha256_val,
        mode="replace",
        target_doc_uid=doc_uid_val,
        expected_version=None,
        client_doc_id=doc_client_id,
        title=doc_title,
        mime_type=doc_mime,
        directory_id=directory_id,
        vision_policy="strict",
        effective_date=doc_effective_date,
        caller_tags=caller_tags,
        force_reparse=True,
        batch_uid=None,
    )

    precheck_warnings: list[dict[str, Any]] = []
    if cleaned_submission_key is not None:
        matched_subs = list(
            (
                await db.execute(
                    select(KbIngestSubmission).where(
                        KbIngestSubmission.tenant_id == tenant_id,
                        KbIngestSubmission.submission_key == cleaned_submission_key,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        existing_sub = next((sub for sub in matched_subs if str(sub.kb_id) == kb_id), None)
        if existing_sub is None:
            if any(str(sub.kb_id) != kb_id for sub in matched_subs):
                raise CustomException(
                    status_code=409,
                    detail=f"提交幂等键跨知识库复用冲突: submission_key={cleaned_submission_key}",
                    custom_code=40930,
                )
        else:
            if existing_sub.request_digest != request_digest:
                raise CustomException(
                    status_code=409,
                    detail=f"提交幂等键冲突（同键异摘要）: submission_key={cleaned_submission_key}",
                    custom_code=40930,
                )
            return await _build_replay_receipt(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                submission_key=existing_sub.submission_key,
                doc_uid=existing_sub.doc_uid,
                doc_version=int(existing_sub.doc_version),
                run_uid=existing_sub.run_uid,
                precheck_warnings=precheck_warnings,
            )

    # 在执行远端 RustFS head_object 前结束前置只读事务，严禁跨存储 I/O 持有数据库连接/事务锁
    if db.in_transaction():
        await db.rollback()

    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        try:
            head_meta = await storage.head_object(storage.bucket_raw, doc_raw_key)
        except FileNotFoundError as exc:
            raise CustomException(
                status_code=404,
                detail=f"文档原件对象不存在: key={doc_raw_key}",
                custom_code=40404,
            ) from exc

        resolved_byte_size = int(head_meta.get("ContentLength") or version_byte_size or 0)
        if binding_release_code is None or binding_generation is None:
            ensured_binding, _release = await ensure_default_binding(db, tenant_id, kb_id)
            binding_release_code = str(ensured_binding.active_release_code)
            binding_generation = int(ensured_binding.active_generation)

        if db.in_transaction():
            await db.rollback()
        async with db.begin():
            accept_res = await accept_submission(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                submission_key=effective_submission_key,
                request_digest=request_digest,
                title=doc_title,
                mime_type=doc_mime,
                raw_sha256=doc_sha256_val,
                raw_object_key=doc_raw_key,
                release_code=binding_release_code,
                generation=binding_generation,
                byte_size=resolved_byte_size,
                batch_uid=None,
                intent="reparse",
                client_doc_id=doc_client_id,
                doc_uid=doc_uid_val,
                expected_version=None,
                forbid_existing=False,
                require_existing=True,
                directory_uid=directory_id,
                effective_date=doc_effective_date,
                caller_tags=list(caller_tags),
                directory_snapshot=directory_snapshot,
                source_meta=source_meta,
                checkpoint_json={
                    "wait_timeout_ms": wait_timeout_ms,
                    "vision_policy": "strict",
                    "caller_tags": list(caller_tags),
                    "directory_id": directory_id or "",
                    "precheck_warnings": precheck_warnings,
                },
                actor=actor,
                trace_id=trace_id,
                auto_commit=False,
            )
    finally:
        if owns_storage:
            await storage.close()

    accept_data = accept_res.data
    if accept_data is None:
        raise RuntimeError("accept_submission 未返回有效受理结果")

    if accept_data.idempotent_replay:
        return await _build_replay_receipt(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            submission_key=accept_data.submission_key,
            doc_uid=accept_data.doc_uid,
            doc_version=accept_data.doc_version,
            run_uid=accept_data.run_uid,
            precheck_warnings=precheck_warnings,
        )

    receipt: dict[str, Any] = {
        "http_status": 202,
        "submission_key": accept_data.submission_key,
        "doc_uid": accept_data.doc_uid,
        "run_uid": accept_data.run_uid,
        "build_uid": accept_data.build_uid,
        "release_code": binding_release_code,
        "doc_version": accept_data.doc_version,
        "active_version": doc_active_version,
        "lifecycle_status": doc_lifecycle_status,
        "ingest_status": DocumentIngestStatus.QUEUED.value,
        "chunk_count": 0,
        "warnings": precheck_warnings,
        "idempotent_hit": False,
    }
    if wait_timeout_ms == 0:
        return receipt

    return await _wait_for_ingest_run(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=accept_data.doc_uid,
        run_uid=accept_data.run_uid,
        receipt=receipt,
        precheck_warnings=precheck_warnings,
        wait_timeout_ms=wait_timeout_ms,
        settings=cfg,
    )


async def update_canonical_tag(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tag_id: int,
    canonical_name: str | None = None,
    dimension: str | None = None,
    aliases: list[str] | None = None,
) -> dict[str, Any]:
    """更新标准标签池中的标签名称、维度与同义词别名列表。"""
    return await update_canonical_tag_row(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        tag_id=tag_id,
        canonical_name=canonical_name,
        dimension=dimension,
        aliases=aliases,
    )


async def delete_canonical_tag(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tag_id: int,
) -> dict[str, Any]:
    """删除标准标签池中的指定标签记录。"""
    return await delete_canonical_tag_row(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        tag_id=tag_id,
    )


async def get_kb_lineage(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """查询知识库真实文档版本血缘链、跨文档关系边与废止拦截记录。"""
    docs = list(
        (
            await db.execute(
                select(KbDocument)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                )
                .order_by(KbDocument.id.desc()),
            )
        )
        .scalars()
        .all(),
    )
    docs_by_uid = {doc.doc_uid: doc for doc in docs}
    refs = list(
        (
            await db.execute(
                select(KbDocReference)
                .where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                )
                .order_by(KbDocReference.id.desc()),
            )
        )
        .scalars()
        .all(),
    )
    tombstones = [ref for ref in refs if ref.dst_std_key is not None and ref.rel_type in {LineageRelType.SUPERSEDES.value, LineageRelType.AMENDS.value}]
    binding_row = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    active_gen = int(binding_row.active_generation) if binding_row is not None else 1
    doc_uid_list = [doc.doc_uid for doc in docs]
    ptr_version_by_doc: dict[str, int] = {}
    docs_with_any_ptr: set[str] = set()
    if doc_uid_list:
        for ptr in (
            (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.doc_uid.in_(doc_uid_list),
                    ),
                )
            )
            .scalars()
            .all()
        ):
            docs_with_any_ptr.add(str(ptr.doc_uid))
            if int(ptr.generation) == active_gen and ptr.active_build_uid:
                ptr_version_by_doc[str(ptr.doc_uid)] = int(ptr.active_doc_version or 0)

    series_groups: dict[str, list[dict[str, Any]]] = {}
    for doc in docs:
        if doc.doc_uid in ptr_version_by_doc:
            resolved_active_ver = ptr_version_by_doc[doc.doc_uid]
        elif doc.doc_uid not in docs_with_any_ptr and active_gen == 1:
            resolved_active_ver = int(doc.active_version or 0)
        else:
            resolved_active_ver = 0
        key = doc.std_series_key or doc.title
        series_groups.setdefault(key, []).append(
            {
                "doc_uid": doc.doc_uid,
                "title": doc.title,
                "std_code": doc.std_series_key or f"DOC-v{int(resolved_active_ver or doc.latest_version)}",
                "std_year": int(doc.std_year) if doc.std_year is not None else None,
                "active_version": resolved_active_ver,
                "lifecycle_status": doc.lifecycle_status,
                "superseded_by_doc_uid": doc.superseded_by_doc_uid,
                "effective_date": doc.effective_date.isoformat() if doc.effective_date else None,
            },
        )

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "version_groups": [{"series_key": sk, "documents": items} for sk, items in series_groups.items()],
        "relations": [
            {
                "id": int(ref.id),
                "src_doc_uid": ref.src_doc_uid,
                "src_title": docs_by_uid[ref.src_doc_uid].title if ref.src_doc_uid in docs_by_uid else ref.src_doc_uid,
                "rel_type": ref.rel_type,
                "dst_doc_uid": ref.dst_doc_uid,
                "dst_title": docs_by_uid[ref.dst_doc_uid].title if ref.dst_doc_uid and ref.dst_doc_uid in docs_by_uid else (ref.dst_std_key or "未入库目标"),
                "dst_std_key": ref.dst_std_key,
                "dst_clause": ref.dst_clause,
            }
            for ref in refs
        ],
        "tombstones": [
            {
                "id": int(tm.id),
                "target_std_key": str(tm.dst_std_key or ""),
                "target_max_year": int(tm.target_max_year) if tm.target_max_year is not None else None,
                "declared_by_doc_uid": tm.src_doc_uid,
                "declared_by_title": docs_by_uid[tm.src_doc_uid].title if tm.src_doc_uid in docs_by_uid else tm.src_doc_uid,
                "rel_type": tm.rel_type,
                "effective_date": tm.effective_date.isoformat() if tm.effective_date is not None else None,
            }
            for tm in tombstones
        ],
    }


async def reconcile_orphan_objects(
    db: AsyncSession,
    *,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
) -> dict[str, Any]:
    """扫描对象存储并回收超过安全宽限期且无数据库引用的孤儿原件、归档包、检查点与列存文件。

    Args:
        db: 异步数据库会话。
        storage_client: 可选对象存储客户端实例。
        settings: 可选应用配置实例。
        grace_period_seconds: 孤儿对象删除前必须满足的最小滞留秒数（防止与在途上传竞态）。
        dry_run: 为 True 时仅扫描统计候选孤儿，不执行物理删除。

    Returns:
        包含扫描总数、识别孤儿数、已删除数与分桶明细的字典。
    """
    if grace_period_seconds < 0:
        raise ValueError("grace_period_seconds 不能为负数")

    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    cutoff_utc = datetime.now(tz=UTC) - timedelta(seconds=grace_period_seconds)

    try:
        live_docs = (
            await db.execute(
                select(
                    KbDocument.doc_uid,
                    KbDocument.docpack_object_key,
                ).where(
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                ),
            )
        ).all()
        live_doc_uids = {str(row.doc_uid) for row in live_docs if row.doc_uid}
        referenced_docpack_keys: set[str] = {str(row.docpack_object_key) for row in live_docs if row.docpack_object_key}

        if live_doc_uids:
            ordered_live_uids = sorted(live_doc_uids)
            for start in range(0, len(ordered_live_uids), 5000):
                uid_batch = ordered_live_uids[start : start + 5000]
                build_rows = (
                    await db.execute(
                        select(
                            KbDocBuild.docpack_object_key,
                        ).where(
                            KbDocBuild.doc_uid.in_(uid_batch),
                        ),
                    )
                ).all()
                for b_row in build_rows:
                    if b_row.docpack_object_key:
                        referenced_docpack_keys.add(str(b_row.docpack_object_key))

        table_rows = (
            (
                await db.execute(
                    select(KbTableMeta.parquet_object_key),
                )
            )
            .scalars()
            .all()
        )
        referenced_parquet_keys: set[str] = {str(key) for key in table_rows if key}

        active_run_rows = (
            await db.execute(
                select(KbIngestRun.run_uid, KbIngestRun.build_uid).where(
                    KbIngestRun.run_status.in_(
                        [
                            IngestRunStatus.QUEUED.value,
                            IngestRunStatus.RUNNING.value,
                            IngestRunStatus.RETRY_WAIT.value,
                            IngestRunStatus.FAILED.value,
                        ],
                    ),
                ),
            )
        ).all()
        active_build_uids = {
            str(b_uid)
            for b_uid in (
                await db.execute(
                    select(KbDocBuild.build_uid).where(
                        KbDocBuild.build_status.in_(
                            [
                                BuildStatus.STAGING.value,
                                BuildStatus.INDEXING.value,
                                BuildStatus.VERIFIED.value,
                            ],
                        ),
                    ),
                )
            )
            .scalars()
            .all()
            if b_uid
        }
        protected_checkpoint_ids: set[str] = set(active_build_uids)
        for row_run_uid, row_build_uid in active_run_rows:
            if row_run_uid:
                protected_checkpoint_ids.add(str(row_run_uid))
            if row_build_uid:
                protected_checkpoint_ids.add(str(row_build_uid))
        active_checkpoint_prefixes = tuple(f"checkpoints/{uid}/" for uid in sorted(protected_checkpoint_ids))
        live_preview_prefixes = tuple(f"previews/{uid}/" for uid in live_doc_uids)

        bucket_specs: list[tuple[str, str, set[str]]] = [
            ("raw", storage.bucket_raw, set()),
            ("docpack", storage.bucket_docpack, referenced_docpack_keys),
            ("parquet", storage.bucket_parquet, referenced_parquet_keys),
        ]

        scanned_total = 0
        orphan_total = 0
        deleted_total = 0
        failed_total = 0
        skipped_grace_total = 0
        bucket_reports: dict[str, dict[str, Any]] = {}

        await db.rollback()
        raw_available = dry_run or await raw_reclaim_available(redis_enabled=cfg.REDIS_ENABLED)
        for label, bucket_name, referenced_keys in bucket_specs:
            objects = await storage.list_objects(bucket_name)
            scanned_total += len(objects)
            orphan_keys: list[str] = []
            deleted_keys: list[str] = []
            failed_keys: list[dict[str, str]] = []
            skipped_grace = 0
            handled_raw_keys: set[str] = set()
            if label == "raw" and raw_available and not dry_run:
                for content_key in await due_raw_reclaims(db):
                    result = await reclaim_raw_object(db, storage, content_key, cutoff=cutoff_utc)
                    if result is not None:
                        key, deleted = result
                        handled_raw_keys.add(key)
                        orphan_keys.append(key)
                        if deleted:
                            deleted_keys.append(key)

            referenced_raw_keys: set[str] = set()
            if label == "raw" and raw_available:
                raw_candidate_keys: list[str] = []
                for obj in objects:
                    obj_key = str(obj.get("key") or "")
                    if not obj_key or obj_key in handled_raw_keys:
                        continue
                    last_modified = obj.get("last_modified")
                    if not isinstance(last_modified, datetime):
                        continue
                    mod_utc = last_modified.astimezone(UTC) if last_modified.tzinfo is not None else last_modified.replace(tzinfo=UTC)
                    if mod_utc <= cutoff_utc:
                        raw_candidate_keys.append(obj_key)
                if raw_candidate_keys:
                    for start in range(0, len(raw_candidate_keys), 1000):
                        key_batch = raw_candidate_keys[start : start + 1000]
                        doc_refs = (
                            (
                                await db.execute(
                                    select(KbDocument.raw_object_key).where(
                                        KbDocument.raw_object_key.in_(key_batch),
                                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                                    ),
                                )
                            )
                            .scalars()
                            .all()
                        )
                        referenced_raw_keys.update(str(k) for k in doc_refs if k)
                        unresolved = [k for k in key_batch if k not in referenced_raw_keys]
                        if unresolved:
                            ver_refs = (
                                (
                                    await db.execute(
                                        select(KbDocVersion.raw_object_key).where(
                                            KbDocVersion.raw_object_key.in_(unresolved),
                                        ),
                                    )
                                )
                                .scalars()
                                .all()
                            )
                            referenced_raw_keys.update(str(k) for k in ver_refs if k)
                            unresolved = [k for k in unresolved if k not in referenced_raw_keys]
                        if unresolved:
                            build_refs = (
                                (
                                    await db.execute(
                                        select(KbDocBuild.raw_object_key).where(
                                            KbDocBuild.raw_object_key.in_(unresolved),
                                        ),
                                    )
                                )
                                .scalars()
                                .all()
                            )
                            referenced_raw_keys.update(str(k) for k in build_refs if k)
                    if db.in_transaction():
                        await db.rollback()

            for obj in objects:
                key = str(obj.get("key") or "")
                if not key or key in referenced_keys:
                    continue
                if label == "docpack":
                    if key.startswith("checkpoints/") and active_checkpoint_prefixes and key.startswith(active_checkpoint_prefixes):
                        continue
                    if key.startswith("previews/") and live_preview_prefixes and key.startswith(live_preview_prefixes):
                        continue

                last_modified = obj.get("last_modified")
                if isinstance(last_modified, datetime):
                    mod_utc = last_modified.astimezone(UTC) if last_modified.tzinfo is not None else last_modified.replace(tzinfo=UTC)
                    if mod_utc > cutoff_utc:
                        skipped_grace += 1
                        continue

                if label == "raw":
                    if not raw_available or key in handled_raw_keys or key in referenced_raw_keys or not isinstance(last_modified, datetime):
                        continue
                    content_key = "/".join(key.split("/")[:3])
                    result = await reclaim_raw_object(db, storage, content_key, observed_key=key, cutoff=cutoff_utc, dry_run=dry_run)
                    if result is not None:
                        claimed_key, deleted = result
                        orphan_keys.append(claimed_key)
                        if deleted:
                            deleted_keys.append(claimed_key)
                    continue
                orphan_keys.append(key)

            if label != "raw" and not dry_run and orphan_keys:
                deleted_batch, failed_batch = await storage.delete_objects(bucket_name, orphan_keys)
                deleted_keys.extend(deleted_batch)
                failed_keys.extend({"key": f_key, "error": f_err} for f_key, f_err in failed_batch)

            orphan_total += len(orphan_keys)
            deleted_total += len(deleted_keys)
            failed_total += len(failed_keys)
            skipped_grace_total += skipped_grace
            bucket_reports[label] = {
                "bucket": bucket_name,
                "scanned": len(objects),
                "orphans": len(orphan_keys),
                "deleted": len(deleted_keys),
                "failed": len(failed_keys),
                "skipped_within_grace": skipped_grace,
                "orphan_keys": orphan_keys,
                "deleted_keys": deleted_keys,
                "failed_keys": failed_keys,
            }

        return {
            "dry_run": dry_run,
            "grace_period_seconds": grace_period_seconds,
            "scanned_total": scanned_total,
            "orphan_total": orphan_total,
            "deleted_total": deleted_total,
            "failed_total": failed_total,
            "skipped_within_grace_total": skipped_grace_total,
            "buckets": bucket_reports,
        }
    finally:
        if owns_storage:
            await storage.close()
