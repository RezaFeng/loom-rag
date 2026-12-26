# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : document_service.py
"""文档提交、蓝绿版本切换、血缘废止级联、DOM/切块查询与发件箱事件服务。"""

import asyncio
import base64
import binascii
import hashlib
import html
import inspect
import json
from collections.abc import Awaitable, Callable, Collection
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

from loguru import logger
from sqlalchemy import delete, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import build_ingest_handlers, ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    BBoxPrecision,
    ContentLayer,
    DocReferenceStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestOutcome,
    IngestRunStatus,
    LineageRelType,
    OutboxEventType,
    TagDimension,
    TransitionConflictKind,
)
from app.db import session as db_session
from app.documents.decoders import DocumentFormat, detect_document_format
from app.documents.docpack import DocPackRangeReader, build_indexed_zip64_docpack
from app.documents.precheck import precheck_upload, precheck_upload_file
from app.documents.preview import (
    ExternalPngRenderer,
    extract_page_excerpt_from_tree,
    is_valid_png,
    render_page_preview,
)
from app.documents.table_store import DEFAULT_MIN_STRUCTURED_TABLE_ROWS
from app.documents.tagging import (
    FIVE_TAG_DIMENSIONS,
    flatten_five_dim_facets,
    tag_document_with_llm_skeleton,
)
from app.documents.window_runner import (
    RunCancelledError,
    VisionResolvedPage,
    WindowBudgetConfig,
)
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import VisionProviderRegistry
from app.models.base import shanghai_now
from app.models.document import (
    KbActivePointer,
    KbDocBuild,
    KbDocChunk,
    KbDocTree,
    KbDocument,
    KbDocVersion,
    KbIngestRun,
    KbIngestSubmission,
)
from app.models.lineage import KbDocReference
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.models.taxonomy import KbTableMeta
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, DOMNode, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import (
    DEFAULT_IMAGE_INGEST_PIPELINE,
    DEFAULT_OFFICE_INGEST_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DEFAULT_TEXT_INGEST_PIPELINE,
    resolve_pipeline_reference,
)
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store
from app.schemas.pagination import page_size, query_result
from app.services.ingestion.transitions import (
    accept_submission,
    cancel_or_supersede_run,
    claim_run,
    derive_document_ingest_status,
    renew_lease_and_progress,
)
from app.services.ingestion.upload_streaming import raw_write_lease_registry
from app.services.ontology_service import link_chunks_to_ontology
from app.services.publication.delivery import dispatch_single_outbox_event, enqueue_outbox_event
from app.services.releases import ensure_default_binding
from app.services.table_service import delete_structured_tables_for_document, persist_structured_tables_for_build
from app.services.vocabulary import (
    delete_canonical_tag_row,
    list_canonical_tag_rows,
    update_canonical_tag_row,
    upsert_canonical_tags,
)
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"

_FORMAT_PIPELINE_MAP: dict[DocumentFormat, dict[str, Any]] = {
    DocumentFormat.PDF: DEFAULT_PDF_INGEST_PIPELINE,
    DocumentFormat.OFD: DEFAULT_PDF_INGEST_PIPELINE,
    DocumentFormat.PNG: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.JPEG: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.TIFF: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.GIF: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.DOCX: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.DOC: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.PPTX: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.PPT: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.XLSX: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.XLSB: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.XLS: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.CSV: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.HTML: DEFAULT_TEXT_INGEST_PIPELINE,
    DocumentFormat.MARKDOWN: DEFAULT_TEXT_INGEST_PIPELINE,
    DocumentFormat.TEXT: DEFAULT_TEXT_INGEST_PIPELINE,
}


_OUTBOX_REDACTED_KEYS: frozenset[str] = frozenset(
    {
        "webhook_secret",
        "secret",
        "authorization",
        "token",
        "api_key",
        "password",
    },
)
_OUTBOX_REDACTED_PLACEHOLDER = "***REDACTED***"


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


def _normalize_caller_tag_facets(caller_tags: list[str]) -> set[str]:
    """将调用方透传标签规范化为 ``dimension:value`` 分面集合以便章节级打标保留。"""
    valid_dims = {dim.value for dim in TagDimension}
    facets: set[str] = set()
    for raw_tag in caller_tags:
        cleaned = raw_tag.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            raw_dim, raw_val = cleaned.split(":", 1)
            dim = raw_dim.strip() if raw_dim.strip() in valid_dims else TagDimension.ORG_DOMAIN.value
            val = raw_val.strip()
        else:
            dim = TagDimension.ORG_DOMAIN.value
            val = cleaned
        if val:
            facets.add(f"{dim}:{val}")
    return facets


def _index_subtree_node_ids(root_node: DOMNode) -> set[str]:
    """收集 DOM 节点及其所有可见子孙节点的 node_id 集合。"""
    ids: set[str] = set()

    def _walk(node: DOMNode) -> None:
        if node.layer in {ContentLayer.INVISIBLE, ContentLayer.NOTES}:
            return
        ids.add(node.node_id)
        for child in node.children:
            _walk(child)

    _walk(root_node)
    return ids


def _serialize_chunk(chunk: ChunkRecord) -> dict[str, Any]:
    """将不可变 ChunkRecord 序列化为接口响应字典。"""
    return {
        "chunk_uid": chunk.chunk_uid,
        "doc_uid": chunk.doc_uid,
        "doc_version": chunk.doc_version,
        "build_uid": chunk.build_uid,
        "chunk_index": chunk.chunk_index,
        "node_id": chunk.node_id,
        "parent_node_id": chunk.parent_node_id,
        "doc_title": chunk.doc_title,
        "heading_path": chunk.heading_path,
        "chunk_text": chunk.chunk_text,
        "page_start": chunk.page_start,
        "std_code": chunk.std_code,
        "doc_year": chunk.doc_year,
        "tag_facets": list(chunk.tag_facets),
        "prov_boxes": list(chunk.prov_boxes),
        "token_count": chunk.token_count,
        "concept_uids": list(chunk.concept_uids),
        "entity_uids": list(chunk.entity_uids),
        "assertions": [dict(item) for item in chunk.assertions],
    }


async def _check_pending_tombstones(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    dom: UnifiedDOM,
) -> tuple[str, str | None]:
    """校验迟到旧版文档是否命中文档替代血缘拦截记录，防止乱序入库复活旧标准。"""
    if not dom.std_series_key:
        return (DocumentLifecycleStatus.ACTIVE.value, None)

    tombstones = list(
        (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.dst_std_key == dom.std_series_key,
                    KbDocReference.rel_type == LineageRelType.SUPERSEDES.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for tombstone in tombstones:
        if tombstone.target_max_year is None or (dom.std_year is not None and dom.std_year < int(tombstone.target_max_year)):
            return (DocumentLifecycleStatus.ABOLISHED.value, tombstone.src_doc_uid)
    return (DocumentLifecycleStatus.ACTIVE.value, None)


async def _cascade_amends_for_abolished_host(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    abolished_host: KbDocument,
    superseding_doc_uid: str,
) -> None:
    """当宿主文档被正式废止时，将其挂载的活跃 AMENDS 修订文档级联标记为 SUPERSEDED_CASCADE。"""
    match_conditions: list[Any] = [KbDocReference.dst_doc_uid == abolished_host.doc_uid]
    if abolished_host.std_series_key:
        match_conditions.append(
            (KbDocReference.dst_doc_uid.is_(None)) & (KbDocReference.dst_std_key == abolished_host.std_series_key),
        )

    amend_refs = list(
        (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.rel_type == DocRelationType.AMENDS.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(*match_conditions),
                ),
            )
        )
        .scalars()
        .all(),
    )
    if not amend_refs:
        return

    amend_doc_uids = {ref.src_doc_uid for ref in amend_refs if ref.src_doc_uid != superseding_doc_uid}
    if not amend_doc_uids:
        return

    amend_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid.in_(amend_doc_uids),
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for amend_doc in amend_docs:
        amend_doc.lifecycle_status = DocumentLifecycleStatus.SUPERSEDED_CASCADE.value
        amend_doc.superseded_by_doc_uid = superseding_doc_uid


async def _process_relations_and_lineage(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc: KbDocument,
    build_uid: str,
    dom: UnifiedDOM,
    effective_date: date | None,
) -> None:
    """登记跨文档关系边、回填延迟解析目标并处理非草案文档的废止墓碑与级联失效。"""
    await db.execute(
        update(KbDocReference)
        .where(
            KbDocReference.tenant_id == tenant_id,
            KbDocReference.kb_id == kb_id,
            KbDocReference.src_doc_uid == doc.doc_uid,
            KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
        )
        .values(ref_status=DocReferenceStatus.INACTIVE.value),
    )

    if dom.std_series_key:
        await db.execute(
            update(KbDocReference)
            .where(
                KbDocReference.tenant_id == tenant_id,
                KbDocReference.kb_id == kb_id,
                KbDocReference.dst_doc_uid.is_(None),
                KbDocReference.dst_std_key == dom.std_series_key,
                KbDocReference.src_doc_uid != doc.doc_uid,
            )
            .values(dst_doc_uid=doc.doc_uid),
        )

    for rel in dom.relations:
        target_stmt = select(KbDocument).where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.std_series_key == rel.dst_std_key,
            KbDocument.doc_uid != doc.doc_uid,
            KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
        )
        if rel.dst_year is not None:
            target_stmt = target_stmt.where(KbDocument.std_year == rel.dst_year)
        matched_targets = list((await db.execute(target_stmt)).scalars().all())
        dst_doc_uid = matched_targets[0].doc_uid if matched_targets else None

        db.add(
            KbDocReference(
                tenant_id=tenant_id,
                kb_id=kb_id,
                src_doc_uid=doc.doc_uid,
                src_build_uid=build_uid,
                src_node_id=rel.src_node_id,
                rel_type=rel.rel_type.value,
                dst_doc_uid=dst_doc_uid,
                dst_std_key=rel.dst_std_key,
                dst_clause=rel.dst_clause,
                ref_status=DocReferenceStatus.ACTIVE.value,
            ),
        )

        # 草案 / 征求意见稿严禁触发正式文档废止与墓碑写入。
        if rel.rel_type == DocRelationType.SUPERSEDES and not dom.is_draft:
            target_max_year: int | None
            if dom.std_year is not None:
                target_max_year = dom.std_year
            elif rel.dst_year is not None:
                target_max_year = rel.dst_year + 1
            else:
                target_max_year = None

            existing_tombstone = (
                await db.execute(
                    select(KbDocReference).where(
                        KbDocReference.tenant_id == tenant_id,
                        KbDocReference.kb_id == kb_id,
                        KbDocReference.dst_std_key == rel.dst_std_key,
                        KbDocReference.src_doc_uid == doc.doc_uid,
                        KbDocReference.rel_type == LineageRelType.SUPERSEDES.value,
                        KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    ),
                )
            ).scalar_one_or_none()
            if existing_tombstone is None:
                db.add(
                    KbDocReference(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        src_doc_uid=doc.doc_uid,
                        rel_type=LineageRelType.SUPERSEDES.value,
                        dst_doc_uid=None,
                        dst_std_key=rel.dst_std_key,
                        target_max_year=target_max_year,
                        effective_date=effective_date,
                        ref_status=DocReferenceStatus.ACTIVE.value,
                    ),
                )
            else:
                if target_max_year is not None:
                    existing_tombstone.target_max_year = target_max_year
                if effective_date is not None:
                    existing_tombstone.effective_date = effective_date

            candidate_hosts = list(
                (
                    await db.execute(
                        select(KbDocument).where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.std_series_key == rel.dst_std_key,
                            KbDocument.doc_uid != doc.doc_uid,
                            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            for host in candidate_hosts:
                should_abolish = (
                    (rel.dst_year is not None and host.std_year == rel.dst_year)
                    or (target_max_year is not None and host.std_year is not None and host.std_year < target_max_year)
                    or (rel.dst_year is None and target_max_year is None)
                )

                if should_abolish:
                    host.lifecycle_status = DocumentLifecycleStatus.ABOLISHED.value
                    host.superseded_by_doc_uid = doc.doc_uid
                    await _cascade_amends_for_abolished_host(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        abolished_host=host,
                        superseding_doc_uid=doc.doc_uid,
                    )


async def _upsert_canonical_tags(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tags: dict[str, list[str]],
) -> None:
    """将提取标签委托至 vocabulary 域写入受控概念表 kb_concepts。"""
    await upsert_canonical_tags(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        tags=tags,
    )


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


async def _storage_get_bytes(storage: RustFSClient, bucket: str, key: str) -> bytes:
    """从对象存储读取完整原始字节。"""
    return await storage.get_object(bucket, key)


def _render_table_html(node: DOMNode) -> bytes:
    """将 DOM 表格节点渲染为 UTF-8 HTML 表格片段字节流。"""
    rows = node.table_rows or []
    parts: list[str] = ["<table>"]
    if node.title:
        parts.append(f"<caption>{html.escape(node.title)}</caption>")
    for row_idx, row in enumerate(rows):
        tag = "th" if row_idx == 0 else "td"
        cells = "".join(f"<{tag}>{html.escape(str(cell))}</{tag}>" for cell in row)
        parts.append(f"<tr>{cells}</tr>")
    parts.append("</table>")
    return "\n".join(parts).encode("utf-8")


def _collect_table_html_entries(dom: UnifiedDOM) -> dict[str, bytes]:
    """遍历 UnifiedDOM 收集全部表格节点并渲染为 tables/{node_id}.html 附加条目。"""
    entries: dict[str, bytes] = {}

    def _walk(nodes: list[DOMNode]) -> None:
        for node in nodes:
            if node.kind == "table" and node.table_rows:
                entries[f"tables/{node.node_id}.html"] = _render_table_html(node)
            if node.children:
                _walk(node.children)

    _walk(dom.root_nodes)
    return entries


def _normalize_vision_tables(raw_tables: list[Any]) -> list[list[list[str]]]:
    """将视觉提供方返回的表格字典或二维行列表规范化为标准单元格行集合。"""
    normalized: list[list[list[str]]] = []
    for item in raw_tables:
        if isinstance(item, dict):
            rows_acc: list[list[str]] = []
            headers = item.get("headers")
            if isinstance(headers, list) and headers:
                rows_acc.append([str(cell) for cell in headers])
            raw_rows = item.get("rows")
            if isinstance(raw_rows, list):
                rows_acc.extend([str(cell) for cell in row] for row in raw_rows if isinstance(row, list))
            if rows_acc:
                normalized.append(rows_acc)
        elif isinstance(item, list):
            rows_acc = [[str(cell) for cell in row] for row in item if isinstance(row, list)]
            if rows_acc:
                normalized.append(rows_acc)
    return normalized


def _resolve_ingest_pipeline_definition(
    release: KbRelease,
    mime_type: str,
    filename: str = "",
    raw_bytes: bytes = b"",
) -> dict[str, Any] | str:
    """根据知识库发布绑定、文档 MIME 类型及魔数格式探测结果解析待编译的入库流水线定义。"""
    normalized_mime = mime_type.lower().strip()
    ingest_routes = release.definition_json.get("ingest_routes", {})
    if isinstance(ingest_routes, dict) and normalized_mime and normalized_mime != "application/octet-stream" and normalized_mime in ingest_routes:
        route_def = ingest_routes[normalized_mime]
        if isinstance(route_def, (dict, str)):
            return resolve_pipeline_reference(route_def, expected_kind="ingest")

    detected_format = detect_document_format(filename, raw_bytes, normalized_mime)
    family_pipeline = _FORMAT_PIPELINE_MAP.get(detected_format)
    if family_pipeline is not None:
        return family_pipeline

    default_yaml = _PIPELINES_DIR / "default_ingest.yaml"
    if default_yaml.exists():
        return default_yaml.read_text(encoding="utf-8")
    return DEFAULT_TEXT_INGEST_PIPELINE


def _build_chunk_orm_row(chunk: ChunkRecord) -> KbDocChunk:
    """将内存 ChunkRecord 映射为待持久化的 KbDocChunk ORM 实例。"""
    heading_parts = [part.strip() for part in chunk.heading_path.split(" > ") if part.strip()] if chunk.heading_path else []
    first_precision = BBoxPrecision.PAGE_ANCHOR.value
    if chunk.prov_boxes:
        raw_prec = chunk.prov_boxes[0].get("precision")
        if isinstance(raw_prec, str) and raw_prec:
            first_precision = raw_prec

    return KbDocChunk(
        tenant_id=chunk.tenant_id,
        kb_id=chunk.kb_id,
        doc_uid=chunk.doc_uid,
        doc_version=chunk.doc_version,
        build_uid=chunk.build_uid,
        chunk_uid=chunk.chunk_uid,
        chunk_index=chunk.chunk_index,
        node_id=chunk.node_id,
        parent_node_id=chunk.parent_node_id,
        doc_title=chunk.doc_title,
        doc_series=chunk.std_code,
        doc_year=chunk.doc_year,
        heading_path=heading_parts,
        page_no=chunk.page_start,
        bbox_precision=first_precision,
        bbox_json=list(chunk.prov_boxes),
        content_layer=ContentLayer.BODY.value,
        content_text=chunk.chunk_text,
        raw_text=chunk.raw_text,
        kv_header=None,
        tags_json=list(chunk.tag_facets),
        token_count=chunk.token_count,
        token_vector_json=dict(chunk.token_vector),
        content_hash=hashlib.sha256(chunk.chunk_text.encode("utf-8")).hexdigest(),
    )


async def fenced_update_document(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    expected_epoch: int,
    values: dict[str, Any],
) -> bool:
    """按防脑裂围栏代数原子更新文档主表，避免失联旧 Worker 覆盖新构建。

    Args:
        session: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        expected_epoch: 当前 Worker 持有的围栏代数。
        values: 待更新字段键值对。

    Returns:
        命中且恰好更新一行时返回 ``True``，围栏失效时返回 ``False``。
    """
    stmt = (
        update(KbDocument)
        .where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid == doc_uid,
            KbDocument.processing_epoch == expected_epoch,
        )
        .values(**values)
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await session.execute(stmt))
    return (result.rowcount or 0) == 1


def build_window_checkpoint_key(run_uid: str, window_idx: int) -> str:
    """构造单次入库执行的窗口检查点对象存储键。"""
    return f"checkpoints/{run_uid}/window_{window_idx}.json"


def build_page_preview_key(doc_uid: str, doc_version: int, page_no: int) -> str:
    """构造单页 PNG 预览缓存的对象存储键。"""
    return f"previews/{doc_uid}/v{doc_version}/page_{page_no}.png"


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


async def _is_storage_object_referenced(
    db: AsyncSession,
    *,
    storage: RustFSClient,
    bucket: str,
    object_key: str,
    exclude_lease_token_id: str | None = None,
) -> bool:
    """检查指定对象存储键是否仍被数据库中的有效文档、源版本、构建、表格记录或在途写租约引用。"""
    if not object_key:
        return False
    if bucket == storage.bucket_raw:
        if await raw_write_lease_registry.has_other_active_lease_distributed(object_key, exclude_token_id=exclude_lease_token_id):
            return True
        doc_hit = (
            await db.execute(
                select(KbDocument.id)
                .where(
                    KbDocument.raw_object_key == object_key,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        if doc_hit is not None:
            return True
        version_hit = (
            await db.execute(
                select(KbDocVersion.id).where(KbDocVersion.raw_object_key == object_key).limit(1),
            )
        ).scalar_one_or_none()
        if version_hit is not None:
            return True
        build_hit = (
            await db.execute(
                select(KbDocBuild.id).where(KbDocBuild.raw_object_key == object_key).limit(1),
            )
        ).scalar_one_or_none()
        return build_hit is not None

    if bucket == storage.bucket_docpack:
        doc_hit = (
            await db.execute(
                select(KbDocument.id)
                .where(
                    KbDocument.docpack_object_key == object_key,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        if doc_hit is not None:
            return True
        build_hit = (
            await db.execute(
                select(KbDocBuild.id).where(KbDocBuild.docpack_object_key == object_key).limit(1),
            )
        ).scalar_one_or_none()
        return build_hit is not None

    if bucket == storage.bucket_parquet:
        table_hit = (
            await db.execute(
                select(KbTableMeta.id).where(KbTableMeta.parquet_object_key == object_key).limit(1),
            )
        ).scalar_one_or_none()
        return table_hit is not None

    return False


async def _delete_storage_object_if_unreferenced(
    db: AsyncSession,
    *,
    storage: RustFSClient,
    bucket: str,
    object_key: str | None,
    exclude_lease_token_id: str | None = None,
) -> bool:
    """在确认数据库与在途写租约均无任何引用后补偿删除对象存储文件，绝不掩盖调用方原始异常。"""
    if not object_key:
        return False
    try:
        referenced = await _is_storage_object_referenced(
            db,
            storage=storage,
            bucket=bucket,
            object_key=object_key,
            exclude_lease_token_id=exclude_lease_token_id,
        )
        if db.in_transaction():
            await db.rollback()
        if referenced:
            return False
        return bool(await storage.delete_object(bucket, object_key))
    except Exception:  # noqa: BLE001
        logger.warning(f"对象存储补偿删除失败（交由后续孤儿回收兜底）: bucket={bucket}, key={object_key}")
        return False


async def _cleanup_run_checkpoints(
    storage: RustFSClient,
    checkpoint_keys: Collection[str],
) -> int:
    """在入库执行终态提交或取消后清理临时窗口检查点对象。"""
    cleaned = 0
    for cp_key in checkpoint_keys:
        if not cp_key:
            continue
        try:
            if await storage.delete_object(storage.bucket_docpack, cp_key):
                cleaned += 1
        except Exception:  # noqa: BLE001
            logger.debug(f"清理临时窗口检查点失败（交由后续孤儿回收兜底）: key={cp_key}")
    return cleaned


async def execute_claimed_ingest_run(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    worker_id: str = "worker-local",
    storage_client: RustFSClient | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    model_gateway: ModelGatewayClient | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    window_budget: WindowBudgetConfig | None = None,
    settings: BaseConfig | None = None,
    store: HybridChunkIndexStore | None = None,
    min_table_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
    is_cancelled_callback: Callable[[], Awaitable[bool] | bool] | None = None,
) -> dict[str, Any] | None:
    """认领文档独占执行权并完整运行入库流水线、切块与归档持久化、蓝绿切换及发件箱派发。

    Args:
        session: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        run_uid: 入库执行唯一标识。
        worker_id: 执行节点或任务标识。
        storage_client: 可选注入的 RustFS 对象存储客户端。
        opensearch_gateway: 可选注入的 OpenSearch 异步网关。
        model_gateway: 可选注入的模型网关客户端，用于入库向量化。
        vision_registry: 可选注入的视觉解析提供方注册中心。
        window_budget: 可选窗口化解析预算配置。
        settings: 可选应用配置实例。
        store: 可选混合切块索引存储实例。
        min_table_rows: 结构化大表导出列存双轨的最小有效数据行数阈值，默认 20。
        is_cancelled_callback: 可选额外协作取消探测回调（与数据库 CANCELLED 状态取逻辑或）。

    Returns:
        执行成功或协作取消时返回结果摘要字典；若因围栏被其他存活节点占用而无法认领则返回 ``None``。
    """
    cfg = settings or get_config()
    storage = _resolve_storage_client(storage_client, cfg)
    index_store = store or chunk_index_store

    claim_res = await claim_run(
        session,
        tenant_id=tenant_id,
        kb_id=kb_id,
        run_uid=run_uid,
        worker_owner=worker_id,
    )
    if claim_res.data is None or (not claim_res.applied and claim_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT):
        return None
    epoch = claim_res.data.run_epoch

    owned_gateway: ModelGatewayClient | None = None
    if vision_registry is not None:
        active_vision = vision_registry
    else:
        if cfg.KB_VISION_PROVIDERS and cfg.MODEL_GATEWAY_BASE_URL:
            owned_gateway = ModelGatewayClient.from_settings(cfg)
        active_vision = VisionProviderRegistry.from_settings(
            cfg,
            gateway=owned_gateway,
            storage=storage,
        )

    previous_active_version = 0
    previous_build_uid: str | None = None
    previous_lifecycle_status = DocumentLifecycleStatus.DRAFT.value
    previous_docpack_key: str | None = None
    doc_version = 1
    build_uid = ""
    release_code = ""
    written_docpack_key: str | None = None
    written_parquet_keys: list[str] = []
    saved_checkpoint_keys: set[str] = set()
    committed_build = False

    async def _compensate_uncommitted_artifacts() -> None:
        """在构建事务未提交前发生中止、围栏失效或异常时补偿清理未落库的归档包与列存对象。"""
        if committed_build:
            return
        if written_docpack_key:
            await _delete_storage_object_if_unreferenced(
                session,
                storage=storage,
                bucket=storage.bucket_docpack,
                object_key=written_docpack_key,
            )
        for parquet_key in written_parquet_keys:
            await _delete_storage_object_if_unreferenced(
                session,
                storage=storage,
                bucket=storage.bucket_parquet,
                object_key=parquet_key,
            )

    try:
        doc = (
            await session.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                ),
            )
        ).scalar_one_or_none()
        ingest_run = (
            await session.execute(
                select(KbIngestRun).where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == run_uid,
                ),
            )
        ).scalar_one_or_none()
        if doc is None or ingest_run is None:
            return None

        previous_active_version = int(doc.active_version or 0)
        previous_build_uid = doc.active_build_uid
        previous_lifecycle_status = str(doc.lifecycle_status)
        previous_docpack_key = doc.docpack_object_key
        doc_version = int(ingest_run.doc_version)
        generation = int(ingest_run.generation)
        build_uid = str(ingest_run.build_uid)
        release_code = str(ingest_run.release_code)
        effective_date = doc.effective_date
        doc_sha256 = str(doc.doc_sha256)
        raw_object_key = str(doc.raw_object_key)

        if ingest_run.run_status == IngestRunStatus.CANCELLED.value:
            raise RunCancelledError("入库执行在启动前已被标记为 CANCELLED")

        saved_checkpoint = dict(ingest_run.checkpoint_json or {})
        vision_policy = str(saved_checkpoint.get("vision_policy") or "strict")
        raw_caller_tags = saved_checkpoint.get("caller_tags")
        caller_tags = [str(tag) for tag in raw_caller_tags] if isinstance(raw_caller_tags, list) else []
        raw_precheck_warnings = saved_checkpoint.get("precheck_warnings")
        precheck_warnings = [dict(item) for item in raw_precheck_warnings if isinstance(item, dict)] if isinstance(raw_precheck_warnings, list) else []

        ingest_run.run_epoch = epoch
        ingest_run.run_status = IngestRunStatus.RUNNING.value
        ingest_run.current_stage = "loading_source"
        ingest_run.checkpoint_json = {
            **saved_checkpoint,
            "worker_id": worker_id,
            "epoch": epoch,
        }
        await session.commit()

        raw_bytes = await _storage_get_bytes(storage, storage.bucket_raw, raw_object_key)

        ingest_run.current_stage = "executing_pipeline"
        await session.commit()

        release = (
            await session.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == release_code,
                ),
            )
        ).scalar_one_or_none()
        if release is None:
            _, release = await ensure_default_binding(session, tenant_id, kb_id)

        pipeline_def = _resolve_ingest_pipeline_definition(
            release,
            doc.mime_type,
            filename=doc.title,
            raw_bytes=raw_bytes,
        )
        ensure_builtin_operators_registered()
        compiled = compile_pipeline(pipeline_def)

        source = SourceRef(
            filename=doc.title,
            mime_type=doc.mime_type,
            sha256=doc_sha256,
            size_bytes=len(raw_bytes),
            raw_bytes=raw_bytes,
            object_key=raw_object_key,
        )
        window_checkpoints: list[dict[str, Any]] = []
        latest_saved_window_idx: int | None = (
            int(saved_checkpoint["latest_window_checkpoint_idx"]) if isinstance(saved_checkpoint.get("latest_window_checkpoint_idx"), int) else None
        )

        async def _save_window_checkpoint(window_idx: int, state_payload: dict[str, Any]) -> None:
            nonlocal latest_saved_window_idx
            cp_key = build_window_checkpoint_key(run_uid, window_idx)
            cp_bytes = json.dumps(state_payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            await storage.put_object(
                storage.bucket_docpack,
                cp_key,
                cp_bytes,
                content_type="application/json",
            )
            saved_checkpoint_keys.add(cp_key)
            latest_saved_window_idx = window_idx
            current_cp = dict(ingest_run.checkpoint_json or {})
            current_cp["latest_window_checkpoint_idx"] = window_idx
            current_cp["latest_window_checkpoint_key"] = cp_key
            ingest_run.checkpoint_json = current_cp

        async def _load_latest_window_checkpoint() -> dict[str, Any] | None:
            candidate_idx: int | None = None
            probe_start = latest_saved_window_idx if latest_saved_window_idx is not None and latest_saved_window_idx >= 0 else 0

            # 从已记录索引或 0 向前探测最新存在的窗口检查点，容忍 S3 写入后 PG 尚未提交的崩溃边界。
            if await storage.exists(storage.bucket_docpack, build_window_checkpoint_key(run_uid, probe_start)):
                candidate_idx = probe_start
                next_idx = probe_start + 1
                while await storage.exists(storage.bucket_docpack, build_window_checkpoint_key(run_uid, next_idx)):
                    candidate_idx = next_idx
                    next_idx += 1
            elif probe_start > 0:
                for back_idx in range(probe_start - 1, -1, -1):
                    if await storage.exists(storage.bucket_docpack, build_window_checkpoint_key(run_uid, back_idx)):
                        candidate_idx = back_idx
                        break

            if candidate_idx is None:
                return None

            raw_cp = await storage.get_object(
                storage.bucket_docpack,
                build_window_checkpoint_key(run_uid, candidate_idx),
            )
            parsed = json.loads(raw_cp.decode("utf-8"))
            if isinstance(parsed, dict):
                return parsed
            return None

        async def _is_cancelled() -> bool:
            if is_cancelled_callback is not None:
                cb_result = is_cancelled_callback()
                if bool(await cb_result) if inspect.isawaitable(cb_result) else bool(cb_result):
                    return True
            current_status = (
                await session.execute(
                    select(KbIngestRun.run_status).where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.run_uid == run_uid,
                    ),
                )
            ).scalar_one_or_none()
            return current_status == IngestRunStatus.CANCELLED.value

        async def _vision_resolver(
            page_no: int,
            page_bytes: bytes,
            page_mime: str,
            *,
            prefer_layout: bool = False,
            model_ver: str = "",
        ) -> VisionResolvedPage | None:
            if not active_vision.is_available():
                return None
            vision_result = await active_vision.parse_page_with_fallback(
                page_bytes,
                page_no=page_no,
                mime_type=page_mime,
                prefer_layout=prefer_layout,
                model_ver=model_ver,
            )
            return VisionResolvedPage(
                page_no=vision_result.page_no,
                text=vision_result.text,
                tables=_normalize_vision_tables(vision_result.tables),
                bbox_precision=vision_result.bbox_precision,
                degraded=vision_result.degraded,
                provider_kind=vision_result.provider_kind.value,
                cached=vision_result.cached,
            )

        async def _on_heartbeat(checkpoint: dict[str, Any] | None = None) -> None:
            next_cp: dict[str, Any] | None = None
            if checkpoint is not None:
                current_cp = dict(ingest_run.checkpoint_json or {})
                current_cp["pipeline_name"] = compiled.name
                current_cp["compiled_digest"] = compiled.compiled_digest
                if checkpoint.get("page_end") is not None:
                    current_cp["vision_last_window_page"] = checkpoint.get("page_end")
                next_cp = current_cp
            await renew_lease_and_progress(
                session,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                worker_owner=worker_id,
                expected_epoch=epoch,
                checkpoint_json=next_cp,
            )

        async def _on_window_checkpoint(checkpoint: dict[str, Any]) -> None:
            cp_copy = dict(checkpoint)
            window_checkpoints.append(cp_copy)
            current_cp = dict(ingest_run.checkpoint_json or {})
            current_cp["pipeline_name"] = compiled.name
            current_cp["compiled_digest"] = compiled.compiled_digest
            current_cp["window_checkpoints"] = list(window_checkpoints)
            current_cp["last_window_page"] = cp_copy.get("page_end")
            await renew_lease_and_progress(
                session,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                worker_owner=worker_id,
                expected_epoch=epoch,
                checkpoint_json=current_cp,
            )

        async def _ontology_link_port(
            chunks: list[ChunkRecord],
            context: dict[str, Any],
        ) -> dict[str, dict[str, list[str]]]:
            del context
            return await link_chunks_to_ontology(
                session,
                tenant_id=tenant_id,
                kb_id=kb_id,
                chunks=chunks,
            )

        ingest_handlers = build_ingest_handlers(
            doc_title=doc.title,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            vision_policy=vision_policy,
            caller_tags=caller_tags,
            vision_resolver=_vision_resolver if active_vision.is_available() else None,
            vision_registry=active_vision,
            window_budget=window_budget,
            on_window_checkpoint=_on_window_checkpoint,
            save_window_checkpoint=_save_window_checkpoint,
            load_latest_window_checkpoint=_load_latest_window_checkpoint,
            is_cancelled=_is_cancelled,
        )
        exec_context: dict[str, Any] = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "doc_uid": doc.doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "worker_id": worker_id,
            "vision_policy": vision_policy,
            "max_vision_elements": int(getattr(cfg, "MODEL_VISION_MAX_ELEMENTS_PER_DOC", 48)),
            "max_vlm_elements": int(getattr(cfg, "MODEL_VISION_MAX_VLM_ELEMENTS_PER_DOC", 24)),
            "on_heartbeat": _on_heartbeat,
            "on_window_checkpoint": _on_window_checkpoint,
            "save_window_checkpoint": _save_window_checkpoint,
            "load_latest_window_checkpoint": _load_latest_window_checkpoint,
            "is_cancelled": _is_cancelled,
            "ontology_link_port": _ontology_link_port,
        }
        bundle, traces = await execute_pipeline(
            compiled=compiled,
            initial_input=source,
            handlers=ingest_handlers,
            context=exec_context,
        )
        if await _is_cancelled():
            raise RunCancelledError("入库执行在流水线完成后检测到取消信号，中止蓝绿切换与索引落盘")
        dom: UnifiedDOM = bundle["dom"]
        chunks: list[ChunkRecord] = list(bundle["chunks"])
        visible_root_nodes = [node for node in dom.root_nodes if node.layer not in {ContentLayer.INVISIBLE, ContentLayer.NOTES}]
        h1_section_nodes = [node for node in visible_root_nodes if node.kind in {"heading", "section"} and node.title.strip()]
        tagging_sections = h1_section_nodes if h1_section_nodes else visible_root_nodes
        five_dim_headings = (
            [node.title.strip() for node in h1_section_nodes] if h1_section_nodes else [node.title.strip() for node in visible_root_nodes if node.title.strip()]
        )
        five_dim_excerpt = chunks[0].raw_text[:800] if chunks else ""

        tagging_gateway: ModelGatewayClient | None = None
        if cfg.KB_LLM_TAGGING_ENABLED or not cfg.KB_OFFLINE_STRICT:
            if model_gateway is not None:
                tagging_gateway = model_gateway
            elif owned_gateway is not None:
                tagging_gateway = owned_gateway
            elif cfg.MODEL_GATEWAY_BASE_URL:
                owned_gateway = ModelGatewayClient.from_settings(cfg)
                tagging_gateway = owned_gateway

        five_dim_result = await tag_document_with_llm_skeleton(
            title=dom.doc_title,
            headings=five_dim_headings,
            sample_excerpt=five_dim_excerpt,
            tenant_id=tenant_id,
            kb_id=kb_id,
            sections=tagging_sections,
            std_series_key=dom.std_series_key,
            model_gateway=tagging_gateway,
            model_name=cfg.MODEL_LLM_NAME or "llm-tagging-default",
        )
        for dim_name, dim_values in five_dim_result.document_tags.items():
            existing_dim_values = list(dom.tags.get(dim_name, []))
            for dim_val in dim_values:
                if dim_val not in existing_dim_values:
                    existing_dim_values.append(dim_val)
            dom.tags[dim_name] = existing_dim_values

        five_dim_facets = flatten_five_dim_facets(five_dim_result.document_tags)
        section_facets_by_heading: dict[str, list[str]] = {}
        section_facets_by_node_id: dict[str, list[str]] = {}
        if h1_section_nodes:
            sec_by_root_id = {sec.node_id: sec for sec in five_dim_result.sections if sec.node_id}
            for sec in five_dim_result.sections:
                sec_heading = sec.heading.strip()
                if sec_heading and sec_heading not in section_facets_by_heading:
                    section_facets_by_heading[sec_heading] = list(sec.tag_facets)
            for h1_node in h1_section_nodes:
                matched_sec = sec_by_root_id.get(h1_node.node_id)
                if matched_sec is not None:
                    for descendant_id in _index_subtree_node_ids(h1_node):
                        section_facets_by_node_id[descendant_id] = list(matched_sec.tag_facets)

        caller_facet_set = _normalize_caller_tag_facets(caller_tags)
        doc_title_clean = dom.doc_title.strip()
        for chunk in chunks:
            matched_section_facets: list[str] | None = None
            if h1_section_nodes:
                matched_section_facets = section_facets_by_node_id.get(chunk.node_id)
                if matched_section_facets is None and chunk.parent_node_id:
                    matched_section_facets = section_facets_by_node_id.get(chunk.parent_node_id)
                if matched_section_facets is None and chunk.heading_path:
                    path_parts = [part.strip() for part in chunk.heading_path.split(" > ") if part.strip()]
                    if len(path_parts) >= 2 and path_parts[0] == doc_title_clean:
                        matched_section_facets = section_facets_by_heading.get(path_parts[1])
                    if matched_section_facets is None:
                        for part in path_parts:
                            if part != doc_title_clean and part in section_facets_by_heading:
                                matched_section_facets = section_facets_by_heading[part]
                                break

            if matched_section_facets is not None:
                preserved_facets = [facet for facet in chunk.tag_facets if facet in caller_facet_set or facet.split(":", 1)[0] not in FIVE_TAG_DIMENSIONS]
                for facet in matched_section_facets:
                    if facet not in preserved_facets:
                        preserved_facets.append(facet)
                chunk.tag_facets[:] = preserved_facets
            else:
                for facet in five_dim_facets:
                    if facet not in chunk.tag_facets:
                        chunk.tag_facets.append(facet)
        operator_metrics = bundle.get("operator_metrics") if isinstance(bundle.get("operator_metrics"), dict) else {}
        vision_metrics = dict(
            exec_context.get("_vision_metrics") or operator_metrics.get("vision") or operator_metrics.get("vision_metrics") or {},
        )
        repair_metrics = dict(
            exec_context.get("_repair_metrics") or operator_metrics.get("repair") or operator_metrics.get("repair_metrics") or {},
        )
        ontology_metrics = dict(
            exec_context.get("_ontology_metrics") or operator_metrics.get("ontology") or operator_metrics.get("ontology_metrics") or {},
        )
        operator_traces = [trace.to_dict() for trace in traces]
        all_warnings: list[dict[str, Any]] = [*precheck_warnings, *dom.warnings]

        renew_res = await renew_lease_and_progress(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            run_uid=run_uid,
            worker_owner=worker_id,
            expected_epoch=epoch,
        )
        still_owner = renew_res.applied
        if not still_owner:
            logger.warning(
                f"入库执行围栏已易主，放弃落盘: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, epoch={epoch}",
            )
            return None

        if await _is_cancelled():
            raise RunCancelledError("入库执行在归档落盘前检测到取消信号，中止提交")

        stage_cas_result = cast(
            CursorResult[Any],
            await session.execute(
                update(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == run_uid,
                    KbIngestRun.run_status != IngestRunStatus.CANCELLED.value,
                )
                .values(current_stage="persisting_bundle")
                .execution_options(synchronize_session="fetch"),
            ),
        )
        if (stage_cas_result.rowcount or 0) != 1:
            await session.rollback()
            raise RunCancelledError("入库执行切换 persisting_bundle 阶段时检测到任务已取消")
        await session.commit()

        docpack_object_key = RustFSClient.build_docpack_key(doc_sha256, doc.doc_uid, doc_version, build_uid)
        tree_payload: dict[str, Any] = {
            "doc_title": dom.doc_title,
            "std_series_key": dom.std_series_key,
            "std_year": dom.std_year,
            "is_draft": dom.is_draft,
            "root_nodes": [node.to_tree_dict() for node in dom.root_nodes],
            "page_probes": [asdict(probe) for probe in dom.page_probes],
        }
        dom_archive_payload: dict[str, Any] = {
            **tree_payload,
            "total_tokens": dom.total_tokens,
            "tags": dom.tags,
            "relations": [
                {
                    "rel_type": rel.rel_type.value,
                    "dst_std_key": rel.dst_std_key,
                    "dst_year": rel.dst_year,
                    "dst_clause": rel.dst_clause,
                    "src_node_id": rel.src_node_id,
                }
                for rel in dom.relations
            ],
            "warnings": all_warnings,
        }
        chunks_archive_payload = [_serialize_chunk(chunk) for chunk in chunks]
        docpack_manifest: dict[str, Any] = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "doc_uid": doc.doc_uid,
            "doc_version": doc_version,
            "generation": generation,
            "build_uid": build_uid,
            "release_code": release_code,
            "doc_sha256": doc_sha256,
            "title": doc.title,
            "mime_type": doc.mime_type,
            "raw_object_key": raw_object_key,
            "docpack_object_key": docpack_object_key,
            "chunk_count": len(chunks),
            "total_tokens": dom.total_tokens,
            "warning_count": len(all_warnings),
            "created_at": shanghai_now().isoformat(),
        }
        table_entries = _collect_table_html_entries(dom)
        extra_docpack_entries: dict[str, bytes] = dict(table_entries or {})

        stream_assets = exec_context.get("_stream_assets")
        if isinstance(stream_assets, dict):
            for asset_id, asset in stream_assets.items():
                img_bytes = getattr(asset, "image_bytes", b"")
                if not img_bytes:
                    continue
                filename = str(getattr(asset, "filename", "") or f"{asset_id}.png")
                extra_docpack_entries[f"assets/{filename}"] = img_bytes

        zip_bytes = await asyncio.to_thread(
            build_indexed_zip64_docpack,
            manifest=docpack_manifest,
            dom_payload=dom_archive_payload,
            chunks_payload=chunks_archive_payload,
            extra_entries=extra_docpack_entries or None,
        )
        await storage.put_object(
            storage.bucket_docpack,
            docpack_object_key,
            zip_bytes,
            content_type="application/zip",
        )
        written_docpack_key = docpack_object_key

        # 持久化切块到 kb_doc_chunks（支持同一 build_uid 重试幂等覆盖）。
        await session.execute(
            delete(KbDocChunk).where(
                KbDocChunk.tenant_id == tenant_id,
                KbDocChunk.kb_id == kb_id,
                KbDocChunk.doc_uid == doc.doc_uid,
                KbDocChunk.build_uid == build_uid,
            ),
        )
        for chunk in chunks:
            session.add(_build_chunk_orm_row(chunk))

        persisted_tables = await persist_structured_tables_for_build(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            dom=dom,
            chunks=chunks,
            storage=storage,
            min_rows=min_table_rows,
        )
        written_parquet_keys = [str(item["parquet_object_key"]) for item in persisted_tables if isinstance(item, dict) and item.get("parquet_object_key")]

        target_lifecycle, superseded_by_uid = await _check_pending_tombstones(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dom=dom,
        )

        await _process_relations_and_lineage(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc=doc,
            build_uid=build_uid,
            dom=dom,
            effective_date=effective_date,
        )
        await _upsert_canonical_tags(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            tags=dom.tags,
        )

        existing_build = (
            await session.execute(
                select(KbDocBuild).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.doc_uid == doc.doc_uid,
                    KbDocBuild.doc_version == doc_version,
                    KbDocBuild.generation == generation,
                    KbDocBuild.build_uid == build_uid,
                ),
            )
        ).scalar_one_or_none()
        build_manifest = {
            "title": doc.title,
            "mime_type": doc.mime_type,
            "doc_sha256": doc_sha256,
            "release_code": release_code,
            "chunk_count": len(chunks),
            "table_count": len(persisted_tables),
            "docpack_object_key": docpack_object_key,
            "caller_tags": caller_tags,
            "directory_id": str(saved_checkpoint.get("directory_id") or ""),
        }
        if existing_build is not None:
            existing_build.build_uid = build_uid
            existing_build.raw_object_key = raw_object_key
            existing_build.docpack_object_key = docpack_object_key
            existing_build.chunk_count = len(chunks)
            existing_build.manifest_json = build_manifest
        else:
            session.add(
                KbDocBuild(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc.doc_uid,
                    doc_version=doc_version,
                    generation=generation,
                    build_uid=build_uid,
                    raw_object_key=raw_object_key,
                    docpack_object_key=docpack_object_key,
                    chunk_count=len(chunks),
                    manifest_json=build_manifest,
                ),
            )

        existing_tree = (
            await session.execute(
                select(KbDocTree).where(
                    KbDocTree.doc_uid == doc.doc_uid,
                    KbDocTree.doc_version == doc_version,
                    KbDocTree.build_uid == build_uid,
                ),
            )
        ).scalar_one_or_none()
        if existing_tree is not None:
            existing_tree.tree_json = tree_payload
            existing_tree.total_tokens = dom.total_tokens
            existing_tree.warnings_json = all_warnings
        else:
            session.add(
                KbDocTree(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc.doc_uid,
                    doc_version=doc_version,
                    build_uid=build_uid,
                    tree_json=tree_payload,
                    total_tokens=dom.total_tokens,
                    warnings_json=all_warnings,
                ),
            )

        has_vision_degraded = any(item.get("code") == "VISION_DEGRADED" for item in all_warnings)
        has_degradation = has_vision_degraded or bool(all_warnings)
        final_ingest_status = DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value if has_degradation else DocumentIngestStatus.COMPLETED.value
        final_run_status = IngestRunStatus.SUCCEEDED.value
        final_outcome = IngestOutcome.DEGRADED.value if has_degradation else IngestOutcome.NORMAL.value

        # 暂存蓝绿目标版本到 Outbox 载荷：在 UPSERT_INDEX 确认前保留既有 active_version/active_build_uid 避免检索黑窗。
        previous_active_version = int(doc.active_version or 0)
        previous_build_uid = doc.active_build_uid
        previous_lifecycle_status = str(doc.lifecycle_status)

        doc_update_values: dict[str, Any] = {
            "std_series_key": dom.std_series_key,
            "std_year": dom.std_year,
            "ingest_status": final_ingest_status,
            "heartbeat_time": None,
        }
        if superseded_by_uid is not None:
            doc_update_values["superseded_by_doc_uid"] = superseded_by_uid

        if await _is_cancelled():
            await session.rollback()
            raise RunCancelledError("入库执行在最终提交与发件箱入队前检测到取消信号，中止提交")

        fenced_ok = await fenced_update_document(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            expected_epoch=int(doc.processing_epoch or 0),
            values=doc_update_values,
        )
        if not fenced_ok:
            await session.rollback()
            await _compensate_uncommitted_artifacts()
            logger.warning(
                f"蓝绿切换围栏校验失败，回滚旧 Worker 提交: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, epoch={epoch}",
            )
            return None

        final_checkpoint: dict[str, Any] = {
            "worker_id": worker_id,
            "epoch": epoch,
            "pipeline_name": compiled.name,
            "compiled_digest": compiled.compiled_digest,
            "chunk_count": len(chunks),
            "table_count": len(persisted_tables),
            "warning_count": len(all_warnings),
            "lifecycle_status": target_lifecycle,
            "docpack_object_key": docpack_object_key,
            "window_checkpoints": list(window_checkpoints),
            "operator_traces": operator_traces,
            "vision_metrics": vision_metrics,
            "repair_metrics": repair_metrics,
            "ontology_metrics": ontology_metrics,
        }
        if window_checkpoints:
            final_checkpoint["last_window_page"] = window_checkpoints[-1].get("page_end")

        cas_run_result = cast(
            CursorResult[Any],
            await session.execute(
                update(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == run_uid,
                    KbIngestRun.run_status != IngestRunStatus.CANCELLED.value,
                )
                .values(
                    run_status=final_run_status,
                    outcome=final_outcome,
                    current_stage="completed",
                    error_code=None,
                    error_detail=None,
                    checkpoint_json=final_checkpoint,
                )
                .execution_options(synchronize_session="fetch"),
            ),
        )
        if (cas_run_result.rowcount or 0) != 1:
            await session.rollback()
            raise RunCancelledError("入库执行最终提交 CAS 检测到任务已被取消，已回滚并中止发件箱入队")

        outbox_payload: dict[str, Any] = {
            "doc_uid": doc.doc_uid,
            "doc_version": doc_version,
            "build_uid": build_uid,
            "target_version": doc_version,
            "target_build_uid": build_uid,
            "previous_version": previous_active_version,
            "previous_build_uid": previous_build_uid,
            "chunk_count": len(chunks),
            "lifecycle_status": target_lifecycle,
            "docpack_object_key": docpack_object_key,
        }
        if superseded_by_uid is not None:
            outbox_payload["superseded_by_doc_uid"] = superseded_by_uid

        outbox_event = await enqueue_outbox_event(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            dedup_key=deterministic_uuid5(
                "outbox",
                tenant_id,
                kb_id,
                doc.doc_uid,
                doc_version,
                build_uid,
                OutboxEventType.UPSERT_INDEX.value,
            ),
            event_type=OutboxEventType.UPSERT_INDEX,
            payload=outbox_payload,
            auto_commit=False,
        )

        await session.commit()
        committed_build = True
        if saved_checkpoint_keys:
            await _cleanup_run_checkpoints(storage, saved_checkpoint_keys)
    except RunCancelledError as exc:
        await session.rollback()
        await _compensate_uncommitted_artifacts()
        if saved_checkpoint_keys:
            await _cleanup_run_checkpoints(storage, saved_checkpoint_keys)
        await session.execute(
            update(KbIngestRun)
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            )
            .values(
                run_status=IngestRunStatus.CANCELLED.value,
                current_stage="cancelled",
                error_code="RUN_CANCELLED",
                error_detail=str(exc.detail)[:2000],
            ),
        )
        await fenced_update_document(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            expected_epoch=epoch,
            values={
                "ingest_status": DocumentIngestStatus.FAILED.value,
                "heartbeat_time": None,
            },
        )
        await session.commit()
        logger.info(
            f"文档入库执行已协作取消（未翻转生效版本）: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, run_uid={run_uid}",
        )
        return {
            "http_status": 200,
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "release_code": release_code,
            "doc_version": doc_version,
            "active_version": previous_active_version,
            "active_build_uid": previous_build_uid,
            "lifecycle_status": previous_lifecycle_status,
            "ingest_status": DocumentIngestStatus.FAILED.value,
            "run_status": IngestRunStatus.CANCELLED.value,
            "cancelled": True,
            "chunk_count": 0,
            "warnings": [],
            "docpack_object_key": previous_docpack_key,
            "outbox_acked": False,
            "idempotent_hit": False,
        }
    except asyncio.CancelledError:
        await session.rollback()
        await _compensate_uncommitted_artifacts()
        await fenced_update_document(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            expected_epoch=epoch,
            values={
                "ingest_status": DocumentIngestStatus.QUEUED.value,
                "heartbeat_time": None,
            },
        )
        await session.execute(
            update(KbIngestRun)
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
                KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            )
            .values(
                run_status=IngestRunStatus.QUEUED.value,
                current_stage="queued",
            ),
        )
        await session.commit()
        raise
    except Exception as exc:
        await session.rollback()
        await _compensate_uncommitted_artifacts()
        error_code = str(getattr(exc, "custom_code", "INGEST_ERROR"))
        error_detail = str(exc)[:2000]
        await session.execute(
            update(KbIngestRun)
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
                KbIngestRun.run_status != IngestRunStatus.CANCELLED.value,
            )
            .values(
                run_status=IngestRunStatus.FAILED.value,
                error_code=error_code,
                error_detail=error_detail,
            ),
        )
        await fenced_update_document(
            session,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            expected_epoch=epoch,
            values={
                "ingest_status": DocumentIngestStatus.FAILED.value,
                "heartbeat_time": None,
            },
        )
        await session.commit()
        logger.exception(
            f"文档入库执行失败: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, run_uid={run_uid}",
        )
        raise
    finally:
        if owned_gateway is not None:
            await owned_gateway.close()

    dispatch_result = await dispatch_single_outbox_event(
        session,
        outbox_event,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        index_store=index_store,
        settings=cfg,
    )
    promoted = bool(dispatch_result.get("acked"))
    if promoted:
        doc_row = (
            await session.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                ),
            )
        ).scalar_one_or_none()
        if doc_row is not None and doc_row.lifecycle_status != DocumentLifecycleStatus.DELETED.value and doc_version >= int(doc_row.active_version or 0):
            promote_values: dict[str, Any] = {
                "active_version": doc_version,
                "active_build_uid": build_uid,
                "docpack_object_key": docpack_object_key,
            }
            if doc_row.lifecycle_status == DocumentLifecycleStatus.DRAFT.value or target_lifecycle == DocumentLifecycleStatus.ABOLISHED.value:
                promote_values["lifecycle_status"] = target_lifecycle
            if superseded_by_uid is not None:
                promote_values["superseded_by_doc_uid"] = superseded_by_uid
            await session.execute(
                update(KbDocument)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                )
                .values(**promote_values),
            )
            if previous_build_uid and previous_build_uid != build_uid:
                await enqueue_outbox_event(
                    session,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=max(1, previous_active_version),
                    build_uid=previous_build_uid,
                    dedup_key=deterministic_uuid5(
                        "outbox",
                        tenant_id,
                        kb_id,
                        doc_uid,
                        max(1, previous_active_version),
                        previous_build_uid,
                        OutboxEventType.DELETE_VERSION.value,
                    ),
                    event_type=OutboxEventType.DELETE_VERSION,
                    payload={
                        "doc_uid": doc_uid,
                        "previous_build_uid": previous_build_uid,
                        "superseded_by_build_uid": build_uid,
                        "keep_build_uid": build_uid,
                        "reason": "blue_green_superseded",
                    },
                    auto_commit=False,
                )
            await session.commit()
            index_store.delete_document_builds(tenant_id, kb_id, doc_uid, keep_build_uid=build_uid)

    return {
        "http_status": 200,
        "doc_uid": doc_uid,
        "run_uid": run_uid,
        "build_uid": build_uid,
        "release_code": release_code,
        "doc_version": doc_version,
        "active_version": doc_version if promoted else previous_active_version,
        "active_build_uid": build_uid if promoted else previous_build_uid,
        "lifecycle_status": target_lifecycle if promoted else previous_lifecycle_status,
        "ingest_status": final_ingest_status,
        "run_status": final_run_status,
        "chunk_count": len(chunks),
        "table_count": len(persisted_tables),
        "warnings": all_warnings,
        "docpack_object_key": docpack_object_key,
        "outbox_acked": promoted,
        "idempotent_hit": False,
    }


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
    active_version = int(doc.active_version) if doc is not None else 0
    lifecycle_status = doc.lifecycle_status if doc is not None else DocumentLifecycleStatus.DRAFT.value
    ingest_status = doc.ingest_status if doc is not None else DocumentIngestStatus.QUEUED.value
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
        precheck_warnings = precheck_upload_file(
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
        precheck_warnings = precheck_upload(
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
    )

    # 显式传入 Idempotency-Key 时在写 RustFS 之前先做快速幂等与冲突核验，避免无谓对象写入
    if cleaned_submission_key is not None:
        existing_sub = (
            await db.execute(
                select(KbIngestSubmission).where(
                    KbIngestSubmission.tenant_id == tenant_id,
                    KbIngestSubmission.kb_id == kb_id,
                    KbIngestSubmission.submission_key == cleaned_submission_key,
                ),
            )
        ).scalar_one_or_none()
        if existing_sub is None:
            cross_kb_sub = (
                await db.execute(
                    select(KbIngestSubmission.kb_id)
                    .where(
                        KbIngestSubmission.tenant_id == tenant_id,
                        KbIngestSubmission.submission_key == cleaned_submission_key,
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()
            if cross_kb_sub is not None and str(cross_kb_sub) != kb_id:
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
    if (
        existing_doc is not None
        and latest_run is not None
        and existing_doc.active_version == latest_run.doc_version
        and existing_doc.active_build_uid == latest_run.build_uid
    ):
        latest_build = (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.build_uid == existing_doc.active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        latest_tree = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.doc_uid == existing_doc.doc_uid,
                    KbDocTree.build_uid == existing_doc.active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        return {
            "http_status": 200,
            "submission_key": effective_submission_key,
            "doc_uid": existing_doc.doc_uid,
            "run_uid": latest_run.run_uid,
            "build_uid": existing_doc.active_build_uid,
            "release_code": latest_run.release_code,
            "doc_version": int(existing_doc.latest_version),
            "active_version": int(existing_doc.active_version),
            "lifecycle_status": existing_doc.lifecycle_status,
            "ingest_status": existing_doc.ingest_status,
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

    raw_object_key = RustFSClient.build_raw_key(doc_sha256)
    lease_token = await raw_write_lease_registry.acquire_distributed(
        raw_object_key,
        ttl_seconds=float(cfg.KB_RAW_OBJECT_LEASE_GRACE_SECONDS),
    )
    try:
        raw_already_existed = await storage.exists(storage.bucket_raw, raw_object_key)
        if raw_file_path is not None:
            await storage.put_file(
                storage.bucket_raw,
                raw_object_key,
                raw_file_path,
                content_type=mime_type,
            )
        else:
            if resolved_raw_bytes is None:
                raise RuntimeError("resolved_raw_bytes 不能为空")
            await storage.put_object(
                storage.bucket_raw,
                raw_object_key,
                resolved_raw_bytes,
                content_type=mime_type,
            )

        try:
            if binding_release_code is None or binding_generation is None:
                ensured_binding, _release = await ensure_default_binding(db, tenant_id, kb_id)
                binding_release_code = str(ensured_binding.active_release_code)
                binding_generation = int(ensured_binding.active_generation)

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
                auto_commit=True,
            )
        except Exception:
            await db.rollback()
            if not raw_already_existed:
                await _delete_storage_object_if_unreferenced(
                    db,
                    storage=storage,
                    bucket=storage.bucket_raw,
                    object_key=raw_object_key,
                    exclude_lease_token_id=lease_token.token_id,
                )
            raise
    finally:
        await raw_write_lease_registry.release_distributed(lease_token)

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
            KbIngestRun.build_uid,
            KbIngestRun.run_status,
            KbIngestRun.error_code,
            KbIngestRun.error_detail,
            KbDocBuild.chunk_count,
            KbDocTree.warnings_json,
        )
        .select_from(KbIngestRun)
        .join(KbDocument, KbDocument.doc_uid == KbIngestRun.doc_uid)
        .outerjoin(KbDocBuild, KbDocBuild.build_uid == KbIngestRun.build_uid)
        .outerjoin(KbDocTree, KbDocTree.build_uid == KbIngestRun.build_uid)
        .where(
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
        )
    )
    delay = 0.05
    while True:
        async with db_session.AsyncSessionLocal() as poll_db:
            snapshot = (await poll_db.execute(query)).one_or_none()
        if snapshot is None:
            raise CustomException(
                status_code=404,
                detail=f"入库任务不存在: run_uid={run_uid}",
                custom_code=40401,
            )
        active_version = int(snapshot.active_version)
        active_build_uid = snapshot.active_build_uid
        lifecycle_status = snapshot.lifecycle_status
        ingest_status = snapshot.ingest_status
        run_build_uid = snapshot.build_uid
        run_status = snapshot.run_status
        error_code = snapshot.error_code
        error_detail = snapshot.error_detail
        chunk_count = int(snapshot.chunk_count or 0)
        warnings_json = list(snapshot.warnings_json) if snapshot.warnings_json else precheck_warnings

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
        if run_status == IngestRunStatus.SUCCEEDED.value and run_build_uid is not None and active_build_uid == run_build_uid:
            return {
                **receipt,
                "http_status": 200,
                "chunk_count": chunk_count,
                "warnings": warnings_json,
            }
        remaining = deadline - loop.time()
        if remaining <= 0:
            return receipt
        await asyncio.sleep(min(delay, remaining))
        delay = min(0.5, delay * 2)


async def get_document_detail(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
) -> dict[str, Any]:
    """按租户与知识库隔离范围查询单篇文档热状态详情。"""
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
    cp = dict(latest_run.checkpoint_json or {}) if latest_run is not None else {}
    pointer = (
        await db.execute(
            select(KbActivePointer)
            .where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
            )
            .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
            .limit(1),
        )
    ).scalar_one_or_none()
    resolved_active_build_uid = (pointer.active_build_uid if pointer is not None and pointer.active_build_uid else None) or doc.active_build_uid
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
    if resolved_docpack_key is None:
        resolved_docpack_key = doc.docpack_object_key
    resolved_ingest_status = (
        derive_document_ingest_status(latest_run, active_version=int(doc.active_version or 0)) if latest_run is not None else doc.ingest_status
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
        "active_version": int(doc.active_version),
        "active_build_uid": resolved_active_build_uid,
        "lifecycle_status": doc.lifecycle_status,
        "effective_date": doc.effective_date.isoformat() if doc.effective_date is not None else None,
        "superseded_by_doc_uid": doc.superseded_by_doc_uid,
        "ingest_status": resolved_ingest_status,
        "processing_epoch": int(doc.processing_epoch),
        "crash_count": int(doc.crash_count),
        "docpack_object_key": resolved_docpack_key,
        "latest_run_uid": latest_run.run_uid if latest_run is not None else None,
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
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """按租户与知识库隔离范围读取文档原始上传文件字节流。"""
    active = (
        await db.execute(
            select(KbDocument, KbDocBuild)
            .join(
                KbActivePointer,
                (KbActivePointer.tenant_id == KbDocument.tenant_id)
                & (KbActivePointer.kb_id == KbDocument.kb_id)
                & (KbActivePointer.doc_uid == KbDocument.doc_uid),
            )
            .join(KbDocBuild, KbDocBuild.build_uid == KbActivePointer.active_build_uid)
            .where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
                KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.doc_uid == doc_uid,
            )
            .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
            .limit(1),
        )
    ).one_or_none()
    if active is None:
        active = (
            await db.execute(
                select(KbDocument, KbDocBuild)
                .join(KbDocBuild, KbDocBuild.build_uid == KbDocument.active_build_uid)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.doc_uid == doc_uid,
                    KbDocBuild.doc_version == KbDocument.active_version,
                ),
            )
        ).one_or_none()
    if active is None:
        raise CustomException(
            status_code=404,
            detail=f"文档原件不存在: doc_uid={doc_uid}",
            custom_code=40404,
        )
    doc, build = active
    manifest = build.manifest_json or {}
    cfg = settings or get_config()
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        raw_bytes = await storage.get_object(storage.bucket_raw, build.raw_object_key)
    except FileNotFoundError as exc:
        raise CustomException(
            status_code=404,
            detail=f"文档原件对象不存在: doc_uid={doc_uid}",
            custom_code=40404,
        ) from exc
    return {
        "content": raw_bytes,
        "media_type": manifest.get("mime_type") or doc.mime_type or "application/octet-stream",
        "filename": manifest.get("title") or doc.title or f"{doc.doc_uid}.bin",
    }


async def get_document_dom(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
) -> dict[str, Any]:
    """查询文档当前生效构建的统一 DOM 导航目录树与解析告警。"""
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

    tree_stmt = select(KbDocTree).where(
        KbDocTree.tenant_id == tenant_id,
        KbDocTree.kb_id == kb_id,
        KbDocTree.doc_uid == doc_uid,
    )
    tree_stmt = tree_stmt.where(KbDocTree.build_uid == doc.active_build_uid) if doc.active_build_uid else tree_stmt.order_by(KbDocTree.id.desc()).limit(1)

    tree = (await db.execute(tree_stmt)).scalar_one_or_none()
    if tree is None:
        raise CustomException(
            status_code=404,
            detail=f"文档 DOM 目录树尚未生成: doc_uid={doc_uid}",
            custom_code=40402,
        )
    return {
        "doc_uid": tree.doc_uid,
        "doc_version": int(tree.doc_version),
        "build_uid": tree.build_uid,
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
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """通过 HTTP Range 随机访问读取文档 Indexed ZIP64 归档包目录或单个条目。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        entry_name: 可选目标归档条目名（如 ``dom.json``、``chunks.json``、``tables/n2.html``）。
        storage_client: 可选注入的 RustFS 对象存储客户端。
        settings: 可选应用配置实例。

    Returns:
        包含归档索引条目列表及可选单条目解码内容的响应字典。

    Raises:
        CustomException: 当文档、归档包或目标条目不存在（404）或条目名非法（400）时抛出。
    """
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

    docpack_key = doc.docpack_object_key
    if not docpack_key:
        raise CustomException(
            status_code=404,
            detail=f"文档归档包尚未生成: doc_uid={doc_uid}",
            custom_code=40404,
        )

    cfg = settings or get_config()
    storage = _resolve_storage_client(storage_client, cfg)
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
    doc_version = int(doc.active_version or doc.latest_version or 1)
    result: dict[str, Any] = {
        "doc_uid": doc.doc_uid,
        "doc_version": doc_version,
        "build_uid": doc.active_build_uid,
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
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """分页查询文档当前生效构建的全部检索切块。"""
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

    index_store = store or chunk_index_store
    effective_build_uid: str | None = None
    if doc.lifecycle_status != DocumentLifecycleStatus.DELETED.value:
        pointer = (
            await db.execute(
                select(KbActivePointer)
                .where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid == doc_uid,
                )
                .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()
        effective_build_uid = (pointer.active_build_uid if pointer is not None and pointer.active_build_uid else None) or doc.active_build_uid

    if doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value or not effective_build_uid:
        return query_result(records=[], now_page=page, total=0)

    if not index_store.has_build(tenant_id, kb_id, doc_uid, effective_build_uid):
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


async def delete_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    store: HybridChunkIndexStore | None = None,
    settings: BaseConfig | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    storage_client: RustFSClient | None = None,
) -> dict[str, Any]:
    """逻辑删除文档、清理关联结构化表格元数据及内存倒排索引并写入与派发 DELETE_VERSION 事务发件箱。"""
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

    previous_build_uid = doc.active_build_uid
    doc.lifecycle_status = DocumentLifecycleStatus.DELETED.value
    doc.active_version = 0
    doc.active_build_uid = None

    cfg = settings or get_config()
    owns_storage = storage_client is None
    storage = _resolve_storage_client(storage_client, cfg)
    try:
        await delete_structured_tables_for_document(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            storage=storage,
        )
    finally:
        if owns_storage:
            await storage.close()

    outbox_event = await enqueue_outbox_event(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
        doc_version=int(doc.latest_version),
        build_uid=previous_build_uid,
        dedup_key=deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            doc.doc_uid,
            int(doc.latest_version),
            previous_build_uid or "none",
            OutboxEventType.DELETE_VERSION.value,
        ),
        event_type=OutboxEventType.DELETE_VERSION,
        payload={
            "doc_uid": doc.doc_uid,
            "previous_build_uid": previous_build_uid,
            "lifecycle_status": DocumentLifecycleStatus.DELETED.value,
        },
        auto_commit=False,
    )
    await db.commit()

    index_store = store or chunk_index_store
    await dispatch_single_outbox_event(
        db,
        outbox_event,
        opensearch_gateway=opensearch_gateway,
        index_store=index_store,
        settings=settings,
    )

    return {
        "doc_uid": doc.doc_uid,
        "lifecycle_status": doc.lifecycle_status,
        "deleted": True,
    }


async def get_document_page_preview(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    page_no: int,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    external_renderer: ExternalPngRenderer | None = None,
    enable_cli_renderer: bool = True,
) -> dict[str, Any]:
    """按租户隔离范围渲染或读取文档指定页码的预览图（PNG 或 100% 离线 SVG）。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        page_no: 目标页码（1 基）。
        storage_client: 可选注入的 RustFS 对象存储客户端。
        settings: 可选应用配置实例。
        external_renderer: 可选注入的外部 PNG 渲染适配器。
        enable_cli_renderer: 是否允许探测并调用本机 ``pdftoppm`` / ``pdfium_cli``。

    Returns:
        包含 ``content``、``media_type``、``etag``、``renderer`` 与 ``page_no`` 的字典。

    Raises:
        CustomException: 当 ``page_no < 1``（400）或文档不存在/不属于当前租户（404）时抛出。
    """
    if page_no < 1:
        raise CustomException(
            status_code=400,
            detail="page_no 必须大于等于 1",
            custom_code=40002,
        )

    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one_or_none()
    if doc is None or doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
        raise CustomException(
            status_code=404,
            detail=f"文档不存在: doc_uid={doc_uid}",
            custom_code=40401,
        )

    cfg = settings or get_config()
    storage = _resolve_storage_client(storage_client, cfg)
    effective_version = int(doc.active_version or doc.latest_version or 1)
    preview_cache_key = build_page_preview_key(doc.doc_uid, effective_version, page_no)

    cached_png: bytes | None = None
    cached_source = "rustfs_cache"
    if await storage.exists(storage.bucket_docpack, preview_cache_key):
        try:
            candidate_png = await storage.get_object(storage.bucket_docpack, preview_cache_key)
            if is_valid_png(candidate_png):
                cached_png = candidate_png
        except FileNotFoundError:
            cached_png = None

    if cached_png is None and doc.docpack_object_key:
        try:
            docpack_index = await DocPackRangeReader.read_index(
                storage,
                storage.bucket_docpack,
                doc.docpack_object_key,
            )
            for candidate_entry in (f"pages/page_{page_no}.png", f"previews/page_{page_no}.png"):
                if docpack_index.get(candidate_entry) is not None:
                    entry_bytes = await DocPackRangeReader.read_entry(
                        storage,
                        storage.bucket_docpack,
                        doc.docpack_object_key,
                        candidate_entry,
                        index=docpack_index,
                    )
                    if is_valid_png(entry_bytes):
                        cached_png = entry_bytes
                        cached_source = "docpack_cache"
                        break
        except (FileNotFoundError, KeyError, ValueError):
            cached_png = None

    excerpt = ""
    total_pages: int | None = None
    raw_bytes: bytes | None = None

    if cached_png is None:
        tree_stmt = select(KbDocTree).where(
            KbDocTree.tenant_id == tenant_id,
            KbDocTree.kb_id == kb_id,
            KbDocTree.doc_uid == doc_uid,
        )
        tree_stmt = tree_stmt.where(KbDocTree.build_uid == doc.active_build_uid) if doc.active_build_uid else tree_stmt.order_by(KbDocTree.id.desc()).limit(1)
        tree = (await db.execute(tree_stmt)).scalar_one_or_none()
        if tree is not None and isinstance(tree.tree_json, dict):
            excerpt, total_pages = extract_page_excerpt_from_tree(tree.tree_json, page_no)

        if not excerpt:
            chunk_stmt = (
                select(KbDocChunk)
                .where(
                    KbDocChunk.tenant_id == tenant_id,
                    KbDocChunk.kb_id == kb_id,
                    KbDocChunk.doc_uid == doc_uid,
                    KbDocChunk.page_no == page_no,
                )
                .order_by(KbDocChunk.chunk_index.asc())
            )
            if doc.active_build_uid:
                chunk_stmt = chunk_stmt.where(KbDocChunk.build_uid == doc.active_build_uid)
            page_chunks = list((await db.execute(chunk_stmt)).scalars().all())
            if page_chunks:
                excerpt = "\n".join(str(row.raw_text or row.content_text) for row in page_chunks if (row.raw_text or row.content_text))[:1600]

        effective_raw_object_key: str | None = None
        if doc.active_build_uid:
            active_build = (
                await db.execute(
                    select(KbDocBuild).where(
                        KbDocBuild.tenant_id == tenant_id,
                        KbDocBuild.kb_id == kb_id,
                        KbDocBuild.doc_uid == doc_uid,
                        KbDocBuild.build_uid == doc.active_build_uid,
                    ),
                )
            ).scalar_one_or_none()
            if active_build is not None and active_build.raw_object_key:
                effective_raw_object_key = str(active_build.raw_object_key)
        if not effective_raw_object_key:
            effective_raw_object_key = doc.raw_object_key

        if effective_raw_object_key and (doc.mime_type.lower().strip() in {"application/pdf", "image/png"} or external_renderer is not None):
            try:
                raw_bytes = await storage.get_object(storage.bucket_raw, effective_raw_object_key)
            except FileNotFoundError:
                raw_bytes = None

    rendered = await asyncio.to_thread(
        render_page_preview,
        doc_title=doc.title,
        page_no=page_no,
        excerpt=excerpt,
        total_pages=total_pages,
        cached_png=cached_png,
        cached_source=cached_source,
        raw_bytes=raw_bytes,
        mime_type=doc.mime_type,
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

    return {
        "content": rendered.content,
        "media_type": rendered.media_type,
        "etag": rendered.etag,
        "renderer": rendered.renderer,
        "page_no": rendered.page_no,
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

    doc_ingest_status = doc.ingest_status if doc is not None else None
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
    kb_id: str,
    after_seq: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """按自增序号游标增量拉取知识库发件箱事件（支持单向隔离网拉取模式）。"""
    rows = list(
        (
            await db.execute(
                select(KbOutboxEvent)
                .where(
                    KbOutboxEvent.tenant_id == tenant_id,
                    KbOutboxEvent.kb_id == kb_id,
                    KbOutboxEvent.id > after_seq,
                )
                .order_by(KbOutboxEvent.id.asc())
                .limit(limit + 1),
            )
        )
        .scalars()
        .all(),
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    events = [
        {
            "seq": int(row.id),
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
    """按租户与知识库隔离范围分页列出真实文档及其切块、表格、目录、标签与修订摘要。"""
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
    if ingest_status and ingest_status.strip():
        stmt = stmt.where(KbDocument.ingest_status == ingest_status.strip().upper())

    all_docs = list((await db.execute(stmt.order_by(KbDocument.id.desc()))).scalars().all())
    if q and q.strip():
        keyword = q.strip().lower()
        all_docs = [doc for doc in all_docs if keyword in doc.title.lower() or (doc.std_series_key and keyword in doc.std_series_key.lower())]

    total = len(all_docs)
    offset = (max(1, page) - 1) * max(1, size)
    page_docs = all_docs[offset : offset + size]
    if not page_docs:
        return {"records": [], "now_page": page, "total": total}

    doc_uids = [doc.doc_uid for doc in page_docs]
    active_build_uids = [doc.active_build_uid for doc in page_docs if doc.active_build_uid]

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

    records: list[dict[str, Any]] = []
    for doc in page_docs:
        build = builds_by_uid.get(doc.active_build_uid or "")
        tree = trees_by_build.get(doc.active_build_uid or "")
        latest_run = latest_run_by_doc.get(doc.doc_uid)
        manifest = dict(build.manifest_json or {}) if build is not None else {}
        checkpoint = dict(latest_run.checkpoint_json or {}) if latest_run is not None else {}

        page_count = max_page_by_build.get(doc.active_build_uid or "", 1)
        if tree is not None and isinstance(tree.tree_json, dict):
            probes = tree.tree_json.get("page_probes")
            if isinstance(probes, list) and len(probes) > page_count:
                page_count = len(probes)

        manifest_tags = [str(t).split(":", 1)[-1].strip() for t in (manifest.get("caller_tags") or checkpoint.get("caller_tags") or []) if str(t).strip()]
        merged_tags = list(dict.fromkeys([*manifest_tags, *chunk_tags_by_build.get(doc.active_build_uid or "", [])]))
        directory_id = str(manifest.get("directory_id") or checkpoint.get("directory_id") or "")
        updated_ts = doc.update_time or doc.create_time or shanghai_now()
        run_status = latest_run.run_status if latest_run is not None else None
        current_stage = latest_run.current_stage if latest_run is not None else None
        if latest_run is not None:
            ingest_progress = _compute_ingest_run_progress(
                latest_run.run_status,
                latest_run.current_stage,
                checkpoint,
            )
        elif doc.ingest_status in {
            DocumentIngestStatus.COMPLETED.value,
            DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value,
        }:
            ingest_progress = 100
        elif doc.ingest_status == DocumentIngestStatus.QUEUED.value:
            ingest_progress = 10
        elif doc.ingest_status == DocumentIngestStatus.PROCESSING.value:
            ingest_progress = 45
        else:
            ingest_progress = 0
        warnings_list: list[Any] = []
        if tree is not None and isinstance(tree.warnings_json, list):
            warnings_list = tree.warnings_json
        elif isinstance(checkpoint.get("precheck_warnings"), list):
            warnings_list = checkpoint["precheck_warnings"]
        records.append(
            {
                "doc_uid": doc.doc_uid,
                "kb_id": doc.kb_id,
                "title": doc.title,
                "mime_type": doc.mime_type,
                "std_series_key": doc.std_series_key,
                "std_year": int(doc.std_year) if doc.std_year is not None else None,
                "active_version": int(doc.active_version),
                "latest_version": int(doc.latest_version),
                "lifecycle_status": doc.lifecycle_status,
                "ingest_status": doc.ingest_status,
                "chunk_count": int(build.chunk_count) if build is not None else 0,
                "table_count": int(table_counts_by_build.get(doc.active_build_uid or "", 0)),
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
                "retryable": _is_ingest_run_retryable(run_status, doc.ingest_status, doc.lifecycle_status),
                "amendment_note": amends_by_dst.get(doc.doc_uid),
                "docpack_object_key": doc.docpack_object_key,
                "updated_at": updated_ts.isoformat(),
            },
        )
    return {"records": records, "now_page": page, "total": total}


async def update_document_metadata(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    tags: list[str] | None = None,
    directory_id: str | None = None,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """更新文档的业务标签与归属目录，同步持久化到构建清单、切块与标准标签池。"""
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

    normalized_facets = sorted(_normalize_caller_tag_facets(tags)) if tags is not None else None
    updated_chunks: list[KbDocChunk] = []
    if doc.active_build_uid:
        build = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == doc.active_build_uid))).scalar_one_or_none()
        if build is not None:
            manifest = dict(build.manifest_json or {})
            if tags is not None:
                manifest["caller_tags"] = [t.strip() for t in tags if t.strip()]
            if directory_id is not None:
                manifest["directory_id"] = directory_id
            build.manifest_json = manifest

        if normalized_facets is not None:
            updated_chunks = list(
                (
                    await db.execute(
                        select(KbDocChunk).where(
                            KbDocChunk.tenant_id == tenant_id,
                            KbDocChunk.kb_id == kb_id,
                            KbDocChunk.build_uid == doc.active_build_uid,
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            for ch in updated_chunks:
                ch.tags_json = list(normalized_facets)
            if normalized_facets:
                dim_map: dict[str, list[str]] = {}
                for facet in normalized_facets:
                    dim, val = facet.split(":", 1)
                    dim_map.setdefault(dim, []).append(val)
                await _upsert_canonical_tags(db, tenant_id=tenant_id, kb_id=kb_id, tags=dim_map)

    await db.commit()
    active_store = store or chunk_index_store
    if normalized_facets is not None and doc.active_build_uid and updated_chunks:
        active_store.hydrate_build_from_rows(tenant_id, kb_id, doc_uid, doc.active_build_uid, updated_chunks)

    return {
        "doc_uid": doc.doc_uid,
        "tags": [t.strip() for t in (tags or []) if t.strip()],
        "directory_id": directory_id or "",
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
    """从对象存储读取原件并强制触发新一版蓝绿解析构建。"""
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

    doc_uid_val = str(doc.doc_uid)
    doc_title = str(doc.title)
    doc_mime = str(doc.mime_type)
    doc_client_id = doc.client_doc_id
    doc_effective_date = doc.effective_date
    doc_raw_key = str(doc.raw_object_key)
    doc_sha256_val = str(doc.doc_sha256)

    caller_tags: list[str] = []
    directory_id: str | None = None
    if doc.active_build_uid:
        build = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == doc.active_build_uid))).scalar_one_or_none()
        if build is not None and isinstance(build.manifest_json, dict):
            raw_tags = build.manifest_json.get("caller_tags")
            if isinstance(raw_tags, list):
                caller_tags = [str(t) for t in raw_tags if str(t).strip()]
            raw_dir = build.manifest_json.get("directory_id")
            if isinstance(raw_dir, str) and raw_dir:
                directory_id = raw_dir

    # 在执行远端 RustFS 下载前彻底结束前置只读事务，严禁跨存储 I/O 持有数据库连接/事务锁
    if db.in_transaction():
        await db.rollback()

    cfg = settings or get_config()
    storage = _resolve_storage_client(storage_client, cfg)
    temp_dir = Path(cfg.KB_UPLOAD_TEMP_DIR)
    await asyncio.to_thread(temp_dir.mkdir, parents=True, exist_ok=True)
    tmp_path = temp_dir / f"reparse_{generate_uuid7()}.tmp"
    try:
        try:
            byte_size = await storage.get_object_to_file(storage.bucket_raw, doc_raw_key, tmp_path)
        except FileNotFoundError as exc:
            raise CustomException(
                status_code=404,
                detail=f"文档原件对象不存在: key={doc_raw_key}",
                custom_code=40404,
            ) from exc

        return await submit_document(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title=doc_title,
            raw_file_path=tmp_path,
            raw_byte_size=byte_size,
            raw_sha256=doc_sha256_val,
            mime_type=doc_mime,
            client_doc_id=doc_client_id,
            mode="replace",
            target_doc_uid=doc_uid_val,
            submission_key=submission_key,
            effective_date=doc_effective_date,
            caller_tags=caller_tags,
            directory_id=directory_id,
            force_reparse=True,
            wait_timeout_ms=wait_timeout_ms,
            actor=actor,
            trace_id=trace_id,
            settings=cfg,
            storage_client=storage,
            vision_registry=vision_registry,
        )
    finally:
        await asyncio.to_thread(tmp_path.unlink, missing_ok=True)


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

    series_groups: dict[str, list[dict[str, Any]]] = {}
    for doc in docs:
        key = doc.std_series_key or doc.title
        series_groups.setdefault(key, []).append(
            {
                "doc_uid": doc.doc_uid,
                "title": doc.title,
                "std_code": doc.std_series_key or f"DOC-v{int(doc.active_version or doc.latest_version)}",
                "std_year": int(doc.std_year) if doc.std_year is not None else None,
                "active_version": int(doc.active_version),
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


async def create_lineage_tombstone(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_std_key: str,
    declared_by_doc_uid: str,
    rel_type: str = "SUPERSEDES",
    effective_date: date | None = None,
    abolish_matching_docs: bool = True,
) -> dict[str, Any]:
    """人工登记标准替代或修订血缘拦截记录，并在需要时同步废止库内匹配旧版文档。"""
    cleaned_key = target_std_key.strip()
    tombstone = KbDocReference(
        tenant_id=tenant_id,
        kb_id=kb_id,
        src_doc_uid=declared_by_doc_uid,
        rel_type=rel_type,
        dst_doc_uid=None,
        dst_std_key=cleaned_key,
        target_max_year=None,
        effective_date=effective_date,
        ref_status=DocReferenceStatus.ACTIVE.value,
    )
    db.add(tombstone)

    abolished_uids: list[str] = []
    if rel_type == LineageRelType.SUPERSEDES.value and abolish_matching_docs:
        candidates = list(
            (
                await db.execute(
                    select(KbDocument).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.doc_uid != declared_by_doc_uid,
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        lowered = cleaned_key.lower()
        for doc in candidates:
            if (doc.std_series_key and doc.std_series_key.lower() == lowered) or lowered in doc.title.lower():
                doc.lifecycle_status = DocumentLifecycleStatus.ABOLISHED.value
                doc.superseded_by_doc_uid = declared_by_doc_uid
                abolished_uids.append(doc.doc_uid)
                db.add(
                    KbDocReference(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        src_doc_uid=declared_by_doc_uid,
                        rel_type=DocRelationType.SUPERSEDES.value,
                        dst_doc_uid=doc.doc_uid,
                        dst_std_key=cleaned_key,
                        effective_date=effective_date,
                        ref_status=DocReferenceStatus.ACTIVE.value,
                    ),
                )

    await db.commit()
    await db.refresh(tombstone)
    return {
        "id": int(tombstone.id),
        "target_std_key": str(tombstone.dst_std_key or ""),
        "declared_by_doc_uid": tombstone.src_doc_uid,
        "rel_type": tombstone.rel_type,
        "effective_date": tombstone.effective_date.isoformat() if tombstone.effective_date else None,
        "abolished_doc_uids": abolished_uids,
    }


async def delete_lineage_tombstone(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tombstone_id: int,
) -> dict[str, Any]:
    """删除指定的替代或修订血缘拦截记录。"""
    row = (
        await db.execute(
            select(KbDocReference).where(
                KbDocReference.id == tombstone_id,
                KbDocReference.tenant_id == tenant_id,
                KbDocReference.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(status_code=404, detail=f"拦截记录不存在: id={tombstone_id}", custom_code=40417)
    await db.delete(row)
    await db.commit()
    return {"id": tombstone_id, "deleted": True}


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
                    KbDocument.raw_object_key,
                    KbDocument.docpack_object_key,
                ).where(
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                ),
            )
        ).all()
        live_doc_uids = {str(row.doc_uid) for row in live_docs if row.doc_uid}
        referenced_raw_keys: set[str] = {str(row.raw_object_key) for row in live_docs if row.raw_object_key}
        referenced_docpack_keys: set[str] = {str(row.docpack_object_key) for row in live_docs if row.docpack_object_key}

        if live_doc_uids:
            build_rows = (
                await db.execute(
                    select(
                        KbDocBuild.raw_object_key,
                        KbDocBuild.docpack_object_key,
                    ).where(
                        KbDocBuild.doc_uid.in_(list(live_doc_uids)),
                    ),
                )
            ).all()
            for b_row in build_rows:
                if b_row.raw_object_key:
                    referenced_raw_keys.add(str(b_row.raw_object_key))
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

        active_run_uids = {
            str(run_uid)
            for run_uid in (
                await db.execute(
                    select(KbIngestRun.run_uid).where(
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
            )
            .scalars()
            .all()
            if run_uid
        }
        active_checkpoint_prefixes = tuple(f"checkpoints/{uid}/" for uid in active_run_uids)
        live_preview_prefixes = tuple(f"previews/{uid}/" for uid in live_doc_uids)

        bucket_specs: list[tuple[str, str, set[str]]] = [
            ("raw", storage.bucket_raw, referenced_raw_keys),
            ("docpack", storage.bucket_docpack, referenced_docpack_keys),
            ("parquet", storage.bucket_parquet, referenced_parquet_keys),
        ]

        scanned_total = 0
        orphan_total = 0
        deleted_total = 0
        skipped_grace_total = 0
        bucket_reports: dict[str, dict[str, Any]] = {}

        for label, bucket_name, referenced_keys in bucket_specs:
            objects = await storage.list_objects(bucket_name)
            scanned_total += len(objects)
            orphan_keys: list[str] = []
            deleted_keys: list[str] = []
            skipped_grace = 0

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

                orphan_keys.append(key)
                if not dry_run and await storage.delete_object(bucket_name, key):
                    deleted_keys.append(key)

            orphan_total += len(orphan_keys)
            deleted_total += len(deleted_keys)
            skipped_grace_total += skipped_grace
            bucket_reports[label] = {
                "bucket": bucket_name,
                "scanned": len(objects),
                "orphans": len(orphan_keys),
                "deleted": len(deleted_keys),
                "skipped_within_grace": skipped_grace,
                "orphan_keys": orphan_keys,
                "deleted_keys": deleted_keys,
            }

        return {
            "dry_run": dry_run,
            "grace_period_seconds": grace_period_seconds,
            "scanned_total": scanned_total,
            "orphan_total": orphan_total,
            "deleted_total": deleted_total,
            "skipped_within_grace_total": skipped_grace_total,
            "buckets": bucket_reports,
        }
    finally:
        if owns_storage:
            await storage.close()
