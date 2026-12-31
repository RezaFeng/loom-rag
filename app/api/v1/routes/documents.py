# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : documents.py
"""文档双态入库、详情、DOM 目录树、切块分页、执行状态与增量事件路由。"""

import hashlib
import json
from collections.abc import Iterator
from datetime import date
from typing import Annotated, Literal
from urllib.parse import quote
from uuid import UUID

from fastapi import APIRouter, Depends, File, Form, Header, Path, Query, Request, UploadFile
from fastapi.responses import JSONResponse, Response, StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    TenantScope,
    get_db_session,
    get_tenant_scope,
    open_db_session,
    require_admin_scope,
    require_write_scope,
)
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode
from app.core.response import api_response
from app.core.telemetry import get_bound_trace_id
from app.schemas.common import ApiResponseOut
from app.schemas.document import (
    DocumentChunkPageOut,
    DocumentCreateIn,
    DocumentDeleteOut,
    DocumentDetailOut,
    DocumentDocPackOut,
    DocumentDomOut,
    DocumentListPageOut,
    DocumentMetadataUpdateIn,
    DocumentSubmitOut,
    IngestRunCancelOut,
    IngestRunOut,
    OutboxEventListOut,
    UploadCapabilitiesOut,
)
from app.services.document_service import (
    cancel_ingest_run,
    delete_document,
    get_ingest_run,
    list_outbox_events,
    reparse_document,
    submit_document,
)
from app.services.documents.mutations import update_document_metadata
from app.services.evidence.reader import (
    get_document_detail,
    get_document_dom,
    get_document_page_preview,
    get_document_raw_file,
    list_document_chunks,
    list_documents,
    read_document_docpack,
)
from app.services.ingestion.upload_streaming import (
    UPLOAD_STREAM_CHUNK_BYTES,
    stream_reader_to_bounded_temp_file,
)

router = APIRouter(tags=["文档管理"])

SUPPORTED_UPLOAD_FORMATS: tuple[str, ...] = (
    "pdf",
    "ofd",
    "docx",
    "doc",
    "pptx",
    "ppt",
    "xlsx",
    "xls",
    "xlsb",
    "ods",
    "csv",
    "md",
    "txt",
    "html",
    "png",
    "jpg",
    "jpeg",
    "tiff",
    "webp",
    "gif",
)


_SAFE_INLINE_RAW_MIME_TYPES: frozenset[str] = frozenset(
    {
        "application/pdf",
        "text/plain",
        "image/png",
        "image/jpeg",
        "image/webp",
        "image/gif",
    },
)
_RAW_STREAM_CHUNK_BYTES = 65_536


def _normalize_etag_token(token: str) -> str:
    """去除可选弱 ETag 前缀 W/ 与首尾空白，便于按 RFC 9110 执行强/弱等价比对。"""
    cleaned = token.strip()
    if cleaned.startswith(("W/", "w/")):
        cleaned = cleaned[2:].strip()
    return cleaned


def _etag_matches(if_none_match: str | None, current_etag: str) -> bool:
    """判断请求头 If-None-Match 是否命中当前资源 ETag。"""
    if not if_none_match or not if_none_match.strip():
        return False
    target = _normalize_etag_token(current_etag)
    for raw_item in if_none_match.split(","):
        candidate = raw_item.strip()
        if not candidate:
            continue
        if candidate == "*" or _normalize_etag_token(candidate) == target:
            return True
    return False


def _parse_single_byte_range(range_header: str, total_size: int) -> tuple[int, int] | None:
    """解析单个 RFC 9110 HTTP Range 头（bytes=a-b / bytes=a- / bytes=-n），非法或越界返回 None。"""
    if total_size <= 0:
        return None
    cleaned = range_header.strip()
    if not cleaned.lower().startswith("bytes="):
        return None
    spec = cleaned[6:].strip()
    if not spec or "," in spec or "-" not in spec:
        return None
    start_str, sep, end_str = spec.partition("-")
    if not sep:
        return None
    start_str = start_str.strip()
    end_str = end_str.strip()
    if not start_str and not end_str:
        return None
    try:
        if not start_str:
            suffix_len = int(end_str)
            if suffix_len <= 0:
                return None
            start = max(0, total_size - suffix_len)
            end = total_size - 1
            return start, end
        start = int(start_str)
        if start < 0 or start >= total_size:
            return None
        if not end_str:
            return start, total_size - 1
        end = int(end_str)
        if end < start:
            return None
        return start, min(end, total_size - 1)
    except ValueError:
        return None


def _iter_bytes_slice(data: bytes, start: int, end: int, chunk_size: int = _RAW_STREAM_CHUNK_BYTES) -> Iterator[bytes]:
    """按固定块大小流式切片输出字节区间，避免单次大响应拷贝。"""
    view = memoryview(data)
    cursor = start
    limit = end + 1
    while cursor < limit:
        next_cursor = min(cursor + chunk_size, limit)
        yield bytes(view[cursor:next_cursor])
        cursor = next_cursor


def _build_submission_response(result: dict[str, object]) -> JSONResponse:
    """构造带 Idempotency-Key 与 Location 响应头的统一受理响应。"""
    http_status = int(str(result.pop("http_status", 202)))
    submission_key = str(result.pop("submission_key", "") or "").strip()
    run_uid = str(result.get("run_uid") or "").strip()
    response = api_response(http_code=http_status, code=http_status, data=result)
    if submission_key:
        response.headers["Idempotency-Key"] = submission_key
    if run_uid:
        response.headers["Location"] = f"/v1/runs/{run_uid}"
    return response


@router.get(
    "/documents/upload-capabilities",
    response_model=ApiResponseOut[UploadCapabilitiesOut],
    summary="查询服务端有效上传限额、视觉能力与等待策略",
)
async def read_upload_capabilities(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """动态下发服务端生效的上传字节上限、表单开销、临时盘预算、视觉可用性与默认零等待策略。"""
    del scope
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    vision_registry = getattr(request.app.state, "vision_registry", None)
    vision_available = bool(settings.configured_vision_providers()) or (vision_registry is not None and bool(vision_registry.is_available()))
    max_upload = int(settings.KB_MAX_UPLOAD_BYTES)
    overhead = int(settings.KB_MULTIPART_OVERHEAD_BYTES)
    return api_response(
        data={
            "max_upload_bytes": max_upload,
            "max_concurrent_uploads": max(1, settings.KB_MAX_CONCURRENT_UPLOADS),
            "multipart_overhead_bytes": overhead,
            "max_request_body_bytes": max_upload + overhead,
            "max_inline_json_bytes": int(settings.KB_MAX_INLINE_JSON_BYTES),
            "temp_disk_budget_bytes": int(settings.KB_TEMP_DISK_BUDGET_BYTES),
            "default_wait_timeout_ms": int(settings.KB_DEFAULT_WAIT_TIMEOUT_MS),
            "max_wait_timeout_ms": int(settings.KB_MAX_WAIT_TIMEOUT_MS),
            "min_bandwidth_bps": int(settings.KB_UPLOAD_MIN_BANDWIDTH_BPS),
            "vision_available": vision_available,
            "supported_formats": list(SUPPORTED_UPLOAD_FORMATS),
            "allow_replace": True,
        },
    )


@router.post(
    "/documents",
    response_model=ApiResponseOut[DocumentSubmitOut],
    summary="提交内联文档并执行预检与事务 Outbox 受理",
)
async def create_document(
    request: Request,
    payload: DocumentCreateIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
    wait_timeout_ms: Annotated[
        int,
        Query(
            ge=0,
            le=60000,
            description="只读观察等待超时毫秒数（默认 0 表示直接异步受理返回 202）",
        ),
    ] = 0,
) -> JSONResponse:
    """接收内联文档提交，执行同步预检、幂等校验、显式新建/换版并写入事务发件箱。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    vision_registry = getattr(request.app.state, "vision_registry", None)
    bounded_wait = min(int(wait_timeout_ms), int(settings.KB_MAX_WAIT_TIMEOUT_MS))
    decoded_raw_bytes = payload.decode_raw_bytes() if payload.content_base64 is not None else None
    result = await submit_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        title=payload.title,
        content=payload.content if decoded_raw_bytes is None else None,
        raw_bytes=decoded_raw_bytes,
        mime_type=payload.mime_type,
        client_doc_id=payload.client_doc_id,
        mode=payload.mode,
        target_doc_uid=payload.target_doc_uid,
        expected_version=payload.expected_version,
        submission_key=idempotency_key,
        effective_date=payload.effective_date,
        vision_policy=payload.vision_policy,
        caller_tags=payload.caller_tags,
        directory_id=payload.directory_id,
        wait_timeout_ms=bounded_wait,
        trace_id=getattr(request.state, "trace_id", None),
        settings=settings,
        storage_client=storage_client,
        vision_registry=vision_registry,
    )
    return _build_submission_response(result)


@router.post(
    "/documents/upload",
    response_model=ApiResponseOut[DocumentSubmitOut],
    summary="通过二进制表单流式上传文档并执行预检与事务 Outbox 受理",
)
async def upload_document_multipart(
    request: Request,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    file: Annotated[UploadFile, File(description="上传的原始文档文件")],
    batch_uid: Annotated[UUID | None, Form(description="多选上传批次标识")] = None,
    title: Annotated[str | None, Form(description="可选自定义文档标题，默认取上传文件名")] = None,
    mime_type: Annotated[str | None, Form(description="可选文档 MIME 类型，默认取表单文件类型")] = None,
    effective_date: Annotated[date | None, Form(description="可选文档生效日期（YYYY-MM-DD）")] = None,
    vision_policy: Annotated[
        Literal["strict", "allow_partial"],
        Form(description="混合扫描页策略（strict / allow_partial）"),
    ] = "strict",
    caller_tags_json: Annotated[str, Form(description="JSON 数组格式的调用方标签列表")] = "[]",
    directory_id: Annotated[str | None, Form(description="可选归属目录标识")] = None,
    client_doc_id: Annotated[str | None, Form(description="可选上游业务系统幂等标识")] = None,
    mode: Annotated[
        Literal["auto", "create", "replace"],
        Form(description="提交意图模式（auto / create / replace）"),
    ] = "auto",
    target_doc_uid: Annotated[str | None, Form(description="显式换版目标文档唯一标识")] = None,
    expected_version: Annotated[int | None, Form(ge=1, description="显式换版期望当前最新版本号")] = None,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
    wait_timeout_ms: Annotated[
        int,
        Query(
            ge=0,
            le=60000,
            description="只读观察等待超时毫秒数（默认 0 直接返回 202）",
        ),
    ] = 0,
) -> JSONResponse:
    """以 multipart/form-data 有界分块流式写入受限临时文件，增量计算 SHA-256 并通过 PR04 原子受理。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()

    try:
        parsed_tags = json.loads(caller_tags_json) if caller_tags_json.strip() else []
    except json.JSONDecodeError as exc:
        await file.close()
        raise CustomException(
            status_code=400,
            detail=f"caller_tags_json 不是合法的 JSON 数组: {exc}",
            custom_code=40010,
        ) from exc
    if not isinstance(parsed_tags, list):
        await file.close()
        raise CustomException(
            status_code=400,
            detail="caller_tags_json 必须是 JSON 字符串数组",
            custom_code=40010,
        )
    caller_tags = [str(item).strip() for item in parsed_tags if str(item).strip()]

    resolved_title = (title or file.filename or "untitled").strip() or "untitled"
    resolved_mime = (mime_type or file.content_type or "application/octet-stream").strip() or "application/octet-stream"
    storage_client = getattr(request.app.state, "rustfs_client", None)
    vision_registry = getattr(request.app.state, "vision_registry", None)
    bounded_wait = min(int(wait_timeout_ms), int(settings.KB_MAX_WAIT_TIMEOUT_MS))

    try:
        async with (
            stream_reader_to_bounded_temp_file(
                file.read,
                max_upload_bytes=int(settings.KB_MAX_UPLOAD_BYTES),
                temp_dir=settings.KB_UPLOAD_TEMP_DIR,
                temp_disk_budget_bytes=int(settings.KB_TEMP_DISK_BUDGET_BYTES),
                chunk_size=UPLOAD_STREAM_CHUNK_BYTES,
                stall_timeout_seconds=float(settings.KB_UPLOAD_STALL_TIMEOUT_SECONDS),
            ) as streamed,
            open_db_session(request) as db,
        ):
            result = await submit_document(
                db,
                tenant_id=scope.tenant_id,
                kb_id=scope.kb_id,
                title=resolved_title,
                raw_file_path=streamed.path,
                batch_uid=batch_uid,
                raw_byte_size=streamed.byte_size,
                raw_sha256=streamed.sha256,
                mime_type=resolved_mime,
                client_doc_id=client_doc_id or None,
                mode=mode,
                target_doc_uid=target_doc_uid or None,
                expected_version=expected_version,
                submission_key=idempotency_key,
                effective_date=effective_date,
                vision_policy=vision_policy,
                caller_tags=caller_tags,
                directory_id=directory_id or None,
                wait_timeout_ms=bounded_wait,
                trace_id=getattr(request.state, "trace_id", None),
                settings=settings,
                storage_client=storage_client,
                vision_registry=vision_registry,
            )
    finally:
        await file.close()

    return _build_submission_response(result)


@router.get(
    "/documents",
    response_model=ApiResponseOut[DocumentListPageOut],
    summary="分页查询知识库文档列表",
)
async def read_documents_list(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    all_kbs: Annotated[bool, Query(description="是否跨授权知识库汇总查询（用于首页最近动态）")] = False,
    q: Annotated[str | None, Query(max_length=128, description="按标题或标准号关键词搜索")] = None,
    lifecycle_status: Annotated[str | None, Query(max_length=32, description="按生命周期状态筛选")] = None,
    ingest_status: Annotated[str | None, Query(max_length=32, description="按解析状态筛选")] = None,
    page: Annotated[int, Query(ge=1, description="当前页码（从 1 开始）")] = 1,
    size: Annotated[int, Query(ge=1, le=200, description="每页文档条数")] = 50,
) -> JSONResponse:
    """分页返回当前知识库或全租户授权知识库下的真实文档记录。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    effective_kb_ids = {"*"} if settings.AUTH_MODE == AuthMode.DEV_PASSTHROUGH.value else scope.authorized_kb_ids
    data = await list_documents(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        authorized_kb_ids=effective_kb_ids,
        all_kbs=all_kbs,
        q=q,
        lifecycle_status=lifecycle_status,
        ingest_status=ingest_status,
        page=page,
        size=size,
    )
    return api_response(data=data)


@router.patch(
    "/documents/{doc_uid}/metadata",
    response_model=ApiResponseOut[dict[str, object]],
    summary="更新文档业务标签与归属目录",
)
async def patch_document_metadata(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    payload: DocumentMetadataUpdateIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化更新文档标签与归属目录，并通过 UPDATE_TAGS Outbox 同步更新 PG 证据表与 Qdrant 切块分面。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    vector_store = getattr(request.app.state, "vector_store", None)
    updated = await update_document_metadata(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        tags=payload.tags,
        directory_id=payload.directory_id,
        actor=scope.principal_id,
        trace_id=get_bound_trace_id() or getattr(request.state, "trace_id", None),
        vector_store=vector_store,
        settings=settings,
    )
    return api_response(data=updated)


@router.post(
    "/documents/{doc_uid}/reparse",
    response_model=ApiResponseOut[DocumentSubmitOut],
    summary="基于已存储原件强制重新解析并生成新版本构建",
)
async def trigger_reparse_document(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
    wait_timeout_ms: Annotated[int, Query(ge=0, le=60000)] = 0,
) -> JSONResponse:
    """从对象存储读取文档原件并重新执行蓝绿解析构建。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    bounded_wait = min(int(wait_timeout_ms), int(settings.KB_MAX_WAIT_TIMEOUT_MS))
    result = await reparse_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        submission_key=idempotency_key,
        wait_timeout_ms=bounded_wait,
        trace_id=getattr(request.state, "trace_id", None),
        settings=settings,
        storage_client=getattr(request.app.state, "rustfs_client", None),
        vision_registry=getattr(request.app.state, "vision_registry", None),
    )
    return _build_submission_response(result)


@router.get(
    "/documents/{doc_uid}",
    response_model=ApiResponseOut[DocumentDetailOut],
    summary="查询单篇文档热状态详情",
)
async def read_document_detail(
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """按租户与知识库隔离范围返回文档热状态与版本围栏信息。"""
    detail = await get_document_detail(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
    )
    return api_response(data=detail)


@router.get(
    "/documents/{doc_uid}/dom",
    response_model=ApiResponseOut[DocumentDomOut],
    summary="查询文档统一 DOM 目录树与解析告警",
)
async def read_document_dom(
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """返回文档当前生效构建的统一 DOM 导航目录树、页级探针结果与告警列表。"""
    dom_payload = await get_document_dom(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=scope.authorized_kb_ids,
    )
    return api_response(data=dom_payload)


@router.get(
    "/documents/{doc_uid}/docpack",
    response_model=ApiResponseOut[DocumentDocPackOut],
    summary="按 HTTP Range 随机读取文档 Indexed ZIP64 归档包目录或单条目",
)
async def read_docpack_resource(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    entry: Annotated[
        str | None,
        Query(
            min_length=1,
            max_length=256,
            description="可选归档包条目路径（如 dom.json、chunks.json、tables/n2.html）；省略时返回目录索引",
        ),
    ] = None,
    preview: Annotated[
        bool,
        Query(description="是否将 EMF/WMF 矢量图元转换为 PNG 返回以便浏览器直接预览"),
    ] = False,
) -> JSONResponse:
    """通过 HTTP Range 随机访问读取文档归档包索引或指定单条目，避免整包下载。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    docpack_payload = await read_document_docpack(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        entry_name=entry,
        render_preview=preview,
        authorized_kb_ids=scope.authorized_kb_ids,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(data=docpack_payload)


@router.get(
    "/documents/{doc_uid}/pages/{page_no}/preview",
    summary="获取文档指定页码预览图（PNG 缓存/光栅化或离线 SVG）",
)
async def read_document_page_preview(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    page_no: Annotated[int, Path(ge=1, le=100_000, description="目标页码（从 1 开始）")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> Response:
    """按租户与知识库隔离范围渲染并返回文档单页预览图，附带 ETag 与 Cache-Control。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    preview = await get_document_page_preview(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        page_no=page_no,
        authorized_kb_ids=scope.authorized_kb_ids,
        storage_client=storage_client,
        settings=settings,
    )
    etag = f'"{preview["etag"]}"'
    headers = {
        "Cache-Control": "private, max-age=300",
        "ETag": etag,
        "X-Preview-Renderer": preview["renderer"],
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": "sandbox; default-src 'none'; img-src 'self' data:; style-src 'unsafe-inline'",
    }
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    return Response(
        content=preview["content"],
        media_type=preview["media_type"],
        headers=headers,
    )


@router.get(
    "/documents/{doc_uid}/raw",
    summary="下载或在线打开文档原始文件",
)
async def read_document_raw(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> Response:
    """按租户与知识库隔离范围流式返回上传时的原始二进制文档（支持 ETag/304、Range/206/416 与沙箱防 XSS 头）。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    raw = await get_document_raw_file(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=scope.authorized_kb_ids,
        storage_client=storage_client,
        settings=settings,
    )
    encoded_name = quote(str(raw["filename"]))
    raw_media_type = str(raw["media_type"])
    normalized_media = raw_media_type.split(";", 1)[0].strip().lower()
    disposition = "inline" if normalized_media in _SAFE_INLINE_RAW_MIME_TYPES else "attachment"
    content_bytes = bytes(raw["content"])
    total_size = len(content_bytes)
    etag = f'"{hashlib.sha256(content_bytes).hexdigest()}"'
    base_headers = {
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{encoded_name}",
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": "sandbox; default-src 'none'",
        "Cache-Control": "private, max-age=300",
        "Accept-Ranges": "bytes",
        "ETag": etag,
    }
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=base_headers)

    range_header = request.headers.get("range")
    if range_header is not None:
        parsed_range = _parse_single_byte_range(range_header, total_size)
        if parsed_range is None:
            return Response(
                status_code=416,
                headers={
                    **base_headers,
                    "Content-Range": f"bytes */{total_size}",
                },
            )
        start, end = parsed_range
        content_len = end - start + 1
        return StreamingResponse(
            _iter_bytes_slice(content_bytes, start, end),
            status_code=206,
            media_type=raw_media_type,
            headers={
                **base_headers,
                "Content-Range": f"bytes {start}-{end}/{total_size}",
                "Content-Length": str(content_len),
            },
        )

    return StreamingResponse(
        _iter_bytes_slice(content_bytes, 0, total_size - 1) if total_size > 0 else iter(()),
        status_code=200,
        media_type=raw_media_type,
        headers={
            **base_headers,
            "Content-Length": str(total_size),
        },
    )


@router.get(
    "/documents/{doc_uid}/chunks",
    response_model=ApiResponseOut[DocumentChunkPageOut],
    summary="分页查询文档生效切块列表",
)
async def read_document_chunks(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    page: Annotated[int, Query(ge=1, description="当前页码（从 1 开始）")] = 1,
    size: Annotated[int, Query(ge=1, le=200, description="每页切块条数")] = 20,
) -> JSONResponse:
    """分页返回文档当前生效构建生成的检索切块明细。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    page_data = await list_document_chunks(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        page=page,
        size=size,
        authorized_kb_ids=scope.authorized_kb_ids,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(data=page_data)


@router.delete(
    "/documents/{doc_uid}",
    response_model=ApiResponseOut[DocumentDeleteOut],
    summary="逻辑删除文档并清理索引",
)
async def remove_document(
    request: Request,
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """将文档标记为已删除、清除索引切块并写入 DELETE_VERSION 事务发件箱（需管理员或运维角色）。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    vector_store = getattr(request.app.state, "vector_store", None)
    result = await delete_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        actor=scope.principal_id,
        is_admin=scope.is_admin,
        settings=settings,
        vector_store=vector_store,
        storage_client=storage_client,
    )
    return api_response(data=result)


@router.get(
    "/runs/{run_uid}",
    response_model=ApiResponseOut[IngestRunOut],
    summary="查询单次文档入库执行记录",
)
async def read_ingest_run(
    run_uid: Annotated[str, Path(min_length=1, max_length=36, description="入库执行唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """返回单次入库执行的状态、围栏代数、检查点快照及错误信息。"""
    run_data = await get_ingest_run(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        run_uid=run_uid,
    )
    return api_response(data=run_data)


@router.post(
    "/runs/{run_uid}/cancel",
    response_model=ApiResponseOut[IngestRunCancelOut],
    summary="协作取消单次文档入库执行记录",
)
async def request_cancel_ingest_run(
    request: Request,
    run_uid: Annotated[str, Path(min_length=1, max_length=36, description="入库执行唯一标识")],
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """按租户与知识库隔离范围将待执行或运行中的入库任务标记为 CANCELLED，触发窗口边界安全中止。"""
    cancel_data = await cancel_ingest_run(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        run_uid=run_uid,
        actor=scope.principal_id,
        trace_id=getattr(request.state, "trace_id", None),
    )
    return api_response(data=cancel_data)


@router.get(
    "/events",
    response_model=ApiResponseOut[OutboxEventListOut],
    summary="按序号游标增量拉取发件箱事件",
)
async def pull_outbox_events(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    after_seq: Annotated[int, Query(ge=0, description="上次已消费事件序号游标")] = 0,
    limit: Annotated[int, Query(ge=1, le=200, description="单次拉取最大事件条数")] = 50,
    all_authorized: Annotated[bool, Query(description="是否拉取当前凭证授权范围内的全部知识库事件")] = False,
) -> JSONResponse:
    """按严格递增序号游标拉取当前知识库或全部已授权知识库的增量变更事件。"""
    events_data = await list_outbox_events(
        db,
        tenant_id=scope.tenant_id,
        kb_id=None if all_authorized else scope.kb_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        after_seq=after_seq,
        limit=limit,
    )
    return api_response(data=events_data)
