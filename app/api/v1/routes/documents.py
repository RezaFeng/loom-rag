# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : documents.py
"""文档双态入库、详情、DOM 目录树、切块分页、执行状态与增量事件路由。"""

import json
from typing import Annotated, Literal
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Form, Path, Query, Request, UploadFile
from fastapi.responses import JSONResponse, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode
from app.core.response import api_response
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
)
from app.services.document_service import (
    cancel_ingest_run,
    delete_document,
    get_document_detail,
    get_document_dom,
    get_document_page_preview,
    get_document_raw_file,
    get_ingest_run,
    list_document_chunks,
    list_documents,
    list_outbox_events,
    read_document_docpack,
    reparse_document,
    submit_document,
    update_document_metadata,
)

router = APIRouter(tags=["文档管理"])


@router.post(
    "/documents",
    response_model=ApiResponseOut[DocumentSubmitOut],
    summary="提交文档并执行预检与蓝绿构建",
)
async def create_document(
    request: Request,
    payload: DocumentCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    wait_timeout_ms: Annotated[
        int,
        Query(
            ge=0,
            le=60000,
            description="同步等待超时毫秒数（0 表示直接异步受理返回 202）",
        ),
    ] = 8000,
) -> JSONResponse:
    """接收文档提交，执行同步预检、幂等短路、蓝绿版本切换并写入事务发件箱。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    opensearch_gateway = getattr(request.app.state, "opensearch_gateway", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)
    vision_registry = getattr(request.app.state, "vision_registry", None)
    result = await submit_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        title=payload.title,
        content=payload.content,
        content_base64=payload.content_base64,
        mime_type=payload.mime_type,
        client_doc_id=payload.client_doc_id,
        effective_date=payload.effective_date,
        vision_policy=payload.vision_policy,
        caller_tags=payload.caller_tags,
        directory_id=payload.directory_id,
        wait_timeout_ms=wait_timeout_ms,
        settings=settings,
        storage_client=storage_client,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        vision_registry=vision_registry,
    )
    http_status = int(result.pop("http_status", 200))
    return api_response(http_code=http_status, code=http_status, data=result)


UPLOAD_STREAM_CHUNK_BYTES = 1024 * 1024


async def _read_upload_file_bounded(
    upload_file: UploadFile,
    *,
    max_bytes: int,
    chunk_size: int = UPLOAD_STREAM_CHUNK_BYTES,
) -> bytes:
    """按固定块流式读取上传文件，在超过上限字节时立即中止并拒绝请求，防止大文件打爆内存。

    Args:
        upload_file: FastAPI 上传文件对象。
        max_bytes: 允许的最大原始文件字节数。
        chunk_size: 单次分块读取字节数，默认 1 MiB。

    Returns:
        校验通过的原始字节内容。

    Raises:
        CustomException: 当文件为空（400）或超过 ``max_bytes`` 上限（413）时抛出。
    """
    buffer = bytearray()
    try:
        while True:
            chunk = await upload_file.read(chunk_size)
            if not chunk:
                break
            buffer.extend(chunk)
            if len(buffer) > max_bytes:
                raise CustomException(
                    status_code=413,
                    detail=f"上传文件超过单文件上限 {max_bytes} 字节（约 {max_bytes // (1024 * 1024)} MB）",
                    custom_code=41301,
                )
    finally:
        await upload_file.close()

    if not buffer:
        raise CustomException(
            status_code=400,
            detail="上传文件不能为空",
            custom_code=40001,
        )
    return bytes(buffer)


@router.post(
    "/documents/upload",
    response_model=ApiResponseOut[DocumentSubmitOut],
    summary="通过二进制表单流式上传文档并执行预检与蓝绿构建",
)
async def upload_document_multipart(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    file: Annotated[UploadFile, File(description="上传的原始文档文件")],
    title: Annotated[str | None, Form(description="可选自定义文档标题，默认取上传文件名")] = None,
    mime_type: Annotated[str | None, Form(description="可选文档 MIME 类型，默认取表单文件类型")] = None,
    vision_policy: Annotated[
        Literal["strict", "allow_partial"],
        Form(description="混合扫描页策略（strict / allow_partial）"),
    ] = "strict",
    caller_tags_json: Annotated[str, Form(description="JSON 数组格式的调用方标签列表")] = "[]",
    directory_id: Annotated[str | None, Form(description="可选归属目录标识")] = None,
    client_doc_id: Annotated[str | None, Form(description="可选上游业务系统幂等标识")] = None,
    wait_timeout_ms: Annotated[
        int,
        Query(
            ge=0,
            le=60000,
            description="同步等待超时毫秒数（0 表示直接异步受理返回 202）",
        ),
    ] = 25000,
) -> JSONResponse:
    """以 multipart/form-data 有界分块接收原始二进制文件，避免前端 Base64 膨胀与大文件 OOM。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    raw_bytes = await _read_upload_file_bounded(
        file,
        max_bytes=int(settings.KB_MAX_UPLOAD_BYTES),
    )

    try:
        parsed_tags = json.loads(caller_tags_json) if caller_tags_json.strip() else []
    except json.JSONDecodeError as exc:
        raise CustomException(
            status_code=400,
            detail=f"caller_tags_json 不是合法的 JSON 数组: {exc}",
            custom_code=40010,
        ) from exc
    if not isinstance(parsed_tags, list):
        raise CustomException(
            status_code=400,
            detail="caller_tags_json 必须是 JSON 字符串数组",
            custom_code=40010,
        )
    caller_tags = [str(item).strip() for item in parsed_tags if str(item).strip()]

    resolved_title = (title or file.filename or "untitled").strip() or "untitled"
    resolved_mime = (mime_type or file.content_type or "application/octet-stream").strip() or "application/octet-stream"

    storage_client = getattr(request.app.state, "rustfs_client", None)
    opensearch_gateway = getattr(request.app.state, "opensearch_gateway", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)
    vision_registry = getattr(request.app.state, "vision_registry", None)
    result = await submit_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        title=resolved_title,
        raw_bytes=raw_bytes,
        mime_type=resolved_mime,
        client_doc_id=client_doc_id or None,
        vision_policy=vision_policy,
        caller_tags=caller_tags,
        directory_id=directory_id or None,
        wait_timeout_ms=wait_timeout_ms,
        settings=settings,
        storage_client=storage_client,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        vision_registry=vision_registry,
    )
    http_status = int(result.pop("http_status", 200))
    return api_response(http_code=http_status, code=http_status, data=result)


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
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    payload: DocumentMetadataUpdateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化更新文档标签与归属目录并同步刷新检索切块分面。"""
    updated = await update_document_metadata(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        tags=payload.tags,
        directory_id=payload.directory_id,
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
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    wait_timeout_ms: Annotated[int, Query(ge=0, le=60000)] = 12000,
) -> JSONResponse:
    """从对象存储读取文档原件并重新执行蓝绿解析构建。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    result = await reparse_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        wait_timeout_ms=wait_timeout_ms,
        settings=settings,
        storage_client=getattr(request.app.state, "rustfs_client", None),
        opensearch_gateway=getattr(request.app.state, "opensearch_gateway", None),
        model_gateway=getattr(request.app.state, "model_gateway", None),
        vision_registry=getattr(request.app.state, "vision_registry", None),
    )
    http_status = int(result.pop("http_status", 200))
    return api_response(http_code=http_status, code=http_status, data=result)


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
        storage_client=storage_client,
        settings=settings,
    )
    return Response(
        content=preview["content"],
        media_type=preview["media_type"],
        headers={
            "Cache-Control": "private, max-age=300",
            "ETag": f'"{preview["etag"]}"',
            "X-Preview-Renderer": preview["renderer"],
        },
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
    """按租户与知识库隔离范围返回上传时的原始二进制文档。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    raw = await get_document_raw_file(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        storage_client=storage_client,
        settings=settings,
    )
    encoded_name = quote(str(raw["filename"]))
    return Response(
        content=raw["content"],
        media_type=str(raw["media_type"]),
        headers={
            "Content-Disposition": f"inline; filename*=UTF-8''{encoded_name}",
            "Cache-Control": "private, max-age=300",
        },
    )


@router.get(
    "/documents/{doc_uid}/chunks",
    response_model=ApiResponseOut[DocumentChunkPageOut],
    summary="分页查询文档生效切块列表",
)
async def read_document_chunks(
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="文档全局唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    page: Annotated[int, Query(ge=1, description="当前页码（从 1 开始）")] = 1,
    size: Annotated[int, Query(ge=1, le=200, description="每页切块条数")] = 20,
) -> JSONResponse:
    """分页返回文档当前生效构建生成的检索切块明细。"""
    page_data = await list_document_chunks(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        page=page,
        size=size,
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
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """将文档标记为已删除、清除索引切块并写入 DELETE_VERSION 事务发件箱。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    opensearch_gateway = getattr(request.app.state, "opensearch_gateway", None)
    result = await delete_document(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        settings=settings,
        opensearch_gateway=opensearch_gateway,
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
    run_uid: Annotated[str, Path(min_length=1, max_length=36, description="入库执行唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """按租户与知识库隔离范围将待执行或运行中的入库任务标记为 CANCELLED，触发窗口边界安全中止。"""
    cancel_data = await cancel_ingest_run(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        run_uid=run_uid,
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
) -> JSONResponse:
    """按严格递增序号游标拉取当前知识库的增量变更事件。"""
    events_data = await list_outbox_events(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        after_seq=after_seq,
        limit=limit,
    )
    return api_response(data=events_data)
