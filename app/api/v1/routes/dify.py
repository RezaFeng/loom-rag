# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : dify.py
"""Dify 外部知识库标准检索协议兼容路由。"""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db_session, get_tenant_scope
from app.core.custom_exception import CustomException
from app.schemas.retrieval import DifyRetrievalIn, DifyRetrievalOut
from app.services.retrieval_service import execute_retrieval

router = APIRouter(tags=["Dify 兼容协议"])


def _index_citations(raw_citations: Any) -> dict[str, dict[str, Any]]:
    """将列表或字典形式的 _meta.citations 统一索引为按 ref_id 映射的字典。"""
    if isinstance(raw_citations, dict):
        return {str(k): v for k, v in raw_citations.items() if isinstance(v, dict)}
    if isinstance(raw_citations, list):
        return {str(item["ref_id"]): item for item in raw_citations if isinstance(item, dict) and item.get("ref_id")}
    return {}


@router.post(
    "/dify/retrieval",
    response_model=DifyRetrievalOut,
    summary="Dify 外部知识库标准检索接口",
)
async def dify_retrieval(
    request: Request,
    payload: DifyRetrievalIn,
    db: Annotated[AsyncSession, Depends(get_db_session)],
    x_tenant_id: Annotated[str | None, Header(alias="X-Tenant-ID")] = None,
    x_kb_id: Annotated[str | None, Header(alias="X-KB-ID")] = None,
    x_authorized_kb_ids: Annotated[str | None, Header(alias="X-Authorized-KB-IDs")] = None,
    x_allow_historical: Annotated[bool, Header(alias="X-Allow-Historical")] = False,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    x_service_token: Annotated[str | None, Header(alias="X-Service-Token")] = None,
    x_gateway_timestamp: Annotated[str | None, Header(alias="X-Gateway-Timestamp")] = None,
    x_gateway_signature: Annotated[str | None, Header(alias="X-Gateway-Signature")] = None,
) -> JSONResponse:
    """校验授权知识库集合并按 Dify 外部知识库协议格式返回 records 列表。"""
    scope = get_tenant_scope(
        request=request,
        x_tenant_id=x_tenant_id,
        x_kb_id=x_kb_id or payload.knowledge_id,
        x_authorized_kb_ids=x_authorized_kb_ids,
        x_allow_historical=x_allow_historical,
        authorization=authorization,
        x_service_token=x_service_token,
        x_gateway_timestamp=x_gateway_timestamp,
        x_gateway_signature=x_gateway_signature,
    )
    if payload.knowledge_id not in scope.authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )

    opensearch_gateway = getattr(request.app.state, "opensearch_gateway", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)
    settings = getattr(request.app.state, "settings", None)
    result = await execute_retrieval(
        db,
        tenant_id=scope.tenant_id,
        kb_id=payload.knowledge_id,
        query=payload.query,
        profile="default",
        top_k=payload.retrieval_setting.top_k,
        include_abolished=False,
        allow_historical=scope.allow_historical,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        settings=settings,
    )

    score_threshold = float(payload.retrieval_setting.score_threshold)
    citation_index = _index_citations(result.get("_meta", {}).get("citations"))
    records: list[dict[str, Any]] = []
    for item in result.get("evidences", []):
        score = float(item.get("score", 0.0))
        if score < score_threshold:
            continue
        ref_id = str(item.get("ref_id") or "")
        citation_meta = citation_index.get(ref_id, {})
        records.append(
            {
                "content": str(item.get("content") or item.get("text") or item.get("chunk_text") or ""),
                "score": score,
                "title": str(item.get("doc_title") or item.get("title") or payload.knowledge_id),
                "metadata": {
                    "doc_uid": item.get("doc_uid") or citation_meta.get("doc_uid"),
                    "doc_version": citation_meta.get("doc_version"),
                    "build_uid": citation_meta.get("build_uid"),
                    "chunk_uid": item.get("chunk_uid") or citation_meta.get("chunk_uid"),
                    "node_id": citation_meta.get("node_id"),
                    "page_start": item.get("page_start") or citation_meta.get("page_start", 1),
                    "heading_path": item.get("heading_path") or citation_meta.get("heading_path", ""),
                    "std_code": citation_meta.get("std_code"),
                    "doc_year": citation_meta.get("doc_year"),
                    "lifecycle_status": citation_meta.get("lifecycle_status"),
                    "is_amendment": bool(item.get("is_amendment", citation_meta.get("is_amendment", False))),
                    "amendment_of_doc_uid": item.get("amendment_of_doc_uid") or citation_meta.get("amendment_of_doc_uid"),
                    "is_ref_walk": bool(item.get("is_ref_walk", citation_meta.get("is_ref_walk", False))),
                    "prov_boxes": list(citation_meta.get("prov_boxes") or []),
                    "ref_id": ref_id,
                },
            },
        )

    return JSONResponse(
        status_code=200,
        content={
            "records": records,
        },
    )
