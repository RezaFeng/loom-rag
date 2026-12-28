# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:42:00
# @Author  : yangyuexiong
# @File    : lexicon.py
"""语料词库冷启动、IK 远程扩展词典（ETag/304）与同义词查询路由。"""

from email.utils import format_datetime
from typing import Annotated

from fastapi import APIRouter, Body, Depends, Header, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope, require_admin_scope
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.lexicon import LexiconBootstrapIn, LexiconBootstrapOut, SynonymListOut
from app.services.vocabulary.lexicon import bootstrap_corpus_lexicon, build_ik_ext_dict, list_kb_synonyms

router = APIRouter(
    prefix="/lexicon",
    tags=["词库与同义词"],
    dependencies=[Depends(get_tenant_scope)],
)


def _if_none_match_matches(if_none_match: str | None, current_etag: str) -> bool:
    """按 RFC 9110 规则校验 ``If-None-Match`` 请求头是否命中当前 ETag。"""
    if not if_none_match or not if_none_match.strip():
        return False
    normalized_current = current_etag.strip()
    if normalized_current.startswith("W/"):
        normalized_current = normalized_current[2:].strip()

    for raw_candidate in if_none_match.split(","):
        candidate = raw_candidate.strip()
        if not candidate:
            continue
        if candidate == "*":
            return True
        if candidate.startswith("W/"):
            candidate = candidate[2:].strip()
        if candidate == normalized_current:
            return True
    return False


@router.get(
    "/ik-ext-dict",
    summary="导出 OpenSearch IK 远程扩展词典（支持 ETag 与 304 Not Modified）",
)
async def get_ik_ext_dict(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    if_none_match: Annotated[str | None, Header(alias="If-None-Match")] = None,
) -> Response:
    """按租户与知识库导出换行分隔的 IK 扩展词典并校验 ``If-None-Match`` 条件请求。"""
    body, etag, last_modified = await build_ik_ext_dict(db, scope.tenant_id, scope.kb_id)
    headers = {
        "ETag": etag,
        "Last-Modified": format_datetime(last_modified, usegmt=True),
        "Cache-Control": "no-cache",
    }
    if _if_none_match_matches(if_none_match, etag):
        return Response(status_code=304, headers=headers)
    return PlainTextResponse(
        content=body,
        status_code=200,
        media_type="text/plain; charset=utf-8",
        headers=headers,
    )


@router.post(
    "/bootstrap",
    response_model=ApiResponseOut[LexiconBootstrapOut],
    summary="触发语料词库冷启动扫描与幂等入库",
)
async def trigger_lexicon_bootstrap(
    request: Request,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    payload: Annotated[LexiconBootstrapIn | None, Body()] = None,
) -> JSONResponse:
    """扫描当前知识库活跃切块语料并幂等提取高频领域词条与同义词。"""
    opts = payload or LexiconBootstrapIn()
    result = await bootstrap_corpus_lexicon(
        db,
        scope.tenant_id,
        scope.kb_id,
        min_freq=opts.min_freq,
        max_terms=opts.max_terms,
        min_term_len=opts.min_term_len,
        max_term_len=opts.max_term_len,
        storage_client=getattr(request.app.state, "rustfs_client", None),
        settings=getattr(request.app.state, "settings", None),
    )
    return api_response(data=result)


@router.get(
    "/synonyms",
    response_model=ApiResponseOut[SynonymListOut],
    summary="查询当前知识库有效同义词列表",
)
async def read_kb_synonyms(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """列出当前租户与知识库下全部有效同义词明细与检索扩展映射表。"""
    result = await list_kb_synonyms(db, scope.tenant_id, scope.kb_id)
    return api_response(data=result)
