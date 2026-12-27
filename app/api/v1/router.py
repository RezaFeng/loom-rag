# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : router.py
"""v1 版本路由聚合入口。"""

from fastapi import APIRouter

from app.api.v1.routes.admin import router as admin_router
from app.api.v1.routes.dify import router as dify_router
from app.api.v1.routes.documents import router as documents_router
from app.api.v1.routes.health import router as health_router
from app.api.v1.routes.lexicon import router as lexicon_router
from app.api.v1.routes.mcp import router as mcp_router
from app.api.v1.routes.ontology import router as ontology_router
from app.api.v1.routes.releases import router as releases_router
from app.api.v1.routes.retrieve import router as retrieve_router
from app.api.v1.routes.tables import router as tables_router

api_v1_router = APIRouter(prefix="/v1")
api_v1_router.include_router(health_router)
api_v1_router.include_router(documents_router)
api_v1_router.include_router(retrieve_router)
api_v1_router.include_router(dify_router)
api_v1_router.include_router(lexicon_router)
api_v1_router.include_router(tables_router)
api_v1_router.include_router(mcp_router)
api_v1_router.include_router(ontology_router)
api_v1_router.include_router(releases_router)
api_v1_router.include_router(admin_router)

__all__ = [
    "api_v1_router",
]
