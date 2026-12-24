# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : router.py
"""v1 版本路由聚合入口。"""

from fastapi import APIRouter

from app.api.v1.routes.health import router as health_router

api_v1_router = APIRouter(prefix="/v1")
api_v1_router.include_router(health_router)

__all__ = [
    "api_v1_router",
]
