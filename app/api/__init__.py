# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""顶层路由聚合包。"""

from fastapi import APIRouter

from app.api.v1.router import api_v1_router

api_router = APIRouter(
    responses={
        404: {
            "description": "请求资源不存在",
        },
    },
)
api_router.include_router(api_v1_router)

__all__ = [
    "api_router",
]
