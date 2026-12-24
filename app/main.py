# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:08:00
# @Author  : yangyuexiong
# @File    : main.py
"""FastAPI 应用工厂与路由/中间件装配入口。"""

from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app.api import api_router
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import ServiceStatus
from app.core.exception_handlers import register_exception_handlers
from app.core.lifespan import lifespan
from app.core.middleware import RequestContextMiddleware
from app.core.response import api_response


def create_app(settings: BaseConfig | None = None) -> FastAPI:
    """创建并装配 FastAPI 应用，注册生命周期、中间件、异常处理与路由。"""
    config = settings or get_config()
    debug = config.DEBUG

    application = FastAPI(
        title=config.DOCS_TITLE,
        description=config.DOCS_DESCRIPTION,
        summary=config.DOCS_SUMMARY,
        version=config.DOCS_VERSION,
        openapi_url=config.DOCS_OPENAPI_URL if config.DOCS_ENABLE else None,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
        debug=debug,
    )
    application.state.settings = config

    application.add_middleware(
        CORSMiddleware,
        allow_origins=config.ALLOW_ORIGINS,
        allow_credentials=config.ALLOW_CREDENTIALS,
        allow_methods=config.ALLOW_METHODS,
        allow_headers=config.ALLOW_HEADERS,
    )
    application.add_middleware(
        RequestContextMiddleware,
        log_headers=debug,
        log_body=debug,
        exclude_paths=[
            "/docs",
            "/openapi.json",
            "/redoc",
            "/static*",
        ],
        sensitive_headers=config.SENSITIVE_HEADERS,
        mask_sensitive_headers=config.MASK_SENSITIVE_HEADERS,
    )

    register_exception_handlers(application, debug)
    application.include_router(api_router)

    static_dir = Path(__file__).resolve().parent / "static"
    application.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @application.get("/", summary="检查根路径服务存活状态", tags=["系统健康"])
    async def root_health() -> JSONResponse:
        """返回统一格式的基础服务存活响应。"""
        return api_response(
            data={
                "status": ServiceStatus.OK.value,
            },
        )

    if config.DOCS_ENABLE:

        @application.get("/docs", summary="查看离线接口文档", include_in_schema=False)
        async def custom_swagger_ui_html() -> HTMLResponse:
            """在离线静态资源就绪时渲染本地 Swagger UI，严格离线模式下禁止外链 CDN。"""
            local_assets = (static_dir / "swagger-ui-bundle.js").exists() and (static_dir / "swagger-ui.css").exists()
            if not local_assets and config.KB_OFFLINE_STRICT:
                raise CustomException(
                    status_code=503,
                    detail="当前处于严格离线模式且未预置本地 Swagger 静态资源，请直接访问 /openapi.json",
                    custom_code=50301,
                )
            return get_swagger_ui_html(
                openapi_url=application.openapi_url or "/openapi.json",
                title=f"{application.title} Swagger UI",
                swagger_js_url="/static/swagger-ui-bundle.js" if local_assets else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.18.2/swagger-ui-bundle.js",
                swagger_css_url="/static/swagger-ui.css" if local_assets else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.18.2/swagger-ui.css",
                swagger_favicon_url="/static/favicon.png" if (static_dir / "favicon.png").exists() else "https://fastapi.tiangolo.com/img/favicon.png",
            )

    return application


app = create_app()
