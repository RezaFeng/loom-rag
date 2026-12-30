# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:45:00
# @Author  : yangyuexiong
# @File    : main.py
"""FastAPI 应用工厂与路由/中间件/控制台静态托管装配入口。"""

from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import Headers
from starlette.middleware.gzip import GZipResponder
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api import api_router
from app.api.v1.routes.mcp import router as mcp_router
from app.core.config import BASE_DIR, BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import ServiceStatus
from app.core.exception_handlers import register_exception_handlers
from app.core.lifespan import lifespan
from app.core.middleware import RequestBodyBudgetMiddleware, RequestContextMiddleware
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.system import RootHealthOut

_GZIP_SKIP_CONTENT_TYPE_PREFIXES: tuple[str, ...] = (
    "application/pdf",
    "application/octet-stream",
    "application/vnd.",
    "application/msword",
    "application/zip",
    "image/",
)


class _SelectiveGZipResponder(GZipResponder):
    """跳过二进制媒体类型的 GZip 响应器，避免对不可压缩二进制响应做无效 CPU 压缩。"""

    async def send_with_compression(self, message: Message) -> None:
        """在响应头阶段按前缀判定是否跳过 GZip 压缩。"""
        if message["type"] == "http.response.start":
            headers = Headers(raw=message.get("headers", []))
            media_type = headers.get("content-type", "").partition(";")[0].strip().lower()
            if media_type.startswith(_GZIP_SKIP_CONTENT_TYPE_PREFIXES):
                self.initial_message = message
                self.content_type_is_excluded = True
                await self.send(message)
                return
        await super().send_with_compression(message)


class SelectiveGZipMiddleware(GZipMiddleware):
    """带二进制媒体类型跳过能力的纯 ASGI GZip 中间件。"""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """仅对支持 gzip 且非二进制媒体类型的 HTTP 响应执行压缩。"""
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        if "gzip" in headers.get("Accept-Encoding", ""):
            responder: ASGIApp = _SelectiveGZipResponder(
                self.app,
                self.minimum_size,
                compresslevel=self.compresslevel,
                thread_minimum_size=self.thread_minimum_size,
                exclude_content_types=self.exclude_content_types,
            )
            await responder(scope, receive, send)
            return
        await super().__call__(scope, receive, send)


def _resolve_console_dist_dir(config: BaseConfig) -> Path:
    """解析控制台前端产物目录的绝对路径。"""
    raw_dir = Path(config.KB_CONSOLE_DIST_DIR).expanduser()
    if not raw_dir.is_absolute():
        raw_dir = BASE_DIR / raw_dir
    return raw_dir.resolve()


def _mount_console_spa(application: FastAPI, config: BaseConfig) -> None:
    """按配置在 /console 路径下挂载内置调试控制台及限定范围的 SPA 深链回退。"""
    if not config.KB_ENABLE_CONSOLE:
        return

    console_dir = _resolve_console_dist_dir(config)
    console_index = console_dir / "index.html"
    if not console_dir.is_dir() or not console_index.is_file():
        return

    assets_dir = console_dir / "assets"
    if assets_dir.is_dir():
        application.mount(
            "/console/assets",
            StaticFiles(directory=str(assets_dir)),
            name="console-assets",
        )

    viewer_assets_dir = console_dir / "file-viewer"
    if not viewer_assets_dir.is_dir():
        fallback_viewer_dir = (BASE_DIR / "web" / "public" / "file-viewer").resolve()
        if fallback_viewer_dir.is_dir():
            viewer_assets_dir = fallback_viewer_dir
    if viewer_assets_dir.is_dir():
        application.mount(
            "/console/file-viewer",
            StaticFiles(directory=str(viewer_assets_dir)),
            name="console-file-viewer",
        )

    office_fonts_dir = console_dir / "office-fonts"
    if not office_fonts_dir.is_dir():
        fallback_fonts_dir = (BASE_DIR / "web" / "public" / "office-fonts").resolve()
        if fallback_fonts_dir.is_dir():
            office_fonts_dir = fallback_fonts_dir
    if office_fonts_dir.is_dir():
        application.mount(
            "/console/office-fonts",
            StaticFiles(directory=str(office_fonts_dir)),
            name="console-office-fonts",
        )

    @application.get("/console", summary="访问内置调试控制台首页", include_in_schema=False)
    async def console_root() -> FileResponse:
        """返回内置调试控制台 SPA 入口页。"""
        return FileResponse(console_index)

    @application.get("/console/{full_path:path}", summary="内置调试控制台静态资源与深链回退", include_in_schema=False)
    async def console_spa_fallback(full_path: str) -> FileResponse:
        """优先返回 /console 目录内的静态文件，其余深链统一回退到 index.html。"""
        normalized = full_path.strip("/")
        if normalized:
            candidate = (console_dir / normalized).resolve()
            if candidate.is_relative_to(console_dir) and candidate.is_file():
                return FileResponse(candidate)
        return FileResponse(console_index)


def create_app(settings: BaseConfig | None = None) -> FastAPI:
    """创建并装配 FastAPI 应用，注册生命周期、中间件、异常处理、路由与可选控制台。"""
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

    application.add_middleware(SelectiveGZipMiddleware, minimum_size=1000, compresslevel=5)
    application.add_middleware(
        RequestContextMiddleware,
        log_headers=debug,
        log_body=debug,
        log_requests=debug,
        exclude_paths=[
            "/docs",
            "/openapi.json",
            "/redoc",
            "/v1/health",
            "/v1/health/live",
            "/v1/health/ready",
            "/static*",
            "/console/assets*",
            "/console/file-viewer*",
            "/console/office-fonts*",
        ],
        sensitive_headers=config.SENSITIVE_HEADERS,
        mask_sensitive_headers=config.MASK_SENSITIVE_HEADERS,
    )
    application.add_middleware(RequestBodyBudgetMiddleware)
    application.add_middleware(
        CORSMiddleware,
        allow_origins=config.ALLOW_ORIGINS,
        allow_credentials=config.ALLOW_CREDENTIALS,
        allow_methods=config.ALLOW_METHODS,
        allow_headers=config.ALLOW_HEADERS,
    )

    register_exception_handlers(application, debug)
    application.include_router(api_router)
    application.include_router(mcp_router)

    static_dir = Path(__file__).resolve().parent / "static"
    application.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @application.get(
        "/",
        response_model=ApiResponseOut[RootHealthOut],
        summary="检查根路径服务存活状态",
        tags=["系统健康"],
    )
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
            if (static_dir / "favicon.png").exists():
                favicon_url = "/static/favicon.png"
            elif config.KB_OFFLINE_STRICT:
                favicon_url = ""
            else:
                favicon_url = "https://fastapi.tiangolo.com/img/favicon.png"
            return get_swagger_ui_html(
                openapi_url=application.openapi_url or "/openapi.json",
                title=f"{application.title} Swagger UI",
                swagger_js_url="/static/swagger-ui-bundle.js" if local_assets else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.18.2/swagger-ui-bundle.js",
                swagger_css_url="/static/swagger-ui.css" if local_assets else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.18.2/swagger-ui.css",
                swagger_favicon_url=favicon_url,
            )

    _mount_console_spa(application, config)
    return application


app = create_app()
