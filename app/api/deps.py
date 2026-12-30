# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : deps.py
"""路由层通用依赖注入（多租户授权范围、可信鉴权边界与数据库会话）。"""

import contextlib
import hashlib
import hmac
import inspect
import time
from collections.abc import AsyncGenerator, AsyncIterator, Generator, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, ServiceCredential, get_config
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode
from app.core.telemetry import get_bound_trace_id
from app.db import session as db_session
from app.db.session import get_db_session
from app.services.access import (
    CachedCredentialScope,
    cache_credential_scope,
    get_cached_credential_scope,
    hash_credential_token,
    record_audit_log,
    resolve_credential_by_token,
)

_ADMIN_ROLES: frozenset[str] = frozenset({"admin", "operator"})
_WRITE_ROLES: frozenset[str] = frozenset({"admin", "operator", "read_write"})


def _no_db_session() -> AsyncSession | None:
    """FastAPI 占位依赖：避免鉴权依赖在整个请求期间持有数据库连接。"""
    return None


def _resolve_db_override(request: Request | None) -> object | None:
    """读取 FastAPI 应用上注册的 get_db_session 依赖覆盖（若存在）。"""
    if request is None:
        return None
    app_obj = getattr(request, "app", None)
    overrides = getattr(app_obj, "dependency_overrides", None)
    if isinstance(overrides, dict):
        return overrides.get(get_db_session)
    return None


def _credential_cache_namespace(request: Request | None) -> str:
    """按当前数据库引擎或依赖覆盖实例隔离鉴权缓存命名空间，防止跨隔离库误命中。"""
    override = _resolve_db_override(request)
    if override is not None:
        return f"override:{id(override)}"
    return f"engine:{id(db_session.engine)}"


@asynccontextmanager
async def open_db_session(request: Request | None = None) -> AsyncIterator[AsyncSession]:
    """按需开启短生命周期异步数据库会话并在退出时立即归还连接池。"""
    override = _resolve_db_override(request)
    if callable(override):
        resource = override()
        if isinstance(resource, AsyncGenerator):
            try:
                session = await resource.__anext__()
                yield session
            finally:
                await resource.aclose()
            return
        if isinstance(resource, Generator):
            try:
                session = next(resource)
                yield session
            finally:
                resource.close()
            return
        if inspect.isawaitable(resource):
            yield await resource
            return
        yield resource
        return
    async with db_session.AsyncSessionLocal() as session:
        yield session


@dataclass(frozen=True)
class TenantScope:
    """外部智能体平台透传或服务端凭据绑定的多租户、授权知识库集合、主体身份与角色范围。"""

    tenant_id: str
    kb_id: str
    authorized_kb_ids: frozenset[str]
    allow_historical: bool = False
    principal_id: str = "dev-console"
    role: str = "admin"

    @property
    def is_admin(self) -> bool:
        """判断当前调用主体是否具备管理员或运维操作角色。"""
        return self.role.strip().lower() in _ADMIN_ROLES

    @property
    def can_write(self) -> bool:
        """判断当前调用主体是否具备写入与文档/本体变更权限（禁止 retrieve_only 越权写入）。"""
        return self.role.strip().lower() in _WRITE_ROLES


def build_gateway_hmac_payload(
    *,
    timestamp: int,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: Iterable[str] | None,
    allow_historical: bool,
    principal_id: str = "",
    role: str = "",
    method: str = "",
    path: str = "",
) -> str:
    r"""构造 gateway_hmac 模式的规范签名载荷。

    规范格式为 9 行换行分隔文本：
        "{timestamp}\n{tenant_id}\n{kb_id}\n{sorted_authorized_kb_ids_csv}\n{allow_historical_lower}\n{principal_id}\n{role}\n{method}\n{path}"
    其中第 4 段在未显式提供 X-Authorized-KB-IDs 时规范化为目标 kb_id，在显式提供空集合时为空串；
    第 6~9 段绑定主体标识、角色及 HTTP 方法与路径，防请求头剥离提权与跨接口重放。
    """
    cleaned_tenant = tenant_id.strip()
    cleaned_kb = kb_id.strip()
    normalized_kbs = ([cleaned_kb] if cleaned_kb else []) if authorized_kb_ids is None else sorted({item.strip() for item in authorized_kb_ids if item.strip()})
    cleaned_principal = principal_id.strip()
    cleaned_role = role.strip().lower()
    cleaned_method = method.strip().upper()
    cleaned_path = path.strip()
    return (
        f"{timestamp}\n{cleaned_tenant}\n{cleaned_kb}\n{','.join(normalized_kbs)}\n"
        f"{str(allow_historical).lower()}\n{cleaned_principal}\n{cleaned_role}\n{cleaned_method}\n{cleaned_path}"
    )


def compute_gateway_hmac_signature(
    *,
    secret: str,
    timestamp: int,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: Iterable[str] | None,
    allow_historical: bool,
    principal_id: str = "",
    role: str = "",
    method: str = "",
    path: str = "",
) -> str:
    """基于 HMAC-SHA256 计算 gateway_hmac 请求头十六进制签名。"""
    payload = build_gateway_hmac_payload(
        timestamp=timestamp,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
        allow_historical=allow_historical,
        principal_id=principal_id,
        role=role,
        method=method,
        path=path,
    )
    return hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()


def _extract_service_token(authorization: str | None, x_service_token: str | None) -> str | None:
    """从 Authorization Bearer 或 X-Service-Token 请求头提取服务令牌。"""
    if authorization and authorization.strip():
        scheme, _, token = authorization.strip().partition(" ")
        if scheme.lower() == "bearer" and token.strip():
            return token.strip()
        return None
    if x_service_token and x_service_token.strip():
        return x_service_token.strip()
    return None


def _parse_forwarded_tenant_scope(
    *,
    settings: BaseConfig,
    x_tenant_id: str | None,
    x_kb_id: str | None,
    x_authorized_kb_ids: str | None,
    x_allow_historical: bool,
    principal_id: str | None = None,
    role: str | None = None,
) -> TenantScope:
    """解析并校验可信网关或开发环境透传的租户、目标知识库与授权知识库交集。"""
    tenant_id = (x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip()
    kb_id = (x_kb_id or settings.KB_DEFAULT_KB_ID).strip()
    if not tenant_id or not kb_id:
        raise CustomException(status_code=400, detail="租户标识或知识库标识不能为空", custom_code=40001)
    if len(tenant_id) > 64 or len(kb_id) > 64:
        raise CustomException(status_code=400, detail="租户标识或知识库标识长度超过 64 字符限制", custom_code=40002)

    if x_authorized_kb_ids is not None:
        parsed_authorized = {item.strip() for item in x_authorized_kb_ids.split(",") if item.strip()}
        if any(len(item) > 64 for item in parsed_authorized):
            raise CustomException(status_code=400, detail="授权知识库标识长度超过 64 字符限制", custom_code=40002)
        if "*" not in parsed_authorized and kb_id not in parsed_authorized:
            raise CustomException(
                status_code=403,
                detail="当前请求未获目标知识库访问授权",
                custom_code=40301,
            )
        effective_kb_ids = frozenset(parsed_authorized)
    else:
        effective_kb_ids = frozenset({kb_id})

    cleaned_principal = (principal_id or "dev-console").strip() or "dev-console"
    cleaned_role = (role or "admin").strip().lower() or "admin"
    return TenantScope(
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=effective_kb_ids,
        allow_historical=x_allow_historical,
        principal_id=cleaned_principal,
        role=cleaned_role,
    )


def _build_scope_from_credential(
    *,
    settings: BaseConfig,
    credential: ServiceCredential,
    x_kb_id: str | None,
) -> TenantScope:
    """严格根据服务端绑定凭据构建 TenantScope，防止客户端请求头越权篡改租户、知识库集合、主体身份与角色。"""
    authorized_kb_ids = frozenset(credential.authorized_kb_ids)
    has_wildcard = "*" in authorized_kb_ids
    if x_kb_id is not None and x_kb_id.strip():
        kb_id = x_kb_id.strip()
        if len(kb_id) > 64:
            raise CustomException(status_code=400, detail="租户标识或知识库标识长度超过 64 字符限制", custom_code=40002)
        if not has_wildcard and kb_id not in authorized_kb_ids:
            raise CustomException(
                status_code=403,
                detail="当前请求未获目标知识库访问授权",
                custom_code=40301,
            )
    elif credential.kb_id:
        kb_id = credential.kb_id
    elif has_wildcard or settings.KB_DEFAULT_KB_ID in authorized_kb_ids:
        kb_id = settings.KB_DEFAULT_KB_ID
    else:
        kb_id = credential.authorized_kb_ids[0]

    return TenantScope(
        tenant_id=credential.tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
        allow_historical=credential.allow_historical,
        principal_id=(credential.principal_id or f"svc:{credential.tenant_id}").strip(),
        role=(credential.role or "retrieve_only").strip().lower(),
    )


async def _authenticate_service_token(
    *,
    request: Request | None,
    settings: BaseConfig,
    db: AsyncSession | None,
    x_tenant_id: str | None,
    x_kb_id: str | None,
    x_authorized_kb_ids: str | None,
    x_allow_historical: bool,
    authorization: str | None,
    x_service_token: str | None,
    x_principal_id: str | None = None,
    x_principal_role: str | None = None,
) -> TenantScope:
    """在 service_token 模式下验证静态配置或数据库持久化的未吊销凭据并解析受控的 TenantScope。"""
    presented_token = _extract_service_token(authorization, x_service_token)
    if presented_token is None:
        raise CustomException(status_code=401, detail="缺少有效的服务鉴权令牌", custom_code=40101)

    try:
        sha256_index = settings.get_service_credentials_sha256_index()
    except ValueError as exc:
        raise CustomException(status_code=500, detail="服务端鉴权凭据配置异常", custom_code=50001) from exc

    token_sha256 = hash_credential_token(presented_token)
    indexed_entry = sha256_index.get(token_sha256)
    if indexed_entry is not None:
        configured_token, matched_credential = indexed_entry
        if hmac.compare_digest(presented_token, configured_token):
            return _build_scope_from_credential(
                settings=settings,
                credential=matched_credential,
                x_kb_id=x_kb_id,
            )

    gateway_token = settings.AUTH_GATEWAY_TOKEN.strip()
    if gateway_token and hmac.compare_digest(presented_token, gateway_token):
        return _parse_forwarded_tenant_scope(
            settings=settings,
            x_tenant_id=x_tenant_id,
            x_kb_id=x_kb_id,
            x_authorized_kb_ids=x_authorized_kb_ids,
            x_allow_historical=x_allow_historical,
            principal_id=x_principal_id or f"gateway:{(x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip()}",
            role=x_principal_role or "admin",
        )

    cache_ns = _credential_cache_namespace(request)
    cached_scope = get_cached_credential_scope(token_sha256, namespace=cache_ns)
    if cached_scope is None:
        if db is not None:
            db_cred = await resolve_credential_by_token(db, raw_token=presented_token)
        else:
            async with open_db_session(request) as auth_db:
                db_cred = await resolve_credential_by_token(auth_db, raw_token=presented_token)
        if db_cred is not None:
            raw_kbs = [str(item).strip() for item in (db_cred.authorized_kb_ids_json or []) if str(item).strip()]
            if not raw_kbs and db_cred.kb_id and db_cred.kb_id.strip():
                raw_kbs = [db_cred.kb_id.strip()]
            if not raw_kbs:
                raise CustomException(
                    status_code=403,
                    detail="当前接入凭证未绑定任何授权知识库",
                    custom_code=40301,
                )
            cached_scope = CachedCredentialScope(
                credential_uid=db_cred.credential_uid,
                tenant_id=db_cred.tenant_id,
                kb_id=db_cred.kb_id,
                authorized_kb_ids=tuple(raw_kbs),
                allow_historical=bool(db_cred.allow_historical),
                scope=(db_cred.scope or "retrieve_only").strip().lower(),
            )
            cache_credential_scope(token_sha256, cached_scope, namespace=cache_ns)

    if cached_scope is not None:
        bound_cred = ServiceCredential(
            tenant_id=cached_scope.tenant_id,
            authorized_kb_ids=cached_scope.authorized_kb_ids,
            kb_id=cached_scope.kb_id,
            allow_historical=cached_scope.allow_historical,
            principal_id=cached_scope.credential_uid,
            role=cached_scope.scope,
        )
        return _build_scope_from_credential(
            settings=settings,
            credential=bound_cred,
            x_kb_id=x_kb_id,
        )

    raise CustomException(status_code=401, detail="服务鉴权令牌无效", custom_code=40101)


def _verify_gateway_hmac(
    *,
    settings: BaseConfig,
    x_tenant_id: str | None,
    x_kb_id: str | None,
    x_authorized_kb_ids: str | None,
    x_allow_historical: bool,
    x_gateway_timestamp: str | None,
    x_gateway_signature: str | None,
    x_principal_id: str | None = None,
    x_principal_role: str | None = None,
    method: str = "",
    path: str = "",
) -> None:
    """在 gateway_hmac 模式下校验时间戳偏差窗口与 HMAC-SHA256 请求头签名（含主体角色与请求方法路径）。"""
    secret = settings.AUTH_GATEWAY_HMAC_SECRET.strip()
    if not secret:
        raise CustomException(status_code=401, detail="网关 HMAC 鉴权未配置密钥", custom_code=40101)
    if x_gateway_timestamp is None or not x_gateway_timestamp.strip():
        raise CustomException(status_code=401, detail="缺少网关签名时间戳", custom_code=40101)
    if x_gateway_signature is None or not x_gateway_signature.strip():
        raise CustomException(status_code=401, detail="缺少网关请求签名", custom_code=40101)

    try:
        timestamp = int(x_gateway_timestamp.strip())
    except ValueError as exc:
        raise CustomException(status_code=401, detail="网关签名时间戳格式无效", custom_code=40101) from exc

    if abs(time.time() - timestamp) > settings.AUTH_CLOCK_SKEW_SECONDS:
        raise CustomException(status_code=401, detail="网关签名时间戳超出允许时钟偏差窗口", custom_code=40101)

    tenant_id = (x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip()
    kb_id = (x_kb_id or settings.KB_DEFAULT_KB_ID).strip()
    parsed_authorized = None if x_authorized_kb_ids is None else [item.strip() for item in x_authorized_kb_ids.split(",") if item.strip()]
    expected_signature = compute_gateway_hmac_signature(
        secret=secret,
        timestamp=timestamp,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=parsed_authorized,
        allow_historical=x_allow_historical,
        principal_id=(x_principal_id or "").strip(),
        role=(x_principal_role or "").strip().lower(),
        method=method,
        path=path,
    )
    if not hmac.compare_digest(x_gateway_signature.strip().lower(), expected_signature):
        raise CustomException(status_code=401, detail="网关请求签名校验失败", custom_code=40101)


async def get_tenant_scope(
    request: Request,
    db: Annotated[AsyncSession | None, Depends(_no_db_session)] = None,
    x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID"),
    x_kb_id: str | None = Header(default=None, alias="X-KB-ID"),
    x_authorized_kb_ids: str | None = Header(default=None, alias="X-Authorized-KB-IDs"),
    x_allow_historical: bool = Header(default=False, alias="X-Allow-Historical"),
    authorization: str | None = Header(default=None, alias="Authorization"),
    x_service_token: str | None = Header(default=None, alias="X-Service-Token"),
    x_gateway_timestamp: str | None = Header(default=None, alias="X-Gateway-Timestamp"),
    x_gateway_signature: str | None = Header(default=None, alias="X-Gateway-Signature"),
    x_principal_id: Annotated[str | None, Header(alias="X-Principal-ID")] = None,
    x_principal_role: Annotated[str | None, Header(alias="X-Principal-Role")] = None,
) -> TenantScope:
    """按当前 AUTH_MODE 鉴权并解析请求的多租户、目标知识库、主体身份与角色范围。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()

    try:
        if settings.AUTH_MODE == AuthMode.SERVICE_TOKEN:
            return await _authenticate_service_token(
                request=request,
                settings=settings,
                db=db,
                x_tenant_id=x_tenant_id,
                x_kb_id=x_kb_id,
                x_authorized_kb_ids=x_authorized_kb_ids,
                x_allow_historical=x_allow_historical,
                authorization=authorization,
                x_service_token=x_service_token,
                x_principal_id=x_principal_id,
                x_principal_role=x_principal_role,
            )

        if settings.AUTH_MODE == AuthMode.GATEWAY_HMAC:
            _verify_gateway_hmac(
                settings=settings,
                x_tenant_id=x_tenant_id,
                x_kb_id=x_kb_id,
                x_authorized_kb_ids=x_authorized_kb_ids,
                x_allow_historical=x_allow_historical,
                x_gateway_timestamp=x_gateway_timestamp,
                x_gateway_signature=x_gateway_signature,
                x_principal_id=x_principal_id,
                x_principal_role=x_principal_role,
                method=request.method,
                path=request.url.path,
            )
            return _parse_forwarded_tenant_scope(
                settings=settings,
                x_tenant_id=x_tenant_id,
                x_kb_id=x_kb_id,
                x_authorized_kb_ids=x_authorized_kb_ids,
                x_allow_historical=x_allow_historical,
                principal_id=x_principal_id or f"gateway-hmac:{(x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip()}",
                role=x_principal_role or "retrieve_only",
            )

        return _parse_forwarded_tenant_scope(
            settings=settings,
            x_tenant_id=x_tenant_id,
            x_kb_id=x_kb_id,
            x_authorized_kb_ids=x_authorized_kb_ids,
            x_allow_historical=x_allow_historical,
            principal_id=x_principal_id or "dev-console",
            role=x_principal_role or "admin",
        )
    except CustomException as exc:
        if exc.status_code == 403 and exc.custom_code == 40301:
            await _record_access_denied_audit_short_lived(
                db=db,
                request=request,
                tenant_id=(x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip() or settings.KB_DEFAULT_TENANT_ID,
                kb_id=(x_kb_id or settings.KB_DEFAULT_KB_ID).strip() or settings.KB_DEFAULT_KB_ID,
                actor=(x_principal_id or "anonymous").strip() or "anonymous",
                resource_type="knowledge_base",
                resource_uid=(x_kb_id or request.url.path).strip() or request.url.path,
                reason="unauthorized_kb:40301",
            )
        raise


async def _record_access_denied_audit(
    db: AsyncSession,
    *,
    request: Request,
    tenant_id: str,
    kb_id: str | None,
    actor: str,
    resource_type: str,
    resource_uid: str,
    reason: str,
) -> None:
    """尽最大努力落盘 403 越权访问审计日志，数据库不可用时绝不掩盖原始 403 响应。"""
    with contextlib.suppress(Exception):
        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            domain="access",
            command=f"denied:{request.method}:{request.url.path}",
            actor=actor,
            resource_type=resource_type,
            resource_uid=resource_uid,
            reason=reason,
            trace_id=get_bound_trace_id(),
            auto_commit=True,
        )


async def _record_access_denied_audit_short_lived(
    *,
    db: AsyncSession | None,
    request: Request,
    tenant_id: str,
    kb_id: str | None,
    actor: str,
    resource_type: str,
    resource_uid: str,
    reason: str,
) -> None:
    """使用已有会话或按需开启短会话落盘 403 越权审计，避免长持连接。"""
    if db is not None:
        await _record_access_denied_audit(
            db,
            request=request,
            tenant_id=tenant_id,
            kb_id=kb_id,
            actor=actor,
            resource_type=resource_type,
            resource_uid=resource_uid,
            reason=reason,
        )
        return
    with contextlib.suppress(Exception):
        async with open_db_session(request) as audit_db:
            await _record_access_denied_audit(
                audit_db,
                request=request,
                tenant_id=tenant_id,
                kb_id=kb_id,
                actor=actor,
                resource_type=resource_type,
                resource_uid=resource_uid,
                reason=reason,
            )


async def ensure_kb_authorized(
    db: AsyncSession,
    *,
    request: Request,
    scope: TenantScope,
    target_kb_id: str,
    detail: str = "当前请求未获目标知识库访问授权",
) -> str:
    """校验目标知识库是否处于当前主体授权范围内，越权时记录 40301 审计并抛出 403。"""
    cleaned = target_kb_id.strip()
    if not cleaned or ("*" not in scope.authorized_kb_ids and cleaned not in scope.authorized_kb_ids):
        await _record_access_denied_audit(
            db,
            request=request,
            tenant_id=scope.tenant_id,
            kb_id=cleaned or scope.kb_id,
            actor=scope.principal_id,
            resource_type="knowledge_base",
            resource_uid=cleaned or scope.kb_id,
            reason="unauthorized_kb:40301",
        )
        raise CustomException(
            status_code=403,
            detail=detail,
            custom_code=40301,
        )
    return cleaned


async def require_write_scope(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> TenantScope:
    """校验当前调用主体具备写入权限（read_write / operator / admin），普通只读检索凭证拒绝 403 并落审计。"""
    if not scope.can_write:
        await _record_access_denied_audit_short_lived(
            db=None,
            request=request,
            tenant_id=scope.tenant_id,
            kb_id=scope.kb_id,
            actor=scope.principal_id,
            resource_type="api_endpoint",
            resource_uid=request.url.path,
            reason="permission_denied:40302",
        )
        raise CustomException(
            status_code=403,
            detail="当前凭证或角色仅限检索，无权执行写入或变更操作（需要 read_write/operator/admin）",
            custom_code=40302,
        )
    return scope


async def require_admin_scope(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> TenantScope:
    """校验当前调用主体具备管理员或运维角色（admin / operator），普通检索凭证拒绝 403 并落审计。"""
    if not scope.is_admin:
        await _record_access_denied_audit_short_lived(
            db=None,
            request=request,
            tenant_id=scope.tenant_id,
            kb_id=scope.kb_id,
            actor=scope.principal_id,
            resource_type="api_endpoint",
            resource_uid=request.url.path,
            reason="permission_denied:40302",
        )
        raise CustomException(
            status_code=403,
            detail="当前凭证或角色无权执行运维管理操作，需要管理员或运维角色（admin/operator）",
            custom_code=40302,
        )
    return scope


__all__ = [
    "TenantScope",
    "build_gateway_hmac_payload",
    "compute_gateway_hmac_signature",
    "ensure_kb_authorized",
    "get_db_session",
    "get_tenant_scope",
    "open_db_session",
    "require_admin_scope",
    "require_write_scope",
]
