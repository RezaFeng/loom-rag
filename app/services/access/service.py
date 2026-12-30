# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:25:00
# @Author  : yangyuexiong
# @File    : service.py
"""接入鉴权凭证数据库持久化、实时吊销与受审计操作日志服务（access 域独占写 kb_credentials 与 kb_audit_logs）。"""

import hashlib
import secrets
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.models.access import KbAuditLog, KbCredential
from app.models.base import shanghai_now
from app.utils.uuid_tools import generate_uuid7

_SCOPE_LABELS: dict[str, str] = {
    "retrieve_only": "仅限检索",
    "read_write": "读写管理",
    "operator": "运维操作",
    "admin": "全量管理",
}
_VALID_CREDENTIAL_SCOPES: frozenset[str] = frozenset(_SCOPE_LABELS.keys())
_CREDENTIAL_CACHE_TTL_SECONDS: float = 3.0
_CREDENTIAL_CACHE_MAX_SIZE: int = 4096


@dataclass(frozen=True, slots=True)
class CachedCredentialScope:
    """数据库接入凭证的不可变授权范围元数据快照，用于短 TTL 鉴权缓存。"""

    credential_uid: str
    tenant_id: str
    kb_id: str | None
    authorized_kb_ids: tuple[str, ...]
    allow_historical: bool
    scope: str


_CREDENTIAL_CACHE_LOCK = threading.Lock()
_CREDENTIAL_CACHE: dict[tuple[str, str], tuple[float, CachedCredentialScope]] = {}
_CREDENTIAL_UID_INDEX: dict[str, set[tuple[str, str]]] = {}
_TOKEN_HASH_INDEX: dict[str, set[tuple[str, str]]] = {}


def _drop_cache_key_locked(cache_key: tuple[str, str]) -> None:
    """在持有缓存锁的前提下移除单个缓存键并同步维护辅助索引。"""
    entry = _CREDENTIAL_CACHE.pop(cache_key, None)
    _, token_sha256 = cache_key
    token_keys = _TOKEN_HASH_INDEX.get(token_sha256)
    if token_keys is not None:
        token_keys.discard(cache_key)
        if not token_keys:
            _TOKEN_HASH_INDEX.pop(token_sha256, None)
    if entry is not None:
        cred_uid = entry[1].credential_uid
        uid_keys = _CREDENTIAL_UID_INDEX.get(cred_uid)
        if uid_keys is not None:
            uid_keys.discard(cache_key)
            if not uid_keys:
                _CREDENTIAL_UID_INDEX.pop(cred_uid, None)


def get_cached_credential_scope(
    token_sha256: str,
    *,
    namespace: str = "default",
) -> CachedCredentialScope | None:
    """按令牌摘要读取未过期的不可变凭证范围快照，命中时免数据库查询。"""
    cache_key = (namespace, token_sha256)
    now = time.monotonic()
    with _CREDENTIAL_CACHE_LOCK:
        entry = _CREDENTIAL_CACHE.get(cache_key)
        if entry is None:
            return None
        expires_at, scope_meta = entry
        if expires_at <= now:
            _drop_cache_key_locked(cache_key)
            return None
        return scope_meta


def cache_credential_scope(
    token_sha256: str,
    scope_meta: CachedCredentialScope,
    *,
    namespace: str = "default",
    ttl_seconds: float = _CREDENTIAL_CACHE_TTL_SECONDS,
) -> None:
    """将数据库凭证的不可变授权元数据写入短 TTL 内存缓存。"""
    ttl = max(0.0, float(ttl_seconds))
    if ttl <= 0.0:
        return
    cache_key = (namespace, token_sha256)
    now = time.monotonic()
    expires_at = now + ttl
    with _CREDENTIAL_CACHE_LOCK:
        if len(_CREDENTIAL_CACHE) >= _CREDENTIAL_CACHE_MAX_SIZE and cache_key not in _CREDENTIAL_CACHE:
            expired_keys = [key for key, (exp, _) in _CREDENTIAL_CACHE.items() if exp <= now]
            for key in expired_keys:
                _drop_cache_key_locked(key)
            if len(_CREDENTIAL_CACHE) >= _CREDENTIAL_CACHE_MAX_SIZE:
                oldest_key = next(iter(_CREDENTIAL_CACHE))
                _drop_cache_key_locked(oldest_key)
        if cache_key in _CREDENTIAL_CACHE:
            _drop_cache_key_locked(cache_key)
        _CREDENTIAL_CACHE[cache_key] = (expires_at, scope_meta)
        _CREDENTIAL_UID_INDEX.setdefault(scope_meta.credential_uid, set()).add(cache_key)
        _TOKEN_HASH_INDEX.setdefault(token_sha256, set()).add(cache_key)


def evict_credential_cache(
    *,
    cred_id: str | None = None,
    token_sha256: str | None = None,
) -> None:
    """立即驱逐指定凭证或令牌摘要的鉴权缓存（全省略时清空全部缓存）。"""
    with _CREDENTIAL_CACHE_LOCK:
        if cred_id is None and token_sha256 is None:
            _CREDENTIAL_CACHE.clear()
            _CREDENTIAL_UID_INDEX.clear()
            _TOKEN_HASH_INDEX.clear()
            return
        keys_to_drop: set[tuple[str, str]] = set()
        if cred_id is not None:
            keys_to_drop.update(_CREDENTIAL_UID_INDEX.get(cred_id, ()))
        if token_sha256 is not None:
            keys_to_drop.update(_TOKEN_HASH_INDEX.get(token_sha256, ()))
        for cache_key in keys_to_drop:
            _drop_cache_key_locked(cache_key)


def hash_credential_token(raw_token: str) -> str:
    """计算服务凭证原始令牌的确定性 SHA-256 十六进制摘要。"""
    return hashlib.sha256(raw_token.strip().encode("utf-8")).hexdigest()


def _serialize_credential(row: KbCredential) -> dict[str, Any]:
    """将凭证 ORM 记录序列化为控制台与 API 安全元数据字典（永不回传原始密钥）。"""
    created_dt = row.create_time or shanghai_now(naive=True)
    return {
        "id": row.credential_uid,
        "credential_uid": row.credential_uid,
        "tenant_id": row.tenant_id,
        "name": row.name,
        "prefix": row.token_prefix,
        "scope": row.scope,
        "scope_label": _SCOPE_LABELS.get(row.scope, row.scope),
        "kb_id": row.kb_id,
        "authorized_kb_ids": list(row.authorized_kb_ids_json or []),
        "allow_historical": bool(row.allow_historical),
        "created_at": created_dt.strftime("%Y-%m-%d"),
        "revoked": bool(row.revoked),
        "revision": int(row.revision),
    }


async def record_audit_log(
    db: AsyncSession,
    *,
    tenant_id: str,
    domain: str,
    command: str,
    actor: str,
    resource_type: str,
    resource_uid: str,
    kb_id: str | None = None,
    idempotency_key: str | None = None,
    before_state: dict[str, Any] | None = None,
    after_state: dict[str, Any] | None = None,
    reason: str | None = None,
    trace_id: str | None = None,
    auto_commit: bool = False,
) -> KbAuditLog:
    """在当前或独立事务中追加一条结构化管理审计日志记录。"""
    entry = KbAuditLog(
        audit_uid=generate_uuid7(),
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain=domain,
        command=command,
        actor=actor,
        resource_type=resource_type,
        resource_uid=resource_uid,
        idempotency_key=idempotency_key,
        before_state_json=before_state,
        after_state_json=after_state,
        reason=reason,
        trace_id=trace_id,
        is_deleted=0,
        status=1,
    )
    db.add(entry)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(entry)
    return entry


async def list_api_credentials(
    db: AsyncSession,
    *,
    tenant_id: str,
) -> list[dict[str, Any]]:
    """查询指定租户下持久化的开放接入凭证元数据列表。"""
    rows = list(
        (
            await db.execute(
                select(KbCredential)
                .where(
                    KbCredential.tenant_id == tenant_id,
                    or_(KbCredential.is_deleted.is_(None), KbCredential.is_deleted == 0),
                )
                .order_by(KbCredential.id.desc()),
            )
        )
        .scalars()
        .all(),
    )
    return [_serialize_credential(row) for row in rows]


async def create_api_credential(
    db: AsyncSession,
    *,
    tenant_id: str,
    name: str,
    scope: str = "retrieve_only",
    kb_id: str | None = None,
    authorized_kb_ids: Sequence[str] | None = None,
    allow_historical: bool = False,
    creator: str = "console",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """签发并持久化新的开放接入服务凭证，同事务写入审计日志。"""
    cleaned_name = name.strip()
    if not cleaned_name:
        raise CustomException(status_code=400, detail="凭证名称不能为空", custom_code=40001)
    normalized_scope = scope.strip().lower() or "retrieve_only"
    if normalized_scope not in _VALID_CREDENTIAL_SCOPES:
        raise CustomException(
            status_code=400,
            detail=f"不支持的凭证权限范围: {scope}（允许值: {', '.join(sorted(_VALID_CREDENTIAL_SCOPES))}）",
            custom_code=40001,
        )

    normalized_kbs = [item.strip() for item in (authorized_kb_ids or []) if isinstance(item, str) and item.strip()]
    if not normalized_kbs and isinstance(kb_id, str) and kb_id.strip():
        normalized_kbs = [kb_id.strip()]

    raw_secret = f"lk-rag-{secrets.token_hex(12)}"
    prefix = f"{raw_secret[:11]}...{raw_secret[-4:]}"
    credential_uid = f"cred-{secrets.token_hex(8)}"

    row = KbCredential(
        credential_uid=credential_uid,
        tenant_id=tenant_id,
        name=cleaned_name,
        token_prefix=prefix,
        token_sha256=hash_credential_token(raw_secret),
        scope=normalized_scope,
        kb_id=kb_id.strip() if isinstance(kb_id, str) and kb_id.strip() else None,
        authorized_kb_ids_json=normalized_kbs,
        allow_historical=bool(allow_historical),
        revoked=False,
        revoked_at=None,
        creator=creator,
        revision=1,
        is_deleted=0,
        status=1,
    )
    db.add(row)
    await db.flush()
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=row.kb_id,
        domain="access",
        command="create_credential",
        actor=creator,
        resource_type="credential",
        resource_uid=row.credential_uid,
        before_state=None,
        after_state={
            "credential_uid": row.credential_uid,
            "name": row.name,
            "scope": row.scope,
            "authorized_kb_ids": normalized_kbs,
            "revoked": False,
        },
        reason="创建开放接入凭证",
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()
    await db.refresh(row)
    return {
        **_serialize_credential(row),
        "secret_once": raw_secret,
    }


async def revoke_api_credential(
    db: AsyncSession,
    *,
    tenant_id: str,
    cred_id: str,
    actor: str = "console",
    reason: str | None = None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """吊销指定的开放接入凭证并同事务记录审计日志，后续请求立即拒绝。"""
    row = (
        await db.execute(
            select(KbCredential).where(
                KbCredential.tenant_id == tenant_id,
                KbCredential.credential_uid == cred_id,
                or_(KbCredential.is_deleted.is_(None), KbCredential.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(status_code=404, detail=f"接入凭证不存在: {cred_id}", custom_code=40415)

    before_state = {
        "credential_uid": row.credential_uid,
        "revoked": bool(row.revoked),
        "revision": int(row.revision),
    }
    if not row.revoked:
        row.revoked = True
        row.revoked_at = shanghai_now(naive=True)
        row.revision = int(row.revision) + 1
        row.touch()
        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=row.kb_id,
            domain="access",
            command="revoke_credential",
            actor=actor,
            resource_type="credential",
            resource_uid=row.credential_uid,
            before_state=before_state,
            after_state={
                "credential_uid": row.credential_uid,
                "revoked": True,
                "revision": int(row.revision),
            },
            reason=reason or "管理员吊销接入凭证",
            trace_id=trace_id,
            auto_commit=False,
        )
        await db.commit()
        await db.refresh(row)

    evict_credential_cache(cred_id=row.credential_uid, token_sha256=row.token_sha256)
    return _serialize_credential(row)


async def resolve_credential_by_token(
    db: AsyncSession,
    *,
    raw_token: str,
) -> KbCredential | None:
    """按原始令牌哈希查询数据库内处于有效未吊销状态的凭证记录。"""
    cleaned = raw_token.strip()
    if not cleaned:
        return None
    digest = hash_credential_token(cleaned)
    return (
        await db.execute(
            select(KbCredential).where(
                KbCredential.token_sha256 == digest,
                KbCredential.revoked.is_(False),
                or_(KbCredential.is_deleted.is_(None), KbCredential.is_deleted == 0),
                or_(KbCredential.status.is_(None), KbCredential.status == 1),
            ),
        )
    ).scalar_one_or_none()
