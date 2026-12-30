# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""access 业务域公开能力入口：服务凭证持久化、实时吊销鉴权与受审计日志。"""

from app.services.access.service import (
    CachedCredentialScope,
    cache_credential_scope,
    create_api_credential,
    evict_credential_cache,
    get_cached_credential_scope,
    hash_credential_token,
    list_api_credentials,
    record_audit_log,
    resolve_credential_by_token,
    revoke_api_credential,
)

__all__ = [
    "CachedCredentialScope",
    "cache_credential_scope",
    "create_api_credential",
    "evict_credential_cache",
    "get_cached_credential_scope",
    "hash_credential_token",
    "list_api_credentials",
    "record_audit_log",
    "resolve_credential_by_token",
    "revoke_api_credential",
]
