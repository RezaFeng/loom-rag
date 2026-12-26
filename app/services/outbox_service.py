# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:08:00
# @Author  : yangyuexiong
# @File    : outbox_service.py
"""多实例事务发件箱（Outbox）幂等入队、租约认领、局部重试死信保护与蓝绿提升服务。"""

import asyncio
import hashlib
import hmac
import ipaddress
import json
import re
import socket
from dataclasses import replace
from datetime import timedelta
from typing import Any
from urllib.parse import urlparse, urlunparse

import httpx
from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus, Environment, OutboxEventType, QoSPriority
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import (
    DEFAULT_DENSE_VECTOR_DIM,
    DENSE_VECTOR_FIELD,
    BulkClassification,
    OpenSearchGateway,
    classify_bulk_items,
    ensure_chunk_index,
)
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbDocChunk, KbDocument
from app.models.outbox import KbOutboxEvent
from app.retrieval.index_backend import (
    HybridChunkIndexStore,
    build_dense_vector_sidecar_key,
    chunk_index_store,
    chunk_record_from_orm,
    compute_local_dense_vector,
    pack_dense_vectors_payload,
)
from app.utils.uuid_tools import deterministic_uuid5

_INDEX_SEGMENT_SANITIZE_PATTERN = re.compile(r"[^a-z0-9_-]+")
_OBFUSCATED_IPV4_PART_PATTERN = re.compile(r"^(?:0x[0-9a-f]+|0[0-7]+|\d+)$")

MAX_OUTBOX_RETRIES = 5
OUTBOX_STATUS_FAILED = "FAILED"
OUTBOX_STATUS_RETRYING = "RETRYING"
OUTBOX_STATUS_COMPLETED = "COMPLETED"

DEFAULT_WEBHOOK_TIMEOUT_SECONDS = 5.0
MAX_WEBHOOK_TIMEOUT_SECONDS = 30.0
WEBHOOK_SIGNATURE_HEADER = "X-Loom-Signature"

_ALLOWED_WEBHOOK_SCHEMES: frozenset[str] = frozenset({"http", "https"})
_BLOCKED_WEBHOOK_HOSTNAMES: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "metadata.google.internal",
        "metadata",
    },
)
_BLOCKED_WEBHOOK_NETWORKS: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...] = (
    ipaddress.ip_network("0.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("::/128"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
)
_WEBHOOK_INTERNAL_PAYLOAD_KEYS: frozenset[str] = frozenset(
    {
        "url",
        "webhook_url",
        "target_url",
        "secret",
        "webhook_secret",
        "timeout_seconds",
        "status",
        "dead_lettered",
        "dead_letter_reason",
        "last_http_status",
        "last_error",
    },
)


class WebhookSSRFError(ValueError):
    """Webhook 目标地址触发 SSRF 安全策略拒绝异常。"""


def compute_webhook_signature(body_bytes: bytes, secret: str) -> str:
    """计算 Webhook 请求体的 ``sha256=<hex>`` HMAC-SHA256 签名值。"""
    digest = hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def _is_blocked_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """判断单个 IPv4/IPv6 地址（含 IPv4 映射地址）是否命中私网、回环或元数据阻断段。"""
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        return _is_blocked_ip(ip_obj.ipv4_mapped)
    if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_unspecified or ip_obj.is_multicast:
        return True
    return any(ip_obj in network for network in _BLOCKED_WEBHOOK_NETWORKS)


def _is_obfuscated_ipv4_literal(hostname: str) -> bool:
    """检测整数、八进制、十六进制或缩略点分等混淆 IPv4 字面量（如 2852039166、0x7f000001、0177.0.0.1、127.1）。"""
    parts = hostname.split(".")
    if 1 <= len(parts) <= 4 and all(_OBFUSCATED_IPV4_PART_PATTERN.match(part) for part in parts):
        return True
    try:
        socket.inet_aton(hostname)
    except OSError:
        return False
    return True


def validate_webhook_url(
    raw_url: str,
    *,
    env_name: str = Environment.PRODUCTION.value,
    allow_private_urls: bool = False,
) -> str:
    """校验 Webhook 目标 URL 协议与 SSRF 私网/元数据地址阻断规则。

    Args:
        raw_url: 待投递的 Webhook URL 字符串。
        env_name: 当前运行环境名称（在 ``staging``/``production`` 下无条件拒绝私网地址）。
        allow_private_urls: 仅在 ``development``/``test`` 环境下允许显式放行私网/回环测试地址。

    Returns:
        校验通过的规范化 URL 字符串。

    Raises:
        WebhookSSRFError: 当协议非法、主机缺失或命中私网/回环/链路本地/元数据/混淆 IP 地址时抛出。
    """
    cleaned = raw_url.strip()
    if not cleaned:
        raise WebhookSSRFError("webhook_url 不能为空")

    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    if scheme not in _ALLOWED_WEBHOOK_SCHEMES:
        raise WebhookSSRFError(f"不支持的 Webhook URL 协议: {scheme or 'empty'}")

    hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    if not hostname:
        raise WebhookSSRFError("Webhook URL 缺少有效主机名")

    is_strict_env = env_name in {Environment.STAGING.value, Environment.PRODUCTION.value}
    permit_private = allow_private_urls and not is_strict_env
    if permit_private:
        return cleaned

    if hostname in _BLOCKED_WEBHOOK_HOSTNAMES or hostname.endswith((".localhost", ".local", ".internal")):
        raise WebhookSSRFError(f"禁止向本地或内部主机投递 Webhook: {hostname}")

    try:
        ip_obj = ipaddress.ip_address(hostname)
    except ValueError:
        ip_obj = None

    if ip_obj is not None:
        if _is_blocked_ip(ip_obj):
            raise WebhookSSRFError(f"禁止向私网、回环或元数据 IP 投递 Webhook: {hostname}")
        return cleaned

    if _is_obfuscated_ipv4_literal(hostname):
        raise WebhookSSRFError(f"禁止使用整数、八进制、十六进制或缩略混淆 IPv4 地址投递 Webhook: {hostname}")

    return cleaned


async def _validate_resolved_webhook_ips(
    url: str,
    *,
    env_name: str,
    allow_private_urls: bool,
) -> str | None:
    """解析并校验全部目标 IP（Fail-Closed），返回首个合规 IP 以固定连接防止 DNS 重绑定 TOCTOU。"""
    is_strict_env = env_name in {Environment.STAGING.value, Environment.PRODUCTION.value}
    if allow_private_urls and not is_strict_env:
        return None

    parsed = urlparse(url)
    hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    if not hostname:
        raise WebhookSSRFError("Webhook URL 缺少有效主机名")

    try:
        ip_obj = ipaddress.ip_address(hostname)
    except ValueError:
        ip_obj = None

    if ip_obj is not None:
        if _is_blocked_ip(ip_obj):
            raise WebhookSSRFError(f"禁止向私网、回环或元数据 IP 投递 Webhook: {hostname}")
        return str(ip_obj)

    if _is_obfuscated_ipv4_literal(hostname):
        raise WebhookSSRFError(f"禁止使用整数、八进制、十六进制或缩略混淆 IPv4 地址投递 Webhook: {hostname}")

    port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise WebhookSSRFError(f"Webhook 域名 DNS 解析失败（Fail-Closed 阻断）: {hostname}") from exc

    resolved_ips: list[str] = []
    for info in infos:
        sockaddr = info[4]
        if not sockaddr:
            continue
        raw_ip = str(sockaddr[0]).split("%", 1)[0]
        try:
            resolved_ip_obj = ipaddress.ip_address(raw_ip)
        except ValueError:
            continue
        if _is_blocked_ip(resolved_ip_obj):
            raise WebhookSSRFError(f"Webhook 域名解析命中受阻断私网地址: {hostname} -> {raw_ip}")
        normalized_ip = str(resolved_ip_obj)
        if normalized_ip not in resolved_ips:
            resolved_ips.append(normalized_ip)

    if not resolved_ips:
        raise WebhookSSRFError(f"Webhook 域名未解析到任何有效 IP 地址: {hostname}")
    return resolved_ips[0]


def _build_pinned_webhook_target(
    validated_url: str,
    pinned_ip: str,
) -> tuple[str, str, dict[str, Any] | None]:
    """将目标 URL 主机改写为已校验的固定 IP，并返回原始 Host 请求头与 HTTPS SNI 扩展。"""
    parsed = urlparse(validated_url)
    orig_hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    orig_port = parsed.port
    host_display = f"[{orig_hostname}]" if ":" in orig_hostname else orig_hostname
    host_header = f"{host_display}:{orig_port}" if orig_port is not None else host_display

    pinned_host = f"[{pinned_ip}]" if ":" in pinned_ip else pinned_ip
    pinned_hostport = f"{pinned_host}:{orig_port}" if orig_port is not None else pinned_host
    if parsed.username is not None:
        userinfo = f"{parsed.username}:{parsed.password}@" if parsed.password is not None else f"{parsed.username}@"
        pinned_netloc = f"{userinfo}{pinned_hostport}"
    else:
        pinned_netloc = pinned_hostport

    pinned_url = urlunparse((parsed.scheme, pinned_netloc, parsed.path, parsed.params, parsed.query, ""))
    is_ip_literal = False
    try:
        ipaddress.ip_address(orig_hostname)
        is_ip_literal = True
    except ValueError:
        is_ip_literal = False

    extensions: dict[str, Any] | None = {"sni_hostname": orig_hostname} if parsed.scheme.lower() == "https" and orig_hostname and not is_ip_literal else None
    return pinned_url, host_header, extensions


def _build_webhook_payload_bytes(event: KbOutboxEvent, payload: dict[str, Any]) -> bytes:
    """构造确定性规范化 JSON 字节串以便发送与 HMAC-SHA256 签名一致。"""
    raw_body = payload.get("body")
    if isinstance(raw_body, dict):
        event_data: dict[str, Any] = dict(raw_body)
    elif isinstance(payload.get("data"), dict):
        event_data = dict(payload["data"])
    else:
        event_data = {key: val for key, val in payload.items() if key not in _WEBHOOK_INTERNAL_PAYLOAD_KEYS}

    envelope: dict[str, Any] = {
        "event_id": int(event.id),
        "event_type": event.event_type,
        "tenant_id": event.tenant_id,
        "kb_id": event.kb_id,
        "doc_uid": event.doc_uid,
        "doc_version": int(event.doc_version),
        "build_uid": event.build_uid,
        "dedup_key": event.dedup_key,
        "data": event_data,
    }
    return json.dumps(envelope, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")


async def _deliver_webhook_notify_event(
    session: AsyncSession,
    *,
    event: KbOutboxEvent,
    payload: dict[str, Any],
    cfg: BaseConfig,
    backoff_seconds: int,
    max_retries: int,
    http_client: httpx.AsyncClient | None,
    webhook_timeout_seconds: float,
    webhook_secret: str | None,
    allow_private_urls: bool,
) -> dict[str, Any]:
    """执行 ``WEBHOOK_NOTIFY`` 真实 HTTP POST 投递、HMAC 签名、SSRF 防护与 4xx/5xx 分类重试。"""
    event_id = int(event.id)
    target_mask = int(event.target_mask)
    raw_url = str(payload.get("webhook_url") or payload.get("url") or payload.get("target_url") or "").strip()

    pinned_ip: str | None = None
    try:
        validated_url = validate_webhook_url(
            raw_url,
            env_name=cfg.ENV_NAME,
            allow_private_urls=allow_private_urls,
        )
        pinned_ip = await _validate_resolved_webhook_ips(
            validated_url,
            env_name=cfg.ENV_NAME,
            allow_private_urls=allow_private_urls,
        )
    except WebhookSSRFError as exc:
        logger.warning(f"Outbox WEBHOOK_NOTIFY 触发 SSRF/URL 校验阻断: event_id={event_id}, err={exc}")
        retry_count = await fail_outbox_attempt(
            session,
            event_id=event_id,
            backoff_seconds=backoff_seconds,
            max_retries=max_retries,
            dead_letter=True,
            dead_letter_reason=f"ssrf_blocked:{exc}",
            payload_patch={"last_error": str(exc)},
        )
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": True,
            "status": OUTBOX_STATUS_FAILED,
            "retry_count": retry_count,
            "error": str(exc),
        }

    raw_timeout = payload.get("timeout_seconds")
    effective_timeout = webhook_timeout_seconds
    if isinstance(raw_timeout, int | float) and not isinstance(raw_timeout, bool) and float(raw_timeout) > 0:
        effective_timeout = float(raw_timeout)
    bounded_timeout = min(max(0.2, float(effective_timeout)), MAX_WEBHOOK_TIMEOUT_SECONDS)

    body_bytes = _build_webhook_payload_bytes(event, payload)
    headers: dict[str, str] = {
        "Content-Type": "application/json; charset=utf-8",
        "X-Loom-Event": event.event_type,
        "X-Loom-Delivery": event.dedup_key,
    }
    resolved_secret = (
        webhook_secret.strip()
        if isinstance(webhook_secret, str)
        else (str(payload.get("webhook_secret") or payload.get("secret") or "").strip() or str(getattr(cfg, "WEBHOOK_HMAC_SECRET", "") or "").strip())
    )
    if resolved_secret:
        headers[WEBHOOK_SIGNATURE_HEADER] = compute_webhook_signature(body_bytes, resolved_secret)

    timeout_cfg = httpx.Timeout(
        connect=min(3.0, bounded_timeout),
        read=bounded_timeout,
        write=bounded_timeout,
        pool=min(3.0, bounded_timeout),
    )

    owns_client = http_client is None
    request_url = validated_url
    request_extensions: dict[str, Any] | None = None
    if owns_client and pinned_ip is not None:
        request_url, host_header, request_extensions = _build_pinned_webhook_target(validated_url, pinned_ip)
        headers["Host"] = host_header

    client = http_client or httpx.AsyncClient(
        timeout=timeout_cfg,
        follow_redirects=False,
        trust_env=False,
    )
    try:
        response = await client.post(
            request_url,
            content=body_bytes,
            headers=headers,
            timeout=timeout_cfg,
            follow_redirects=False,
            extensions=request_extensions,
        )
    except (httpx.TimeoutException, httpx.RequestError) as exc:
        logger.warning(f"Outbox WEBHOOK_NOTIFY 网络投递异常: event_id={event_id}, url={validated_url}, err={exc}")
        retry_count = await fail_outbox_attempt(
            session,
            event_id=event_id,
            backoff_seconds=backoff_seconds,
            max_retries=max_retries,
            dead_letter=False,
            dead_letter_reason=f"webhook_network_error:{type(exc).__name__}",
            payload_patch={"last_error": str(exc)},
        )
        is_dead = retry_count >= max_retries
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": is_dead,
            "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
            "retry_count": retry_count,
            "error": str(exc),
        }
    finally:
        if owns_client:
            await client.aclose()

    status_code = int(response.status_code)
    if 200 <= status_code < 300:
        logger.info(
            f"Outbox WEBHOOK_NOTIFY 投递成功: event_id={event_id}, status={status_code}, doc_uid={event.doc_uid}",
        )
        done_mask = await ack_outbox_target(
            session,
            event_id=event_id,
            completed_bit=target_mask,
        )
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": True,
            "done_mask": done_mask,
            "http_status": status_code,
            "webhook_url": validated_url,
        }

    is_retryable_status = status_code == 429 or status_code >= 500
    is_permanent = not is_retryable_status
    logger.warning(
        f"Outbox WEBHOOK_NOTIFY 返回非 2xx 响应: event_id={event_id}, status={status_code}, permanent={is_permanent}",
    )
    retry_count = await fail_outbox_attempt(
        session,
        event_id=event_id,
        backoff_seconds=backoff_seconds,
        max_retries=max_retries,
        dead_letter=is_permanent,
        dead_letter_reason=f"webhook_http_{status_code}",
        payload_patch={
            "last_http_status": status_code,
            "last_error": f"HTTP {status_code}",
        },
    )
    is_dead = is_permanent or retry_count >= max_retries
    return {
        "event_id": event_id,
        "event_type": event.event_type,
        "acked": False,
        "dead_lettered": is_dead,
        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
        "http_status": status_code,
        "retry_count": retry_count,
        "error": f"HTTP {status_code}",
    }


def _build_opensearch_index_name(tenant_id: str, kb_id: str) -> str:
    """按租户与知识库生成规范化的 OpenSearch 索引名。"""
    tenant_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", tenant_id.strip().lower()).strip("_") or "default"
    kb_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", kb_id.strip().lower()).strip("_") or "default"
    return f"kb_chunks_{tenant_part}_{kb_part}"


def is_outbox_target_completed(done_mask: int, target_mask: int) -> bool:
    """按位判定发件箱事件的所有目标位是否均已确认完成。"""
    return (done_mask & target_mask) == target_mask


def has_outbox_target_bit(target_mask: int, target_bit: int) -> bool:
    """按位判定指定目标位掩码是否命中事件的目标位集合。"""
    return target_bit > 0 and (target_mask & target_bit) != 0


def _merge_unique_ids(existing: Any, incoming: list[str]) -> list[str]:
    """按原序去重合并切块 ID 列表。"""
    merged: list[str] = []
    if isinstance(existing, list):
        for item in existing:
            text = str(item).strip()
            if text and text not in merged:
                merged.append(text)
    for item in incoming:
        text = str(item).strip()
        if text and text not in merged:
            merged.append(text)
    return merged


async def enqueue_outbox_event(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str | None,
    dedup_key: str,
    event_type: OutboxEventType,
    payload: dict[str, Any],
    target_mask: int = 1,
    auto_commit: bool = True,
) -> KbOutboxEvent:
    """按 dedup_key 幂等写入事务发件箱事件。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        doc_version: 文档源版本号。
        build_uid: 关联构建标识，可为空。
        dedup_key: 全局幂等去重键。
        event_type: 发件箱事件类型枚举。
        payload: 事件载荷字典。
        target_mask: 目标消费位掩码，所有目标位确认后事件完成。
        auto_commit: 是否在写入后自动提交事务；为 ``False`` 时由外层事务统一原子提交。

    Returns:
        已存在或新创建的 KbOutboxEvent 记录。

    Raises:
        ValueError: 当 target_mask 小于 1 时抛出。
    """
    if target_mask < 1:
        raise ValueError("target_mask 必须大于等于 1")

    existing = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing

    event = KbOutboxEvent(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        dedup_key=dedup_key,
        event_type=event_type.value,
        payload_json=dict(payload),
        target_mask=target_mask,
        done_mask=0,
        locked_until=None,
        retry_count=0,
    )
    db.add(event)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(event)
    return event


async def claim_pending_outbox_batch(
    db: AsyncSession,
    *,
    batch_size: int = 50,
    lease_seconds: int = 30,
    max_retries: int = MAX_OUTBOX_RETRIES,
) -> list[KbOutboxEvent]:
    """按租约机制批量认领待消费或租约过期的发件箱事件，自动跳过终态死信事件。

    Args:
        db: 异步数据库会话。
        batch_size: 单批次最大认领条数。
        lease_seconds: 租约锁定时长（秒）。
        max_retries: 允许的最大失败重试次数上限，达到后视为死信不再认领。

    Returns:
        本次成功认领并写入租约截止时间的 KbOutboxEvent 列表。

    Raises:
        ValueError: 当 batch_size、lease_seconds 或 max_retries 小于 1 时抛出。
    """
    if batch_size < 1:
        raise ValueError("batch_size 必须大于等于 1")
    if lease_seconds < 1:
        raise ValueError("lease_seconds 必须大于等于 1")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    now = shanghai_now(naive=True)
    lease_deadline = now + timedelta(seconds=lease_seconds)
    status_expr = KbOutboxEvent.payload_json["status"].as_string()
    stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.event_type != OutboxEventType.DISPATCH_INGEST.value,
            KbOutboxEvent.done_mask.bitwise_and(KbOutboxEvent.target_mask) != KbOutboxEvent.target_mask,
            KbOutboxEvent.retry_count < max_retries,
            or_(
                status_expr.is_(None),
                status_expr != OUTBOX_STATUS_FAILED,
            ),
            or_(
                KbOutboxEvent.locked_until.is_(None),
                KbOutboxEvent.locked_until <= now,
            ),
        )
        .order_by(KbOutboxEvent.id.asc())
        .limit(batch_size)
    )
    connection = await db.connection()
    if connection.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    events = list((await db.execute(stmt)).scalars().all())
    for event in events:
        event.locked_until = lease_deadline

    await db.commit()
    return events


async def _finalize_upsert_index_promotion(
    db: AsyncSession,
    event: KbOutboxEvent,
) -> KbOutboxEvent | None:
    """在 UPSERT_INDEX 全部目标位确认后提升文档蓝绿生效版本并为旧构建入队 DELETE_VERSION。"""
    payload = dict(event.payload_json or {})
    raw_target_version = payload.get("target_version")
    raw_target_build_uid = payload.get("target_build_uid")
    raw_previous_build_uid = payload.get("previous_build_uid")

    target_version = int(raw_target_version) if raw_target_version is not None else None
    target_build_uid = str(raw_target_build_uid).strip() if raw_target_build_uid else None
    previous_build_uid = str(raw_previous_build_uid).strip() if raw_previous_build_uid else None

    if target_version is not None or target_build_uid is not None:
        doc = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == event.tenant_id,
                    KbDocument.kb_id == event.kb_id,
                    KbDocument.doc_uid == event.doc_uid,
                ),
            )
        ).scalar_one_or_none()
        if doc is not None and doc.lifecycle_status != DocumentLifecycleStatus.DELETED.value:
            current_active_version = int(doc.active_version or 0)
            if target_version is None or target_version >= current_active_version:
                if target_version is not None:
                    doc.active_version = target_version
                if target_build_uid is not None:
                    doc.active_build_uid = target_build_uid
                staged_docpack_key = payload.get("docpack_object_key")
                if isinstance(staged_docpack_key, str) and staged_docpack_key:
                    doc.docpack_object_key = staged_docpack_key
                staged_lifecycle = payload.get("lifecycle_status")
                if (
                    isinstance(staged_lifecycle, str)
                    and staged_lifecycle
                    and (doc.lifecycle_status == DocumentLifecycleStatus.DRAFT.value or staged_lifecycle == DocumentLifecycleStatus.ABOLISHED.value)
                ):
                    doc.lifecycle_status = staged_lifecycle
                staged_superseded_by = payload.get("superseded_by_doc_uid")
                if isinstance(staged_superseded_by, str) and staged_superseded_by:
                    doc.superseded_by_doc_uid = staged_superseded_by

    effective_new_build_uid = target_build_uid or event.build_uid
    if previous_build_uid and previous_build_uid != effective_new_build_uid:
        prev_version = int(payload.get("previous_version") or max(1, int(event.doc_version) - 1))
        delete_dedup_key = deterministic_uuid5(
            "outbox",
            event.tenant_id,
            event.kb_id,
            event.doc_uid,
            prev_version,
            previous_build_uid,
            OutboxEventType.DELETE_VERSION.value,
        )
        return await enqueue_outbox_event(
            db,
            tenant_id=event.tenant_id,
            kb_id=event.kb_id,
            doc_uid=event.doc_uid,
            doc_version=prev_version,
            build_uid=previous_build_uid,
            dedup_key=delete_dedup_key,
            event_type=OutboxEventType.DELETE_VERSION,
            payload={
                "doc_uid": event.doc_uid,
                "previous_build_uid": previous_build_uid,
                "superseded_by_build_uid": effective_new_build_uid,
                "keep_build_uid": effective_new_build_uid,
                "reason": "blue_green_superseded",
            },
            target_mask=int(event.target_mask),
            auto_commit=False,
        )
    return None


async def ack_outbox_target(
    db: AsyncSession,
    *,
    event_id: int,
    completed_bit: int,
) -> int:
    """确认发件箱事件的指定目标位；全部目标完成后释放租约锁并执行蓝绿版本提升。

    Args:
        db: 异步数据库会话。
        event_id: 发件箱事件主键 ID。
        completed_bit: 已完成的目标位掩码值。

    Returns:
        按位或更新后的 done_mask 值。

    Raises:
        ValueError: 当 completed_bit 小于等于 0 或未命中 target_mask 时抛出。
        CustomException: 当指定 event_id 不存在时抛出 404 异常。
    """
    if completed_bit <= 0:
        raise ValueError("completed_bit 必须为正整数位掩码")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    target_mask = int(event.target_mask)
    if not has_outbox_target_bit(target_mask, completed_bit):
        raise ValueError(f"completed_bit={completed_bit} 未命中事件目标位掩码 target_mask={target_mask}")

    updated_mask = int(event.done_mask) | (completed_bit & target_mask)
    event.done_mask = updated_mask
    if is_outbox_target_completed(updated_mask, target_mask):
        event.locked_until = None
        updated_payload = dict(event.payload_json or {})
        updated_payload.pop("retryable_chunk_ids", None)
        if updated_payload.get("status") in {OUTBOX_STATUS_RETRYING, OUTBOX_STATUS_FAILED}:
            updated_payload["status"] = OUTBOX_STATUS_COMPLETED
        event.payload_json = updated_payload
        if event.event_type == OutboxEventType.UPSERT_INDEX.value:
            await _finalize_upsert_index_promotion(db, event)
    await db.commit()
    return updated_mask


async def fail_outbox_attempt(
    db: AsyncSession,
    *,
    event_id: int,
    backoff_seconds: int = 15,
    max_retries: int = MAX_OUTBOX_RETRIES,
    dead_letter: bool = False,
    dead_letter_reason: str | None = None,
    payload_patch: dict[str, Any] | None = None,
) -> int:
    """记录发件箱事件消费失败并设置退避重试时间；超限或永久失败时标记终态 ``FAILED`` 死信。

    Args:
        db: 异步数据库会话。
        event_id: 发件箱事件主键 ID。
        backoff_seconds: 失败后的退避等待秒数。
        max_retries: 最大失败重试次数上限（默认 ``MAX_OUTBOX_RETRIES``）。
        dead_letter: 是否立即标记为终态死信（如仅余永久失败项时）。
        dead_letter_reason: 死信原因说明。
        payload_patch: 需要合并写入 ``payload_json`` 的额外状态字段（如 ``retryable_chunk_ids``）。

    Returns:
        递增后的 retry_count 值。

    Raises:
        ValueError: 当 backoff_seconds 小于 0 或 max_retries 小于 1 时抛出。
        CustomException: 当指定 event_id 不存在时抛出 404 异常。
    """
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds 不能为负数")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    updated_retry = int(event.retry_count) + 1
    event.retry_count = updated_retry
    is_terminal_dead_letter = dead_letter or updated_retry >= max_retries

    updated_payload = dict(event.payload_json or {})
    if payload_patch:
        updated_payload.update(payload_patch)

    if is_terminal_dead_letter:
        updated_payload["status"] = OUTBOX_STATUS_FAILED
        updated_payload["dead_lettered"] = True
        updated_payload["dead_letter_reason"] = dead_letter_reason or ("max_retries_exceeded" if updated_retry >= max_retries else "permanent_failures")
        event.locked_until = None
    else:
        updated_payload["status"] = OUTBOX_STATUS_RETRYING
        event.locked_until = shanghai_now(naive=True) + timedelta(seconds=backoff_seconds)

    event.payload_json = updated_payload
    await db.commit()
    return updated_retry


def _coerce_bulk_classification(raw_result: Any) -> BulkClassification:
    """将 OpenSearch bulk 原始响应或分类对象统一规整为 BulkClassification。"""
    if isinstance(raw_result, BulkClassification):
        return raw_result
    if isinstance(raw_result, dict):
        return classify_bulk_items(raw_result)
    return BulkClassification()


def _parse_embeddings_response(response: dict[str, Any], expected_count: int) -> list[list[float]] | None:
    """解析模型网关 ``/v1/embeddings`` 响应为等长浮点稠密向量列表。"""
    if expected_count <= 0:
        return []

    raw_data = response.get("data")
    if isinstance(raw_data, list):
        indexed: list[tuple[int, list[float]]] = []
        for pos, item in enumerate(raw_data):
            if not isinstance(item, dict):
                continue
            vec = item.get("embedding")
            if isinstance(vec, list) and vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in vec):
                indexed.append((int(item.get("index", pos)), [float(val) for val in vec]))
        if len(indexed) == expected_count:
            indexed.sort(key=lambda pair: pair[0])
            return [vec for _, vec in indexed]

    raw_embeddings = response.get("embeddings")
    if isinstance(raw_embeddings, list) and len(raw_embeddings) == expected_count:
        parsed: list[list[float]] = [
            [float(val) for val in vec]
            for vec in raw_embeddings
            if isinstance(vec, list) and vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in vec)
        ]
        if len(parsed) == expected_count:
            return parsed

    single_vec = response.get("embedding")
    if (
        expected_count == 1
        and isinstance(single_vec, list)
        and single_vec
        and all(isinstance(val, int | float) and not isinstance(val, bool) for val in single_vec)
    ):
        return [[float(val) for val in single_vec]]

    return None


_EMBEDDING_BATCH_SIZE = 32
_EMBEDDING_MAX_TEXT_CHARS = 4000


async def _resolve_chunk_dense_vectors(
    chunks: list[Any],
    *,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    dimensions: int,
    allow_local_fallback: bool = True,
) -> list[list[float]]:
    """为待索引切块生成稠密向量：配置模型网关时按批调用 ``/v1/embeddings``，离线或异常时回退确定性本地投影。"""
    texts = [f"{chunk.doc_title} {chunk.heading_path} {chunk.chunk_text}".strip()[:_EMBEDDING_MAX_TEXT_CHARS] for chunk in chunks]
    if not texts:
        return []

    if model_gateway is not None and model_gateway.base_url.strip():
        try:
            all_vectors: list[list[float]] = []
            for start in range(0, len(texts), _EMBEDDING_BATCH_SIZE):
                batch_texts = texts[start : start + _EMBEDDING_BATCH_SIZE]
                response = await model_gateway.embeddings(
                    payload={
                        "model": embedding_model,
                        "input": batch_texts,
                    },
                    priority=QoSPriority.P2_BULK,
                )
                parsed = _parse_embeddings_response(response, len(batch_texts))
                if parsed is None:
                    raise ValueError("embeddings 响应格式非法或数量不匹配")
                all_vectors.extend(parsed)
            return all_vectors
        except Exception as exc:
            if not allow_local_fallback:
                raise
            logger.warning(f"Outbox 批量向量化调用失败，回退确定性本地稠密投影: {type(exc).__name__}: {exc}")

    if not allow_local_fallback:
        return []
    return [compute_local_dense_vector(text, dimensions=dimensions) for text in texts]


async def persist_build_dense_vectors(
    chunks: list[Any],
    *,
    build_uid: str,
    model_gateway: ModelGatewayClient | None,
    storage: RustFSClient,
    embedding_model: str,
    dimensions: int = DEFAULT_DENSE_VECTOR_DIM,
    precomputed_vectors: list[list[float]] | None = None,
) -> list[Any]:
    """为单次文档构建生成（或复用）真实模型稠密向量、写入对象存储旁路并挂载到切块记录。"""
    clean_model = embedding_model.strip()
    if not chunks or not build_uid or not clean_model:
        return chunks

    vectors: list[list[float]] = []
    if precomputed_vectors is not None and len(precomputed_vectors) == len(chunks):
        vectors = precomputed_vectors
    elif model_gateway is not None and model_gateway.base_url.strip():
        try:
            vectors = await _resolve_chunk_dense_vectors(
                chunks,
                model_gateway=model_gateway,
                embedding_model=clean_model,
                dimensions=dimensions,
                allow_local_fallback=False,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"本地稠密向量旁路生成失败（将保持稀疏向量降级）: build={build_uid}, err={type(exc).__name__}: {exc}")
            return chunks
    else:
        return chunks

    if len(vectors) != len(chunks):
        return chunks

    try:
        sidecar_key = build_dense_vector_sidecar_key(build_uid, clean_model)
        packed = pack_dense_vectors_payload(
            [str(chunk.chunk_uid) for chunk in chunks],
            vectors,
            model_name=clean_model,
        )
        await storage.put_object(storage.bucket_docpack, sidecar_key, packed, content_type="application/octet-stream")
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"稠密向量旁路落盘失败（内存索引仍继续挂载）: build={build_uid}, err={type(exc).__name__}: {exc}")

    return [replace(chunk, dense_vector=tuple(float(v) for v in vec)) for chunk, vec in zip(chunks, vectors, strict=True)]


async def dispatch_single_outbox_event(
    session: AsyncSession,
    event: KbOutboxEvent,
    *,
    opensearch_gateway: OpenSearchGateway | None = None,
    model_gateway: ModelGatewayClient | None = None,
    index_store: HybridChunkIndexStore | None = None,
    settings: BaseConfig | None = None,
    backoff_seconds: int = 15,
    max_retries: int = MAX_OUTBOX_RETRIES,
    http_client: httpx.AsyncClient | None = None,
    webhook_timeout_seconds: float = DEFAULT_WEBHOOK_TIMEOUT_SECONDS,
    webhook_secret: str | None = None,
    allow_private_urls: bool = False,
) -> dict[str, Any]:
    """派发单条事务发件箱事件到 OpenSearch 与内存索引，支持局部重试、死信熔断与蓝绿提升。

    Args:
        session: 异步数据库会话。
        event: 已认领或刚入队的 KbOutboxEvent 实例。
        opensearch_gateway: 可选注入的 OpenSearch 异步网关；为空且配置启用时自动按配置构造。
        model_gateway: 可选注入的模型网关客户端，用于生成 OpenSearch ``dense_vec`` 向量。
        index_store: 可选混合切块索引存储实例；为空时使用全局单例。
        settings: 可选应用配置实例。
        backoff_seconds: 派发失败时的退避重试秒数。
        max_retries: 最大失败重试次数上限（默认 ``MAX_OUTBOX_RETRIES``）。
        http_client: 可选注入的 ``httpx.AsyncClient``（用于 ``WEBHOOK_NOTIFY`` 投递与单测传输注入）。
        webhook_timeout_seconds: ``WEBHOOK_NOTIFY`` 单次 HTTP POST 超时秒数上限（默认 5.0 秒）。
        webhook_secret: 可选显式传入的 Webhook HMAC-SHA256 签名密钥。
        allow_private_urls: 仅在 ``development``/``test`` 环境下允许显式放行私网/回环 Webhook 测试地址。

    Returns:
        包含事件 ID、类型、确认状态、死信标记及批量错误明细的派发结果字典。
    """
    cfg = settings or get_config()
    store = index_store or chunk_index_store
    owns_gateway = False
    gateway: OpenSearchGateway | None = opensearch_gateway
    if gateway is None and cfg.OPENSEARCH_ENABLED:
        gateway = OpenSearchGateway.from_settings(cfg)
        owns_gateway = True

    owns_model_gateway = False
    active_model_gateway: ModelGatewayClient | None = model_gateway
    if active_model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
        active_model_gateway = ModelGatewayClient.from_settings(cfg)
        owns_model_gateway = True

    index_name = _build_opensearch_index_name(event.tenant_id, event.kb_id)
    event_id = int(event.id)
    target_mask = int(event.target_mask)
    payload = dict(event.payload_json or {})

    if payload.get("status") == OUTBOX_STATUS_FAILED or int(event.retry_count) >= max_retries:
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": True,
            "status": OUTBOX_STATUS_FAILED,
            "retry_count": int(event.retry_count),
        }

    try:
        if event.event_type == OutboxEventType.UPSERT_INDEX.value:
            ev_tenant_id = str(event.tenant_id)
            ev_kb_id = str(event.kb_id)
            ev_doc_uid = str(event.doc_uid)
            ev_build_uid = event.build_uid
            ev_type = str(event.event_type)
            stmt = select(KbDocChunk).where(
                KbDocChunk.tenant_id == ev_tenant_id,
                KbDocChunk.kb_id == ev_kb_id,
                KbDocChunk.doc_uid == ev_doc_uid,
            )
            if ev_build_uid is not None:
                stmt = stmt.where(KbDocChunk.build_uid == ev_build_uid)
            stmt = stmt.order_by(KbDocChunk.chunk_index.asc())
            chunk_rows = list((await session.execute(stmt)).scalars().all())
            all_chunks = [chunk_record_from_orm(row) for row in chunk_rows]
            # 结束只读查询事务，禁止在外部模型/OpenSearch/RustFS 网络 I/O 期间持有 idle in transaction 连接。
            if session.in_transaction():
                await session.commit()

            raw_retryable_ids = payload.get("retryable_chunk_ids")
            if isinstance(raw_retryable_ids, list) and raw_retryable_ids:
                retry_id_set = {str(cid) for cid in raw_retryable_ids}
                chunks_to_send = [chunk for chunk in all_chunks if chunk.chunk_uid in retry_id_set]
            else:
                chunks_to_send = all_chunks

            accumulated_permanent = _merge_unique_ids(payload.get("permanent_failure_ids"), [])
            explicit_embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip()
            embedding_dim = max(
                1,
                int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
            )
            computed_dense_vectors: list[list[float]] | None = None

            if gateway is not None and chunks_to_send:
                embedding_model = explicit_embedding_model or "embedding-default"
                dense_vectors = await _resolve_chunk_dense_vectors(
                    chunks_to_send,
                    model_gateway=active_model_gateway,
                    embedding_model=embedding_model,
                    dimensions=embedding_dim,
                )
                if len(chunks_to_send) == len(all_chunks) and active_model_gateway is not None and active_model_gateway.base_url.strip():
                    computed_dense_vectors = dense_vectors
                resolved_dim = len(dense_vectors[0]) if dense_vectors else embedding_dim
                bulk_body: list[dict[str, Any]] = []
                for chunk, dense_vec in zip(chunks_to_send, dense_vectors, strict=True):
                    bulk_body.append(
                        {
                            "index": {
                                "_index": index_name,
                                "_id": chunk.chunk_uid,
                            },
                        },
                    )
                    bulk_body.append(
                        {
                            "chunk_uid": chunk.chunk_uid,
                            "tenant_id": chunk.tenant_id,
                            "kb_id": chunk.kb_id,
                            "doc_uid": chunk.doc_uid,
                            "doc_version": chunk.doc_version,
                            "build_uid": chunk.build_uid,
                            "chunk_index": chunk.chunk_index,
                            "node_id": chunk.node_id,
                            "parent_node_id": chunk.parent_node_id,
                            "doc_title": chunk.doc_title,
                            "heading_path": chunk.heading_path,
                            "chunk_text": chunk.chunk_text,
                            "raw_text": chunk.raw_text,
                            "page_start": chunk.page_start,
                            "std_code": chunk.std_code,
                            "doc_year": chunk.doc_year,
                            "tag_facets": list(chunk.tag_facets),
                            "prov_boxes": list(chunk.prov_boxes),
                            "token_count": chunk.token_count,
                            DENSE_VECTOR_FIELD: dense_vec,
                        },
                    )
                try:
                    await ensure_chunk_index(
                        gateway,
                        tenant_id=ev_tenant_id,
                        kb_id=ev_kb_id,
                        dimension=resolved_dim,
                    )
                    raw_bulk = await gateway.bulk_write(bulk_body)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"Outbox UPSERT_INDEX OpenSearch 派发异常: event_id={event_id}, err={exc}")
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter_reason=str(exc),
                    )
                    is_dead = retry_count >= max_retries
                    return {
                        "event_id": event_id,
                        "event_type": ev_type,
                        "acked": False,
                        "dead_lettered": is_dead,
                        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                        "retry_count": retry_count,
                        "error": str(exc),
                    }

                classification = _coerce_bulk_classification(raw_bulk)
                if classification.has_errors:
                    merged_permanent = _merge_unique_ids(accumulated_permanent, classification.permanent_ids)
                    only_permanent = bool(classification.permanent_failures) and not classification.retryable_failures
                    logger.warning(
                        f"Outbox UPSERT_INDEX OpenSearch 存在批量项失败: event_id={event_id}, "
                        f"retryable={classification.retryable_ids}, permanent={merged_permanent}",
                    )
                    patch: dict[str, Any] = {
                        "retryable_chunk_ids": list(classification.retryable_ids),
                    }
                    if merged_permanent:
                        patch["permanent_failure_ids"] = merged_permanent
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter=only_permanent,
                        dead_letter_reason="permanent_failures" if only_permanent else None,
                        payload_patch=patch,
                    )
                    is_dead = only_permanent or retry_count >= max_retries
                    return {
                        "event_id": event_id,
                        "event_type": ev_type,
                        "acked": False,
                        "dead_lettered": is_dead,
                        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                        "retry_count": retry_count,
                        "retryable_ids": classification.retryable_ids,
                        "permanent_ids": merged_permanent,
                    }

            if accumulated_permanent:
                retry_count = await fail_outbox_attempt(
                    session,
                    event_id=event_id,
                    backoff_seconds=backoff_seconds,
                    max_retries=max_retries,
                    dead_letter=True,
                    dead_letter_reason="permanent_failures",
                    payload_patch={
                        "retryable_chunk_ids": [],
                        "permanent_failure_ids": accumulated_permanent,
                    },
                )
                return {
                    "event_id": event_id,
                    "event_type": ev_type,
                    "acked": False,
                    "dead_lettered": True,
                    "status": OUTBOX_STATUS_FAILED,
                    "retry_count": retry_count,
                    "retryable_ids": [],
                    "permanent_ids": accumulated_permanent,
                }

            # 仅在外部检索引擎全部写入成功后切换内存索引并提升文档生效版本。
            if all_chunks and ev_build_uid is not None and explicit_embedding_model and active_model_gateway is not None:
                storage = RustFSClient.from_settings(cfg)
                try:
                    all_chunks = await persist_build_dense_vectors(
                        all_chunks,
                        build_uid=ev_build_uid,
                        model_gateway=active_model_gateway,
                        storage=storage,
                        embedding_model=explicit_embedding_model,
                        dimensions=embedding_dim,
                        precomputed_vectors=computed_dense_vectors,
                    )
                finally:
                    await storage.close()
            store.delete_document_builds(ev_tenant_id, ev_kb_id, ev_doc_uid)
            if all_chunks and ev_build_uid is not None:
                store.upsert_build(ev_tenant_id, ev_kb_id, ev_doc_uid, ev_build_uid, all_chunks)

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": ev_type,
                "acked": True,
                "done_mask": done_mask,
                "chunk_count": len(all_chunks),
            }

        if event.event_type == OutboxEventType.DELETE_VERSION.value:
            ev_tenant_id = str(event.tenant_id)
            ev_kb_id = str(event.kb_id)
            ev_doc_uid = str(event.doc_uid)
            ev_build_uid = event.build_uid
            ev_type = str(event.event_type)
            raw_retryable_del_ids = payload.get("retryable_chunk_ids")
            if gateway is not None:
                if isinstance(raw_retryable_del_ids, list) and raw_retryable_del_ids:
                    chunk_uids = [str(uid) for uid in raw_retryable_del_ids]
                else:
                    del_stmt = select(KbDocChunk.chunk_uid).where(
                        KbDocChunk.tenant_id == ev_tenant_id,
                        KbDocChunk.kb_id == ev_kb_id,
                        KbDocChunk.doc_uid == ev_doc_uid,
                    )
                    if ev_build_uid is not None:
                        del_stmt = del_stmt.where(KbDocChunk.build_uid == ev_build_uid)
                    chunk_uids = [str(uid) for uid in (await session.execute(del_stmt)).scalars().all()]
                # 结束只读查询事务，避免 OpenSearch 删除期间持有 idle in transaction 连接。
                if session.in_transaction():
                    await session.commit()

                if chunk_uids:
                    delete_body: list[dict[str, Any]] = [
                        {
                            "delete": {
                                "_index": index_name,
                                "_id": chunk_uid,
                            },
                        }
                        for chunk_uid in chunk_uids
                    ]
                    try:
                        raw_del = await gateway.bulk_write(delete_body)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(f"Outbox DELETE_VERSION OpenSearch 派发异常: event_id={event_id}, err={exc}")
                        retry_count = await fail_outbox_attempt(
                            session,
                            event_id=event_id,
                            backoff_seconds=backoff_seconds,
                            max_retries=max_retries,
                            dead_letter_reason=str(exc),
                        )
                        is_dead = retry_count >= max_retries
                        return {
                            "event_id": event_id,
                            "event_type": ev_type,
                            "acked": False,
                            "dead_lettered": is_dead,
                            "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                            "retry_count": retry_count,
                            "error": str(exc),
                        }

                    classification = _coerce_bulk_classification(raw_del)
                    real_retryable = [
                        item for item in classification.retryable_failures if not (item.action == "delete" and item.status == 404 and not item.error_type)
                    ]
                    real_permanent = [
                        item for item in classification.permanent_failures if not (item.action == "delete" and item.status == 404 and not item.error_type)
                    ]
                    if real_retryable or real_permanent:
                        retryable_ids = [item.item_id for item in real_retryable if item.item_id is not None]
                        permanent_ids = [item.item_id for item in real_permanent if item.item_id is not None]
                        only_permanent = bool(real_permanent) and not real_retryable
                        logger.warning(
                            f"Outbox DELETE_VERSION OpenSearch 存在删除失败项: event_id={event_id}, retryable={retryable_ids}, permanent={permanent_ids}",
                        )
                        retry_count = await fail_outbox_attempt(
                            session,
                            event_id=event_id,
                            backoff_seconds=backoff_seconds,
                            max_retries=max_retries,
                            dead_letter=only_permanent,
                            dead_letter_reason="permanent_failures" if only_permanent else None,
                            payload_patch={
                                "retryable_chunk_ids": retryable_ids,
                                **({"permanent_failure_ids": permanent_ids} if permanent_ids else {}),
                            },
                        )
                        is_dead = only_permanent or retry_count >= max_retries
                        return {
                            "event_id": event_id,
                            "event_type": ev_type,
                            "acked": False,
                            "dead_lettered": is_dead,
                            "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                            "retry_count": retry_count,
                            "retryable_ids": retryable_ids,
                            "permanent_ids": permanent_ids,
                        }

            keep_build_uid = payload.get("keep_build_uid") or payload.get("superseded_by_build_uid")
            if not keep_build_uid:
                active_build = (
                    await session.execute(
                        select(KbDocument.active_build_uid).where(
                            KbDocument.tenant_id == ev_tenant_id,
                            KbDocument.kb_id == ev_kb_id,
                            KbDocument.doc_uid == ev_doc_uid,
                        ),
                    )
                ).scalar_one_or_none()
                if active_build and active_build != ev_build_uid:
                    keep_build_uid = str(active_build)
            store.delete_document_builds(
                ev_tenant_id,
                ev_kb_id,
                ev_doc_uid,
                keep_build_uid=str(keep_build_uid) if keep_build_uid else None,
            )

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": ev_type,
                "acked": True,
                "done_mask": done_mask,
            }

        if event.event_type == OutboxEventType.STATUS_SWITCH.value:
            logger.info(
                f"Outbox 事件已处理: event_id={event_id}, event_type={event.event_type}, doc_uid={event.doc_uid}",
            )
            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
            }

        if event.event_type == OutboxEventType.WEBHOOK_NOTIFY.value:
            return await _deliver_webhook_notify_event(
                session,
                event=event,
                payload=payload,
                cfg=cfg,
                backoff_seconds=backoff_seconds,
                max_retries=max_retries,
                http_client=http_client,
                webhook_timeout_seconds=webhook_timeout_seconds,
                webhook_secret=webhook_secret,
                allow_private_urls=allow_private_urls,
            )

        logger.warning(f"未知 Outbox 事件类型: event_id={event_id}, event_type={event.event_type}")
        retry_count = await fail_outbox_attempt(
            session,
            event_id=event_id,
            backoff_seconds=backoff_seconds,
            max_retries=max_retries,
            dead_letter=True,
            dead_letter_reason=f"unsupported_event_type:{event.event_type}",
        )
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": True,
            "status": OUTBOX_STATUS_FAILED,
            "retry_count": retry_count,
            "error": f"unsupported_event_type:{event.event_type}",
        }
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
