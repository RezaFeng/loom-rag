# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:10:00
# @Author  : yangyuexiong
# @File    : delivery.py
"""发件箱非激活类事件投递器（WEBHOOK_NOTIFY、DELETE_VERSION 回收、STATUS_SWITCH 与遗留事件只确认投递）。

硬性架构约束（PR07-AC08）：
本模块仅负责投递状态流转与外部副作用（Webhook、索引/对象回收），通过 ``advance_outbox_target_delivery``
推进 ``kb_outbox_events`` 状态，严禁触碰 ``kb_active_pointers`` 或提升 ``kb_documents.active_version``。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import json
import re
import socket
from collections.abc import Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse, urlunparse

import httpx
from loguru import logger
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import Environment, OutboxEventType, OutboxTargetStatus, QoSPriority
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.db import session as db_session
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridVectorStore,
    VectorCollectionTarget,
)
from app.models.document import KbDocBuild
from app.models.outbox import KbOutboxEvent
from app.services.publication.cleanup import DEFAULT_BUILD_RETENTION_SECONDS

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段引用模型网关类型，避免控制面拉起额外依赖。
    from app.integrations.model_gateway import ModelGatewayClient

    # 延迟导入：仅类型检查阶段引用对象存储类型。
    from app.integrations.storage import RustFSClient
from app.services.publication.mutations import (
    advance_outbox_target_delivery,
    enqueue_outbox_event_in_tx,
    update_build_chunk_evidence_tags_in_tx,
    upsert_build_chunk_evidences_in_tx,
)
from app.services.publication.targets import try_build_vector_target

_OBFUSCATED_IPV4_PART_PATTERN = re.compile(r"^(?:0x[0-9a-f]+|0[0-7]+|\d+)$")

MAX_OUTBOX_RETRIES = 5
OUTBOX_STATUS_FAILED = "FAILED"
OUTBOX_STATUS_RETRYING = "RETRYING"
OUTBOX_STATUS_COMPLETED = "COMPLETED"
_INTERNAL_CONTROL_OUTBOX_TYPES: tuple[str, ...] = (
    OutboxEventType.DISPATCH_INGEST.value,
    OutboxEventType.SIDE_TASK_LEASE.value,
)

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
    """计算 Webhook 请求体的 sha256=<hex> HMAC-SHA256 签名值。"""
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
    """检测整数、八进制、十六进制或缩略点分等混淆 IPv4 字面量。"""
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
    """校验 Webhook 目标 URL 协议与 SSRF 私网/元数据地址阻断规则。"""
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
    """解析并校验全部目标 IP（Fail-Closed），返回首个合规 IP 以固定连接防止 DNS 重绑定。"""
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
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> KbOutboxEvent:
    """按 dedup_key 幂等登记事务发件箱事件（委托 publication.mutations.enqueue_outbox_event_in_tx）。"""
    if target_mask < 1:
        raise ValueError("target_mask 必须大于等于 1")
    event, _ = await enqueue_outbox_event_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        dedup_key=dedup_key,
        event_type=event_type,
        payload_json=dict(payload),
        target_mask=target_mask,
        clock=clock,
        auto_commit=auto_commit,
    )
    if auto_commit:
        await db.refresh(event)
    return event


async def claim_pending_outbox_batch(
    db: AsyncSession,
    *,
    batch_size: int = 50,
    lease_seconds: int = 30,
    max_retries: int = MAX_OUTBOX_RETRIES,
    clock: Clock = default_clock,
) -> list[KbOutboxEvent]:
    """按租约机制批量认领待消费或租约过期的非 DISPATCH_INGEST 发件箱事件，跳过终态与死信。"""
    if batch_size < 1:
        raise ValueError("batch_size 必须大于等于 1")
    if lease_seconds < 1:
        raise ValueError("lease_seconds 必须大于等于 1")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    lease_deadline = now + timedelta(seconds=lease_seconds)
    status_expr = KbOutboxEvent.payload_json["status"].as_string()
    stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
            KbOutboxEvent.done_mask.bitwise_and(KbOutboxEvent.target_mask) != KbOutboxEvent.target_mask,
            KbOutboxEvent.target_status.in_(
                (
                    OutboxTargetStatus.PENDING.value,
                    OutboxTargetStatus.RETRY_WAIT.value,
                    OutboxTargetStatus.IN_FLIGHT.value,
                ),
            ),
            KbOutboxEvent.retry_count < max_retries,
            or_(
                status_expr.is_(None),
                status_expr != OUTBOX_STATUS_FAILED,
            ),
            or_(
                KbOutboxEvent.locked_until.is_(None),
                KbOutboxEvent.locked_until <= now,
            ),
            or_(
                KbOutboxEvent.next_retry_at.is_(None),
                KbOutboxEvent.next_retry_at <= now,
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
        event.target_status = OutboxTargetStatus.IN_FLIGHT.value
        event.locked_until = lease_deadline
        event.update_time = now
        event.update_timestamp = now_ts

    await db.commit()
    return events


async def ack_outbox_target(
    db: AsyncSession,
    *,
    event_id: int,
    completed_bit: int,
    trace_id: str | None = None,
    clock: Clock = default_clock,
) -> int:
    """确认发件箱事件的指定目标位；严禁触碰 KbActivePointer 或提升 KbDocument.active_version。"""
    if completed_bit <= 0:
        raise ValueError("completed_bit 必须为正整数位掩码")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(
                KbOutboxEvent.id == event_id,
                KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
            ),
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
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    if is_outbox_target_completed(updated_mask, target_mask):
        updated_payload = dict(event.payload_json or {})
        updated_payload.pop("retryable_chunk_ids", None)
        if updated_payload.get("status") in {OUTBOX_STATUS_RETRYING, OUTBOX_STATUS_FAILED}:
            updated_payload["status"] = OUTBOX_STATUS_COMPLETED
        allowed_statuses = (
            OutboxTargetStatus.PENDING.value,
            OutboxTargetStatus.RETRY_WAIT.value,
            OutboxTargetStatus.IN_FLIGHT.value,
            OutboxTargetStatus.DELIVERED.value,
        )
        await db.execute(
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.id == event_id,
                KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
                KbOutboxEvent.target_status.in_(allowed_statuses),
            )
            .values(
                target_status=OutboxTargetStatus.DELIVERED.value,
                done_mask=updated_mask,
                payload_json=updated_payload,
                locked_until=None,
                next_retry_at=None,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch"),
        )
        await db.commit()
    else:
        await db.execute(
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.id == event_id,
                KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
            )
            .values(
                done_mask=updated_mask,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch"),
        )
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
    trace_id: str | None = None,
    clock: Clock = default_clock,
) -> int:
    """记录发件箱投递失败并经 advance_outbox_target_delivery 推进至 RETRY_WAIT 或 DEAD。"""
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds 不能为负数")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(
                KbOutboxEvent.id == event_id,
                KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
            ),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    now = normalize_clock_time(clock())
    updated_retry = int(event.retry_count) + 1
    is_terminal_dead_letter = dead_letter or updated_retry >= max_retries

    updated_payload = dict(event.payload_json or {})
    if payload_patch:
        updated_payload.update(payload_patch)

    reason_text = dead_letter_reason or ("max_retries_exceeded" if updated_retry >= max_retries else "permanent_failures")
    if is_terminal_dead_letter:
        updated_payload["status"] = OUTBOX_STATUS_FAILED
        updated_payload["dead_lettered"] = True
        updated_payload["dead_letter_reason"] = reason_text
    else:
        updated_payload["status"] = OUTBOX_STATUS_RETRYING

    event.payload_json = updated_payload

    if str(event.target_status) in {OutboxTargetStatus.PENDING.value, OutboxTargetStatus.RETRY_WAIT.value}:
        await advance_outbox_target_delivery(
            db,
            event_id=event_id,
            target_status=OutboxTargetStatus.IN_FLIGHT,
            trace_id=trace_id,
            clock=clock,
            auto_commit=False,
        )

    if is_terminal_dead_letter:
        await advance_outbox_target_delivery(
            db,
            event_id=event_id,
            target_status=OutboxTargetStatus.DEAD,
            last_error=reason_text[:1000],
            trace_id=trace_id,
            clock=clock,
            auto_commit=True,
        )
    else:
        next_retry_at = now + timedelta(seconds=backoff_seconds)
        await advance_outbox_target_delivery(
            db,
            event_id=event_id,
            target_status=OutboxTargetStatus.RETRY_WAIT,
            next_retry_at=next_retry_at,
            last_error=(dead_letter_reason or str(updated_payload.get("last_error") or "retry_wait"))[:1000],
            trace_id=trace_id,
            clock=clock,
            auto_commit=True,
        )

    refreshed = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event_id))).scalar_one()
    return int(refreshed.retry_count)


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
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """执行 WEBHOOK_NOTIFY 真实 HTTP POST 投递、HMAC 签名、SSRF 防护与 4xx/5xx 分类重试。"""
    event_id = int(event.id)
    target_mask = int(event.target_mask)
    event_type = str(event.event_type)
    dedup_key = str(event.dedup_key)
    doc_uid = str(event.doc_uid)
    raw_url = str(payload.get("webhook_url") or payload.get("url") or payload.get("target_url") or "").strip()
    body_bytes = _build_webhook_payload_bytes(event, payload)

    # 在执行远端 DNS 解析与最长 30s 的 Webhook HTTP POST 前先释放只读事务，避免连接池被长事务锁死
    if session.in_transaction():
        await session.rollback()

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
            clock=clock,
        )
        return {
            "event_id": event_id,
            "event_type": event_type,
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

    headers: dict[str, str] = {
        "Content-Type": "application/json; charset=utf-8",
        "X-Loom-Event": event_type,
        "X-Loom-Delivery": dedup_key,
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
            clock=clock,
        )
        is_dead = retry_count >= max_retries
        return {
            "event_id": event_id,
            "event_type": event_type,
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
            f"Outbox WEBHOOK_NOTIFY 投递成功: event_id={event_id}, status={status_code}, doc_uid={doc_uid}",
        )
        done_mask = await ack_outbox_target(
            session,
            event_id=event_id,
            completed_bit=target_mask,
            clock=clock,
        )
        return {
            "event_id": event_id,
            "event_type": event_type,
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
        clock=clock,
    )
    is_dead = is_permanent or retry_count >= max_retries
    return {
        "event_id": event_id,
        "event_type": event_type,
        "acked": False,
        "dead_lettered": is_dead,
        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
        "http_status": status_code,
        "retry_count": retry_count,
        "error": f"HTTP {status_code}",
    }


async def dispatch_single_outbox_event(
    session: AsyncSession,
    event: KbOutboxEvent,
    *,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    backoff_seconds: int = 15,
    max_retries: int = MAX_OUTBOX_RETRIES,
    retention_seconds: int = DEFAULT_BUILD_RETENTION_SECONDS,
    http_client: httpx.AsyncClient | None = None,
    webhook_timeout_seconds: float = DEFAULT_WEBHOOK_TIMEOUT_SECONDS,
    webhook_secret: str | None = None,
    allow_private_urls: bool = False,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """派发单条非激活类事务发件箱事件；确认投递绝不切换生效指针或提升文档版本。"""
    cfg = settings or get_config()
    owns_store = False
    store: HybridVectorStore | None = vector_store
    owns_model_gateway = False
    active_model_gateway: ModelGatewayClient | None = model_gateway

    def _ensure_vector_store() -> HybridVectorStore | None:
        nonlocal store, owns_store
        if store is None and (getattr(cfg, "QDRANT_ENABLED", False) or str(getattr(cfg, "QDRANT_URL", "")).strip()):
            # 延迟导入：仅在需要创建向量客户端时加载 Qdrant，避免控制面启动及 Webhook/状态切换拉起 qdrant_client/numpy。
            from app.integrations.qdrant import QdrantHybridVectorStore

            store = QdrantHybridVectorStore.from_settings(cfg)
            owns_store = True
        return store

    def _ensure_model_gateway() -> ModelGatewayClient | None:
        nonlocal active_model_gateway, owns_model_gateway
        if active_model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
            # 延迟导入：仅在 UPSERT_INDEX 需要向量化时按需加载模型网关客户端，避免纯 Webhook 路径提前初始化。
            from app.integrations.model_gateway import ModelGatewayClient

            active_model_gateway = ModelGatewayClient.from_settings(cfg)
            owns_model_gateway = True
        return active_model_gateway

    event_id = int(event.id)
    target_mask = int(event.target_mask)
    payload = dict(event.payload_json or {})

    if str(event.event_type) in _INTERNAL_CONTROL_OUTBOX_TYPES:
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "skipped": True,
            "reason": "internal_control_event",
        }

    if str(event.target_status) == OutboxTargetStatus.DEAD.value or payload.get("status") == OUTBOX_STATUS_FAILED or int(event.retry_count) >= max_retries:
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": True,
            "status": OUTBOX_STATUS_FAILED,
            "retry_count": int(event.retry_count),
        }

    try:
        target: VectorCollectionTarget | None = None
        if event.event_type in (OutboxEventType.UPSERT_INDEX.value, OutboxEventType.UPDATE_TAGS.value):
            ref = event.build_uid or payload.get("build_uid")
            build = await session.scalar(
                select(KbDocBuild).where(KbDocBuild.tenant_id == event.tenant_id, KbDocBuild.kb_id == event.kb_id, KbDocBuild.build_uid == ref),
            )
            if build is not None:
                target = await try_build_vector_target(session, build)
        if event.event_type == OutboxEventType.UPSERT_INDEX.value:
            ev_tenant_id = str(event.tenant_id)
            ev_kb_id = str(event.kb_id)
            ev_doc_uid = str(event.doc_uid)
            ev_doc_version = int(event.doc_version)
            ev_build_uid = event.build_uid
            ev_generation = target.generation if target else int(payload.get("generation") or 1)
            ev_type = str(event.event_type)

            # 延迟导入：仅在 UPSERT_INDEX 发件箱重试路径按需加载切块读取器。
            from app.services.publication.chunk_loader import load_build_chunks

            # 延迟导入：仅在 UPSERT_INDEX 发件箱重试路径按需加载索引构造器。
            from app.services.publication.indexer import (
                build_chunk_doc_id,
                build_hybrid_vector_point,
                resolve_chunk_dense_vectors,
            )

            all_chunks = (
                await load_build_chunks(
                    session,
                    tenant_id=ev_tenant_id,
                    kb_id=ev_kb_id,
                    doc_uid=ev_doc_uid,
                    build_uid=ev_build_uid,
                    storage=storage_client,
                    settings=cfg,
                )
                if ev_build_uid is not None
                else []
            )
            if session.in_transaction():
                await session.commit()

            raw_retryable_ids = payload.get("retryable_chunk_ids")
            if isinstance(raw_retryable_ids, list) and raw_retryable_ids:
                retry_id_set = {str(cid) for cid in raw_retryable_ids}
                chunks_to_send = [
                    chunk
                    for chunk in all_chunks
                    if chunk.chunk_uid in retry_id_set or (ev_build_uid is not None and build_chunk_doc_id(ev_build_uid, chunk.chunk_index) in retry_id_set)
                ]
            else:
                chunks_to_send = all_chunks

            accumulated_permanent = _merge_unique_ids(payload.get("permanent_failure_ids"), [])
            explicit_embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip()
            embedding_dim = max(
                1,
                int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
            )

            resolved_store = _ensure_vector_store()
            if resolved_store is not None and chunks_to_send:
                embedding_model = target.model if target else explicit_embedding_model or "embedding-default"
                if target:
                    embedding_dim = target.dimensions
                resolved_target = target or VectorCollectionTarget(
                    tenant_id=ev_tenant_id,
                    kb_id=ev_kb_id,
                    generation=ev_generation,
                    dimensions=embedding_dim,
                    model=embedding_model,
                    allow_lexical_fallback=True,
                )
                try:
                    dense_vectors = await resolve_chunk_dense_vectors(
                        chunks_to_send,
                        model_gateway=_ensure_model_gateway(),
                        embedding_model=embedding_model,
                        priority=QoSPriority.P2_BULK,
                        dimensions=embedding_dim,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"Outbox UPSERT_INDEX 向量化失败（待重试）: event_id={event_id}, err={exc}")
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter_reason=str(exc),
                        clock=clock,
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

                points = [
                    build_hybrid_vector_point(chunk, generation=ev_generation, dense_vector=dense_vec)
                    for chunk, dense_vec in zip(chunks_to_send, dense_vectors, strict=True)
                ]
                try:
                    await resolved_store.ensure_target(resolved_target)
                    await resolved_store.upsert_points(resolved_target, points)
                    if ev_build_uid is not None:
                        only_pids = {pt.point_id for pt in points} if isinstance(raw_retryable_ids, list) and raw_retryable_ids else None
                        await upsert_build_chunk_evidences_in_tx(
                            session,
                            tenant_id=ev_tenant_id,
                            kb_id=ev_kb_id,
                            doc_uid=ev_doc_uid,
                            doc_version=ev_doc_version,
                            generation=ev_generation,
                            build_uid=ev_build_uid,
                            chunks=chunks_to_send,
                            only_point_ids=only_pids,
                        )
                        await session.commit()
                except ValueError as exc:
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter=True,
                        dead_letter_reason=str(exc),
                        clock=clock,
                    )
                    return {
                        "event_id": event_id,
                        "event_type": ev_type,
                        "acked": False,
                        "dead_lettered": True,
                        "status": OUTBOX_STATUS_FAILED,
                        "retry_count": retry_count,
                        "error": str(exc),
                    }
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"Outbox UPSERT_INDEX Qdrant 派发异常: event_id={event_id}, err={exc}")
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter_reason=str(exc),
                        clock=clock,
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
                    clock=clock,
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

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
                clock=clock,
            )
            return {
                "event_id": event_id,
                "event_type": ev_type,
                "acked": True,
                "promoted": False,
                "done_mask": done_mask,
                "chunk_count": len(all_chunks),
            }

        if event.event_type == OutboxEventType.UPDATE_TAGS.value:
            ev_tenant_id = str(event.tenant_id)
            ev_kb_id = str(event.kb_id)
            ev_build_uid = str(event.build_uid or payload.get("build_uid") or "").strip()
            ev_type = str(event.event_type)
            raw_facets = payload.get("normalized_facets")
            normalized_facets = [str(f).strip() for f in raw_facets if str(f).strip()] if isinstance(raw_facets, list) else []

            updated_count = 0
            if ev_build_uid:
                updated_count = await update_build_chunk_evidence_tags_in_tx(
                    session,
                    tenant_id=ev_tenant_id,
                    kb_id=ev_kb_id,
                    build_uid=ev_build_uid,
                    normalized_facets=normalized_facets,
                )
            if session.in_transaction():
                await session.commit()

            resolved_store = _ensure_vector_store() if target is not None and ev_build_uid else store
            if resolved_store is not None and target is not None and ev_build_uid:
                try:
                    await resolved_store.update_tags(target, build_uid=ev_build_uid, tag_facets=normalized_facets)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"Outbox UPDATE_TAGS Qdrant 更新失败（待重试）: event_id={event_id}, err={exc}")
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter_reason=str(exc),
                        clock=clock,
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

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
                clock=clock,
            )
            return {
                "event_id": event_id,
                "event_type": ev_type,
                "acked": True,
                "done_mask": done_mask,
                "updated_chunks": updated_count,
            }

        if event.event_type == OutboxEventType.DELETE_VERSION.value:
            ev_tenant_id = str(event.tenant_id)
            ev_kb_id = str(event.kb_id)
            ev_doc_uid = str(event.doc_uid)
            ev_build_uid = str(event.build_uid or payload.get("retired_build_uid") or payload.get("previous_build_uid") or "").strip()
            ev_type = str(event.event_type)

            if ev_build_uid:
                owns_cleanup_storage = False
                cleanup_storage: RustFSClient | None = storage_client
                if cleanup_storage is None and getattr(cfg, "RUSTFS_ENABLED", False):
                    # 延迟导入：仅在 DELETE_VERSION 回收路径按需加载对象存储客户端。
                    from app.integrations.storage import RustFSClient

                    cleanup_storage = RustFSClient.from_settings(cfg)
                    owns_cleanup_storage = True
                try:
                    # 延迟导入：仅在 DELETE_VERSION 回收路径按需加载构建清理器。
                    from app.services.publication.cleanup import cleanup_build_artifacts

                    report = await cleanup_build_artifacts(
                        session,
                        tenant_id=ev_tenant_id,
                        kb_id=ev_kb_id,
                        doc_uid=ev_doc_uid,
                        build_uid=ev_build_uid,
                        storage=cleanup_storage,
                        vector_store=_ensure_vector_store(),
                        retention_seconds=retention_seconds,
                        clock=clock,
                    )
                finally:
                    if owns_cleanup_storage and cleanup_storage is not None:
                        await cleanup_storage.close()

                if not report.cleaned and report.skipped_reason == "within_retention_period" and report.retry_after_seconds is not None:
                    now = normalize_clock_time(clock())
                    now_ts = int(now.timestamp())
                    deferred_until = now + timedelta(seconds=max(1, int(report.retry_after_seconds)))
                    ev_row = (await session.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event_id))).scalar_one()
                    ev_row.target_status = OutboxTargetStatus.RETRY_WAIT.value
                    ev_row.next_retry_at = deferred_until
                    ev_row.locked_until = None
                    ev_row.update_time = now
                    ev_row.update_timestamp = now_ts
                    await session.commit()
                    return {
                        "event_id": event_id,
                        "event_type": ev_type,
                        "acked": False,
                        "dead_lettered": False,
                        "deferred": True,
                        "status": OUTBOX_STATUS_RETRYING,
                        "retry_count": int(ev_row.retry_count),
                        "retry_after_seconds": int(report.retry_after_seconds),
                        "skipped_reason": report.skipped_reason,
                    }

                if not report.cleaned and report.retryable:
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter=False,
                        dead_letter_reason=report.skipped_reason or "cleanup_retryable",
                        payload_patch={
                            "last_error": report.last_error or report.skipped_reason,
                            "failed_storage_objects": list(report.failed_storage_objects),
                        },
                        clock=clock,
                    )
                    is_dead = retry_count >= max_retries
                    return {
                        "event_id": event_id,
                        "event_type": ev_type,
                        "acked": False,
                        "dead_lettered": is_dead,
                        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                        "retry_count": retry_count,
                        "skipped_reason": report.skipped_reason,
                        "failed_storage_objects": list(report.failed_storage_objects),
                    }

                done_mask = await ack_outbox_target(
                    session,
                    event_id=event_id,
                    completed_bit=target_mask,
                    clock=clock,
                )
                return {
                    "event_id": event_id,
                    "event_type": ev_type,
                    "acked": True,
                    "done_mask": done_mask,
                    "cleaned": report.cleaned,
                    "skipped_reason": report.skipped_reason,
                    "deleted_vector_points": report.deleted_vector_points,
                    "deleted_pg_evidences": report.deleted_pg_evidences,
                    "deleted_storage_objects": list(report.deleted_storage_objects),
                    "preserved_raw_object_key": report.preserved_raw_object_key,
                }

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
                clock=clock,
            )
            return {
                "event_id": event_id,
                "event_type": ev_type,
                "acked": True,
                "done_mask": done_mask,
            }

        if event.event_type == OutboxEventType.STATUS_SWITCH.value:
            logger.info(
                f"Outbox 事件已确认投递（不触碰生效指针）: event_id={event_id}, event_type={event.event_type}, doc_uid={event.doc_uid}",
            )
            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
                clock=clock,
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
                clock=clock,
            )

        logger.warning(f"未知 Outbox 事件类型: event_id={event_id}, event_type={event.event_type}")
        retry_count = await fail_outbox_attempt(
            session,
            event_id=event_id,
            backoff_seconds=backoff_seconds,
            max_retries=max_retries,
            dead_letter=True,
            dead_letter_reason=f"unsupported_event_type:{event.event_type}",
            clock=clock,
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
        if owns_store and store is not None:
            await store.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()


async def dispatch_outbox_events_by_ids_async(
    event_ids: Sequence[int],
    *,
    vector_store: HybridVectorStore | None = None,
    settings: BaseConfig | None = None,
    context_label: str = "outbox_async",
) -> None:
    """在独立异步短会话中后台投递指定 Outbox 事件，避免阻塞 HTTP 请求路径。"""
    clean_ids = [int(eid) for eid in event_ids if int(eid) > 0]
    if not clean_ids:
        return
    cfg = settings or get_config()
    try:
        async with db_session.AsyncSessionLocal() as bg_db:
            events = list(
                (
                    await bg_db.execute(
                        select(KbOutboxEvent).where(
                            KbOutboxEvent.id.in_(clean_ids),
                            KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            for outbox_event in events:
                try:
                    await dispatch_single_outbox_event(
                        bg_db,
                        outbox_event,
                        vector_store=vector_store,
                        settings=cfg,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        f"{context_label} Outbox 后台投递失败，将由重试调度保障一致: event_id={outbox_event.id}, err={exc}",
                    )
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"{context_label} Outbox 后台会话执行失败: event_ids={clean_ids}, err={exc}")


__all__ = [
    "DEFAULT_WEBHOOK_TIMEOUT_SECONDS",
    "MAX_OUTBOX_RETRIES",
    "MAX_WEBHOOK_TIMEOUT_SECONDS",
    "OUTBOX_STATUS_COMPLETED",
    "OUTBOX_STATUS_FAILED",
    "OUTBOX_STATUS_RETRYING",
    "WEBHOOK_SIGNATURE_HEADER",
    "WebhookSSRFError",
    "ack_outbox_target",
    "claim_pending_outbox_batch",
    "compute_webhook_signature",
    "dispatch_outbox_events_by_ids_async",
    "dispatch_single_outbox_event",
    "enqueue_outbox_event",
    "fail_outbox_attempt",
    "has_outbox_target_bit",
    "is_outbox_target_completed",
    "validate_webhook_url",
]
