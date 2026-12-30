# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:28:00
# @Author  : yangyuexiong
# @File    : service.py
"""运行治理跨实例 QoS 策略持久化与系统监控总览服务（operations 域独占写 kb_qos_policies）。"""

from collections.abc import Collection
from typing import Any, cast

from sqlalchemy import func, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentIngestStatus, DocumentLifecycleStatus, IngestRunStatus
from app.integrations.qos import QoSGovernor
from app.models.base import shanghai_now
from app.models.document import KbDocument, KbIngestRun
from app.models.operations import KbQosPolicy
from app.models.outbox import KbOutboxEvent
from app.services.access import record_audit_log


async def apply_persisted_qos_policy_readonly(
    db: AsyncSession,
    *,
    tenant_id: str,
    governor: QoSGovernor,
    policy_scope: str = "default",
) -> bool:
    """纯只读查询持久化 QoS 策略并同步到治理器，避免 Worker 路径产生额外建行写放大。"""
    policy = (
        await db.execute(
            select(KbQosPolicy).where(
                KbQosPolicy.tenant_id == tenant_id,
                KbQosPolicy.policy_scope == policy_scope,
            ),
        )
    ).scalar_one_or_none()
    if policy is None:
        return False
    governor.update_runtime_policy(
        day_bulk_quota=int(policy.day_bulk_quota),
        night_bulk_quota=int(policy.night_bulk_quota),
        pause_bulk=bool(policy.pause_bulk),
    )
    return True


async def sync_qos_policy_from_db(
    db: AsyncSession,
    *,
    tenant_id: str,
    policy_scope: str = "default",
    governor: QoSGovernor | None = None,
    settings: BaseConfig | None = None,
) -> tuple[QoSGovernor, KbQosPolicy]:
    """从数据库加载持久化 QoS 策略并同步到当前进程 QoS 治理器，确保多实例执行同一策略版本。"""
    cfg = settings or get_config()
    policy = await get_or_create_qos_policy(
        db,
        tenant_id=tenant_id,
        policy_scope=policy_scope,
        settings=cfg,
    )
    active_governor = governor if governor is not None else QoSGovernor.from_settings(cfg)
    active_governor.update_runtime_policy(
        day_bulk_quota=int(policy.day_bulk_quota),
        night_bulk_quota=int(policy.night_bulk_quota),
        pause_bulk=bool(policy.pause_bulk),
    )
    return active_governor, policy


async def get_qos_metrics_snapshot(
    db: AsyncSession | None = None,
    *,
    tenant_id: str = "default-tenant",
    policy_scope: str = "default",
    governor: QoSGovernor | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """查询当前实例或集群级 QoS 信号量、Min-RTT AIMD 与五舱熔断实时快照（传入 db 时先从 PG 同步策略版本）。"""
    cfg = settings or get_config()
    policy_revision: int | None = None
    if db is not None:
        active_governor, policy = await sync_qos_policy_from_db(
            db,
            tenant_id=tenant_id,
            policy_scope=policy_scope,
            governor=governor,
            settings=cfg,
        )
        policy_revision = int(policy.revision)
    else:
        active_governor = governor if governor is not None else QoSGovernor.from_settings(cfg)
    snapshot = await active_governor.snapshot_metrics_async()
    if policy_revision is not None:
        snapshot["policy_revision"] = policy_revision
        snapshot["policy_scope"] = policy_scope
    return snapshot


async def get_or_create_qos_policy(
    db: AsyncSession,
    *,
    tenant_id: str,
    policy_scope: str = "default",
    settings: BaseConfig | None = None,
) -> KbQosPolicy:
    """读取或并发安全地初始化租户持久化 QoS 策略记录。"""
    existing = (
        await db.execute(
            select(KbQosPolicy).where(
                KbQosPolicy.tenant_id == tenant_id,
                KbQosPolicy.policy_scope == policy_scope,
            ),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing

    cfg = settings or get_config()
    bulk_default = max(0, cfg.QOS_TOTAL_WEIGHT_CAPACITY - cfg.QOS_RESERVED_P0_WEIGHT - cfg.QOS_RESERVED_P1_WEIGHT)
    policy = KbQosPolicy(
        tenant_id=tenant_id,
        policy_scope=policy_scope,
        day_bulk_quota=bulk_default,
        night_bulk_quota=bulk_default,
        pause_bulk=False,
        total_weight_capacity=cfg.QOS_TOTAL_WEIGHT_CAPACITY,
        reserved_p0_weight=cfg.QOS_RESERVED_P0_WEIGHT,
        reserved_p1_weight=cfg.QOS_RESERVED_P1_WEIGHT,
        updated_by="system",
        revision=1,
        is_deleted=0,
        status=1,
    )
    db.add(policy)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        return (
            await db.execute(
                select(KbQosPolicy).where(
                    KbQosPolicy.tenant_id == tenant_id,
                    KbQosPolicy.policy_scope == policy_scope,
                ),
            )
        ).scalar_one()
    await db.refresh(policy)
    return policy


async def update_qos_policy(
    db: AsyncSession,
    *,
    tenant_id: str = "default-tenant",
    policy_scope: str = "default",
    governor: QoSGovernor | None = None,
    settings: BaseConfig | None = None,
    day_bulk_quota: int | None = None,
    night_bulk_quota: int | None = None,
    pause_bulk: bool | None = None,
    updated_by: str = "console",
    expected_revision: int | None = None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """通过原子 SQL CAS 持久化 QoS 策略至数据库并同步更新运行中 QoS 治理器，返回最新指标快照。"""
    cfg = settings or get_config()
    policy = await get_or_create_qos_policy(
        db,
        tenant_id=tenant_id,
        policy_scope=policy_scope,
        settings=cfg,
    )
    target_revision = int(policy.revision) if expected_revision is None else int(expected_revision)
    before_state = {
        "day_bulk_quota": int(policy.day_bulk_quota),
        "night_bulk_quota": int(policy.night_bulk_quota),
        "pause_bulk": bool(policy.pause_bulk),
        "revision": int(policy.revision),
    }
    next_day = int(policy.day_bulk_quota) if day_bulk_quota is None else max(0, int(day_bulk_quota))
    next_night = int(policy.night_bulk_quota) if night_bulk_quota is None else max(0, int(night_bulk_quota))
    next_pause = bool(policy.pause_bulk) if pause_bulk is None else bool(pause_bulk)

    cas_stmt = (
        update(KbQosPolicy)
        .where(
            KbQosPolicy.tenant_id == tenant_id,
            KbQosPolicy.policy_scope == policy_scope,
            KbQosPolicy.revision == target_revision,
        )
        .values(
            day_bulk_quota=next_day,
            night_bulk_quota=next_night,
            pause_bulk=next_pause,
            updated_by=updated_by,
            revision=KbQosPolicy.revision + 1,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        await db.rollback()
        raise CustomException(
            status_code=409,
            detail=f"QoS 策略 CAS 更新冲突: tenant_id={tenant_id}, scope={policy_scope}, expected_revision={target_revision}",
            custom_code=40914,
        )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=None,
        domain="operations",
        command="update_qos_policy_version",
        actor=updated_by,
        resource_type="qos_policy",
        resource_uid=f"{tenant_id}:{policy_scope}",
        before_state=before_state,
        after_state={
            "day_bulk_quota": next_day,
            "night_bulk_quota": next_night,
            "pause_bulk": next_pause,
            "revision": target_revision + 1,
        },
        reason="更新 QoS 配额与批量限流策略",
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()
    policy_revision = target_revision + 1

    active_governor = governor if governor is not None else QoSGovernor.from_settings(cfg)
    active_governor.update_runtime_policy(
        day_bulk_quota=next_day,
        night_bulk_quota=next_night,
        pause_bulk=next_pause,
    )
    snapshot = await active_governor.snapshot_metrics_async()
    snapshot["policy_revision"] = policy_revision
    snapshot["policy_scope"] = policy_scope
    return snapshot


async def get_monitor_overview(
    db: AsyncSession,
    *,
    tenant_id: str,
    authorized_kb_ids: Collection[str],
    settings: BaseConfig | None = None,
    governor: QoSGovernor | None = None,
    vision_registry: Any | None = None,
    model_gateway: Any | None = None,
) -> dict[str, Any]:
    """汇总实时引擎状态、最近入库执行、增量发件箱事件及异常隔离文档。"""
    cfg = settings or get_config()
    qos_snapshot = await get_qos_metrics_snapshot(
        db,
        tenant_id=tenant_id,
        governor=governor,
        settings=cfg,
    )
    vision_available = bool(vision_registry is not None and getattr(vision_registry, "is_available", lambda: False)())
    gateway_configured = bool(getattr(cfg, "MODEL_GATEWAY_BASE_URL", None))
    if model_gateway is not None and getattr(model_gateway, "base_url", None):
        gateway_configured = True

    engines = [
        {
            "key": "doc_parser",
            "name": "文档与版面解析引擎",
            "status": "online",
            "badge": "在线",
            "detail": "office-oxide / python-calamine / pdfplumber / pypdfium2 / pikepdf",
            "metric": "本地就绪",
        },
        {
            "key": "tabular_engine",
            "name": "结构化表格计算引擎",
            "status": "online",
            "badge": "在线",
            "detail": "Polars / PyArrow / DuckDB / SQLGlot",
            "metric": "沙箱就绪",
        },
        {
            "key": "vision_engine",
            "name": "视觉多模态解析服务",
            "status": "online" if vision_available else "standby",
            "badge": "在线" if vision_available else "未配置外部视觉",
            "detail": "扫描件与签章识别",
            "metric": "多提供方" if vision_available else "纯文本直通",
        },
        {
            "key": "model_gateway",
            "name": "向量与重排模型网关",
            "status": "online" if gateway_configured else "standby",
            "badge": "在线" if gateway_configured else "本地稀疏回退",
            "detail": "Embedding / Cross-Encoder Rerank",
            "metric": "已连接网关" if gateway_configured else "本地 BM25+稀疏",
        },
    ]
    online_count = sum(1 for item in engines if item["status"] == "online")

    runs_stmt = select(
        KbIngestRun.id,
        KbIngestRun.run_uid,
        KbIngestRun.kb_id,
        KbIngestRun.doc_uid,
        KbIngestRun.doc_version,
        KbIngestRun.current_stage,
        KbIngestRun.run_status,
        KbIngestRun.error_detail,
        KbIngestRun.update_time,
        KbIngestRun.create_time,
    ).where(KbIngestRun.tenant_id == tenant_id)
    events_stmt = select(
        KbOutboxEvent.id,
        KbOutboxEvent.kb_id,
        KbOutboxEvent.doc_uid,
        KbOutboxEvent.event_type,
        KbOutboxEvent.done_mask,
        KbOutboxEvent.target_mask,
        KbOutboxEvent.target_status,
        KbOutboxEvent.last_error,
        KbOutboxEvent.update_time,
        KbOutboxEvent.create_time,
    ).where(KbOutboxEvent.tenant_id == tenant_id)
    abnormal_runs_stmt = select(KbIngestRun.doc_uid).where(
        KbIngestRun.tenant_id == tenant_id,
        or_(
            KbIngestRun.run_status.in_(
                [IngestRunStatus.FAILED.value, IngestRunStatus.POISONED.value],
            ),
            KbIngestRun.crash_count > 0,
        ),
    )
    legacy_abnormal_stmt = select(KbDocument.doc_uid).where(
        KbDocument.tenant_id == tenant_id,
        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
        or_(
            KbDocument.ingest_status.in_(
                [DocumentIngestStatus.FAILED.value, DocumentIngestStatus.POISONED.value],
            ),
            KbDocument.crash_count > 0,
        ),
    )
    if "*" not in authorized_kb_ids:
        allowed_list = list(authorized_kb_ids)
        runs_stmt = runs_stmt.where(KbIngestRun.kb_id.in_(allowed_list))
        events_stmt = events_stmt.where(KbOutboxEvent.kb_id.in_(allowed_list))
        abnormal_runs_stmt = abnormal_runs_stmt.where(KbIngestRun.kb_id.in_(allowed_list))
        legacy_abnormal_stmt = legacy_abnormal_stmt.where(KbDocument.kb_id.in_(allowed_list))

    recent_runs = list((await db.execute(runs_stmt.order_by(KbIngestRun.id.desc()).limit(20))).all())
    recent_events = list((await db.execute(events_stmt.order_by(KbOutboxEvent.id.desc()).limit(20))).all())
    abnormal_run_doc_uids = list((await db.execute(abnormal_runs_stmt.order_by(KbIngestRun.id.desc()).limit(100))).scalars().all())
    legacy_abnormal_doc_uids = list((await db.execute(legacy_abnormal_stmt.order_by(KbDocument.id.desc()).limit(20))).scalars().all())

    # 权威派生异常文档：仅当文档最新一次 KbIngestRun 处于 FAILED/POISONED 或 crash_count > 0 时标记异常
    candidate_doc_uids = {str(uid) for uid in abnormal_run_doc_uids} | {str(uid) for uid in legacy_abnormal_doc_uids}
    abnormal_items: list[dict[str, Any]] = []
    if candidate_doc_uids:
        live_docs = list(
            (
                await db.execute(
                    select(
                        KbDocument.doc_uid,
                        KbDocument.kb_id,
                        KbDocument.title,
                        KbDocument.ingest_status,
                        KbDocument.crash_count,
                        KbDocument.update_time,
                        KbDocument.create_time,
                    ).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.doc_uid.in_(list(candidate_doc_uids)),
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    ),
                )
            ).all(),
        )
        live_doc_uids = [str(doc.doc_uid) for doc in live_docs]
        latest_run_by_doc: dict[str, Any] = {}
        if live_doc_uids:
            latest_run_id_sq = (
                select(
                    KbIngestRun.doc_uid.label("doc_uid"),
                    func.max(KbIngestRun.id).label("max_id"),
                )
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.doc_uid.in_(live_doc_uids),
                )
                .group_by(KbIngestRun.doc_uid)
                .subquery()
            )
            latest_run_rows = (
                await db.execute(
                    select(
                        KbIngestRun.doc_uid,
                        KbIngestRun.run_uid,
                        KbIngestRun.run_status,
                        KbIngestRun.crash_count,
                        KbIngestRun.error_detail,
                        KbIngestRun.update_time,
                        KbIngestRun.create_time,
                    ).join(latest_run_id_sq, KbIngestRun.id == latest_run_id_sq.c.max_id),
                )
            ).all()
            for latest_run_row in latest_run_rows:
                latest_run_by_doc[str(latest_run_row.doc_uid)] = latest_run_row

        abnormal_run_statuses = {IngestRunStatus.FAILED.value, IngestRunStatus.POISONED.value}
        for doc in live_docs:
            latest_run = latest_run_by_doc.get(str(doc.doc_uid))
            if latest_run is not None:
                run_status = str(latest_run.run_status)
                crash_count = int(latest_run.crash_count or 0)
                if run_status not in abnormal_run_statuses and crash_count <= 0:
                    continue
                updated_ts = latest_run.update_time or latest_run.create_time or doc.update_time or doc.create_time or shanghai_now()
                abnormal_items.append(
                    {
                        "doc_uid": doc.doc_uid,
                        "kb_id": doc.kb_id,
                        "title": doc.title,
                        "ingest_status": run_status,
                        "crash_count": crash_count,
                        "run_uid": latest_run.run_uid,
                        "error_detail": latest_run.error_detail,
                        "updated_at": updated_ts.isoformat(),
                    },
                )
            elif doc.ingest_status in (DocumentIngestStatus.FAILED.value, DocumentIngestStatus.POISONED.value) or int(doc.crash_count or 0) > 0:
                updated_ts = doc.update_time or doc.create_time or shanghai_now()
                abnormal_items.append(
                    {
                        "doc_uid": doc.doc_uid,
                        "kb_id": doc.kb_id,
                        "title": doc.title,
                        "ingest_status": doc.ingest_status,
                        "crash_count": int(doc.crash_count or 0),
                        "run_uid": None,
                        "error_detail": None,
                        "updated_at": updated_ts.isoformat(),
                    },
                )
        abnormal_items.sort(key=lambda item: item["updated_at"], reverse=True)
        abnormal_items = abnormal_items[:20]

    doc_uids = {run.doc_uid for run in recent_runs} | {ev.doc_uid for ev in recent_events}
    doc_titles: dict[str, str] = {}
    if doc_uids:
        doc_rows = (
            await db.execute(
                select(KbDocument.doc_uid, KbDocument.title).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.doc_uid.in_(list(doc_uids)),
                ),
            )
        ).all()
        doc_titles = {str(uid): str(title) for uid, title in doc_rows}

    activity: list[dict[str, Any]] = []
    for run in recent_runs:
        ts = run.update_time or run.create_time or shanghai_now()
        activity.append(
            {
                "id": f"run-{run.run_uid}",
                "kind": "run",
                "run_uid": run.run_uid,
                "seq": int(run.id),
                "time": ts.strftime("%m-%d %H:%M:%S"),
                "kb_id": run.kb_id,
                "queue_label": "文档解析",
                "title": f"{doc_titles.get(run.doc_uid, run.doc_uid)}（v{int(run.doc_version)} · {run.current_stage}）",
                "status": run.run_status,
                "error_detail": run.error_detail,
            },
        )
    for ev in recent_events:
        ts = ev.update_time or ev.create_time or shanghai_now()
        done = int(ev.done_mask) >= int(ev.target_mask)
        raw_target_status = str(ev.target_status or "").upper()
        if raw_target_status == "DEAD":
            ev_status = "DEAD"
        elif done or raw_target_status == "DELIVERED":
            ev_status = "DONE"
        elif raw_target_status == "RETRY_WAIT":
            ev_status = "RETRY_WAIT"
        else:
            ev_status = "PENDING"
        activity.append(
            {
                "id": f"ev-{ev.id}",
                "kind": "outbox",
                "event_id": int(ev.id),
                "seq": int(ev.id),
                "time": ts.strftime("%m-%d %H:%M:%S"),
                "kb_id": ev.kb_id,
                "queue_label": ev.event_type,
                "title": f"{doc_titles.get(ev.doc_uid, ev.doc_uid)}（事件 #{int(ev.id)}）",
                "status": ev_status,
                "error_detail": ev.last_error,
            },
        )
    activity.sort(key=lambda item: item["time"], reverse=True)

    return {
        "engines": engines,
        "online_engine_count": online_count,
        "total_engine_count": len(engines),
        "qos": qos_snapshot,
        "activity": activity[:25],
        "abnormal_documents": abnormal_items,
    }
