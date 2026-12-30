# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:28:00
# @Author  : yangyuexiong
# @File    : service.py
"""知识库目录元数据与树形目录 CAS 管理服务（catalog 域独占写 kb_catalogs 与 kb_directories）。"""

import hashlib
import json
import uuid
from collections.abc import Collection, Mapping
from datetime import datetime
from typing import Any, cast

from sqlalchemy import and_, case, delete, exists, func, or_, select, tuple_, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentIngestStatus, DocumentLifecycleStatus, IngestRunStatus
from app.models.base import shanghai_datetime, shanghai_now
from app.models.catalog import KbCatalog, KbDirectory
from app.models.document import KbActivePointer, KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.models.ontology import KbConcept, KbOntologyRule
from app.models.release import KbBinding, KbRelease
from app.models.taxonomy import KbTableMeta
from app.pipelines.templates import DEFAULT_RELEASE_CODE, DEFAULT_RELEASE_DEFINITION
from app.services.access import record_audit_log
from app.services.releases import register_immutable_release, switch_binding_cas


def _compute_definition_digest(payload: dict[str, Any]) -> str:
    """计算发布定义字典的确定性 SHA-256 摘要。"""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _validate_directory_acyclic(parent_map: Mapping[str, str | None]) -> None:
    """校验目录父子映射严格无自环与多节点环路。"""
    for node_id in parent_map:
        visited: set[str] = {node_id}
        cursor = parent_map.get(node_id)
        while cursor is not None:
            if cursor in visited:
                raise CustomException(
                    status_code=400,
                    detail=f"目录树存在循环引用: directory_uid={node_id}",
                    custom_code=40052,
                )
            visited.add(cursor)
            cursor = parent_map.get(cursor)


async def _lock_kb_directory_scope(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> None:
    """在 PostgreSQL 事务内按稳定顺序对知识库目录作用域加行级锁，串行化树结构变更以防并发成环。"""
    bind = db.get_bind()
    if bind is None or bind.dialect.name != "postgresql":
        return
    await db.execute(
        select(KbCatalog.id)
        .where(
            KbCatalog.tenant_id == tenant_id,
            KbCatalog.kb_id == kb_id,
        )
        .with_for_update(),
    )
    await db.execute(
        select(KbDirectory.id)
        .where(
            KbDirectory.tenant_id == tenant_id,
            KbDirectory.kb_id == kb_id,
        )
        .order_by(KbDirectory.id.asc())
        .with_for_update(),
    )


def _flatten_directory_tree(
    directories: list[dict[str, Any]],
    *,
    parent_uid: str | None = None,
) -> list[dict[str, Any]]:
    """将嵌套或扁平目录列表规范化为扁平节点列表，并保留顺序与默认标签。"""
    flat: list[dict[str, Any]] = []
    for idx, item in enumerate(directories):
        if not isinstance(item, dict):
            continue
        raw_uid = str(item.get("directory_uid") or item.get("id") or f"dir-{uuid.uuid4().hex[:8]}").strip()
        name = str(item.get("name") or raw_uid).strip()
        if not raw_uid or not name:
            raise CustomException(status_code=400, detail="目录标识与名称不能为空", custom_code=40001)
        explicit_parent = item.get("parent_directory_uid", item.get("parent_id", parent_uid))
        resolved_parent = str(explicit_parent).strip() if isinstance(explicit_parent, str) and explicit_parent.strip() else None
        raw_tags = item.get("default_tags") or item.get("default_tags_json") or []
        default_tags = [str(tag).strip() for tag in raw_tags if str(tag).strip()] if isinstance(raw_tags, list) else []
        sort_order = int(item.get("sort_order", idx))
        flat.append(
            {
                "directory_uid": raw_uid,
                "parent_directory_uid": resolved_parent,
                "name": name,
                "default_tags": default_tags,
                "sort_order": sort_order,
            },
        )
        children = item.get("children")
        if isinstance(children, list) and children:
            flat.extend(_flatten_directory_tree(children, parent_uid=raw_uid))
    return flat


def _build_nested_directory_tree(rows: list[KbDirectory]) -> list[dict[str, Any]]:
    """将数据库中按顺序加载的目录节点组装为前端兼容的树形结构。"""
    nodes_by_uid: dict[str, dict[str, Any]] = {}
    for row in rows:
        nodes_by_uid[row.directory_uid] = {
            "id": row.directory_uid,
            "directory_uid": row.directory_uid,
            "parent_id": row.parent_directory_uid,
            "parent_directory_uid": row.parent_directory_uid,
            "name": row.name,
            "default_tags": list(row.default_tags_json or []),
            "sort_order": int(row.sort_order),
            "revision": int(row.revision),
            "children": [],
        }

    roots: list[dict[str, Any]] = []
    for row in rows:
        node = nodes_by_uid[row.directory_uid]
        parent_uid = row.parent_directory_uid
        if parent_uid and parent_uid in nodes_by_uid and parent_uid != row.directory_uid:
            nodes_by_uid[parent_uid]["children"].append(node)
        else:
            roots.append(node)
    return roots


def _coerce_naive_shanghai(value: Any) -> datetime | None:
    """将数据库聚合返回的 datetime 或 ISO 字符串统一转换为无时区上海时间。"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return shanghai_datetime(value, naive=True)
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return None
        try:
            parsed = datetime.fromisoformat(cleaned)
        except ValueError:
            return None
        return shanghai_datetime(parsed, naive=True)
    return None


async def list_knowledge_bases(
    db: AsyncSession,
    *,
    tenant_id: str,
    authorized_kb_ids: Collection[str],
) -> list[dict[str, Any]]:
    """发现并汇总租户下所有真实知识库工作空间的目录元数据、文档、切块、表格与发布绑定统计。"""
    catalog_rows = list(
        (
            await db.execute(
                select(KbCatalog).where(
                    KbCatalog.tenant_id == tenant_id,
                    or_(KbCatalog.is_deleted.is_(None), KbCatalog.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    catalog_by_kb = {row.kb_id: row for row in catalog_rows}

    binding_rows = list(
        (
            await db.execute(
                select(KbBinding).where(KbBinding.tenant_id == tenant_id),
            )
        )
        .scalars()
        .all(),
    )
    binding_by_kb = {row.kb_id: row for row in binding_rows}

    release_kbs = set(
        (await db.execute(select(KbRelease.kb_id).where(KbRelease.tenant_id == tenant_id).distinct())).scalars().all(),
    )

    doc_agg_rows = (
        await db.execute(
            select(
                KbDocument.kb_id,
                func.count(KbDocument.id),
                func.max(func.coalesce(KbDocument.update_time, KbDocument.create_time)),
            )
            .where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
            )
            .group_by(KbDocument.kb_id),
        )
    ).all()
    doc_count_by_kb: dict[str, int] = {}
    doc_latest_ts_by_kb: dict[str, datetime] = {}
    for row_kb_id, row_cnt, row_max_ts in doc_agg_rows:
        kb_key = str(row_kb_id)
        doc_count_by_kb[kb_key] = int(row_cnt or 0)
        parsed_ts = _coerce_naive_shanghai(row_max_ts)
        if parsed_ts is not None:
            doc_latest_ts_by_kb[kb_key] = parsed_ts

    concept_agg_rows = (
        await db.execute(
            select(KbConcept.kb_id, func.count(KbConcept.id))
            .where(
                KbConcept.tenant_id == tenant_id,
                or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
            )
            .group_by(KbConcept.kb_id),
        )
    ).all()
    concept_count_by_kb = {str(row_kb_id): int(row_cnt or 0) for row_kb_id, row_cnt in concept_agg_rows}

    all_kb_ids = set(catalog_by_kb.keys()) | set(binding_by_kb.keys()) | release_kbs | set(doc_count_by_kb.keys()) | set(concept_count_by_kb.keys())
    if not all_kb_ids:
        all_kb_ids = {"default-kb"}

    if "*" not in authorized_kb_ids:
        allowed = set(authorized_kb_ids)
        all_kb_ids = {kid for kid in all_kb_ids if kid in allowed}

    if not all_kb_ids:
        return []

    sorted_kb_ids = sorted(all_kb_ids)

    rule_agg_rows = (
        await db.execute(
            select(KbOntologyRule.kb_id, func.count(KbOntologyRule.id))
            .where(
                KbOntologyRule.tenant_id == tenant_id,
                KbOntologyRule.kb_id.in_(sorted_kb_ids),
                or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
            )
            .group_by(KbOntologyRule.kb_id),
        )
    ).all()
    rule_count_by_kb = {str(row_kb_id): int(row_cnt or 0) for row_kb_id, row_cnt in rule_agg_rows}

    release_by_kb: dict[str, KbRelease] = {}
    release_pairs = [(kid, binding_by_kb[kid].active_release_code) for kid in sorted_kb_ids if kid in binding_by_kb]
    if release_pairs:
        rel_rows = list(
            (
                await db.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == tenant_id,
                        tuple_(KbRelease.kb_id, KbRelease.release_code).in_(release_pairs),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        release_by_kb = {str(rel.kb_id): rel for rel in rel_rows}

    parsing_count_by_kb: dict[str, int] = {}
    chunk_count_by_kb: dict[str, int] = {}
    total_tokens_by_kb: dict[str, int] = {}
    table_count_by_kb: dict[str, int] = {}

    kbs_with_docs = [kid for kid in sorted_kb_ids if doc_count_by_kb.get(kid, 0) > 0]
    if kbs_with_docs:
        active_run_statuses = (
            IngestRunStatus.QUEUED.value,
            IngestRunStatus.RUNNING.value,
            IngestRunStatus.RETRY_WAIT.value,
        )
        latest_run_sq = (
            select(
                KbIngestRun.kb_id.label("kb_id"),
                KbIngestRun.doc_uid.label("doc_uid"),
                func.max(KbIngestRun.id).label("max_run_id"),
            )
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id.in_(kbs_with_docs),
            )
            .group_by(KbIngestRun.kb_id, KbIngestRun.doc_uid)
            .subquery()
        )
        parsing_rows = (
            await db.execute(
                select(KbDocument.kb_id, func.count(KbDocument.id))
                .select_from(KbDocument)
                .outerjoin(
                    latest_run_sq,
                    and_(
                        latest_run_sq.c.kb_id == KbDocument.kb_id,
                        latest_run_sq.c.doc_uid == KbDocument.doc_uid,
                    ),
                )
                .outerjoin(KbIngestRun, KbIngestRun.id == latest_run_sq.c.max_run_id)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id.in_(kbs_with_docs),
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    or_(
                        KbIngestRun.run_status.in_(active_run_statuses),
                        and_(
                            KbIngestRun.id.is_(None),
                            KbDocument.ingest_status.in_(
                                (DocumentIngestStatus.PROCESSING.value, DocumentIngestStatus.QUEUED.value),
                            ),
                        ),
                    ),
                )
                .group_by(KbDocument.kb_id),
            )
        ).all()
        parsing_count_by_kb = {str(row_kb_id): int(row_cnt or 0) for row_kb_id, row_cnt in parsing_rows}

        ptr_any = aliased(KbActivePointer)
        any_ptr_exists = exists(
            select(1)
            .select_from(ptr_any)
            .where(
                ptr_any.tenant_id == KbDocument.tenant_id,
                ptr_any.kb_id == KbDocument.kb_id,
                ptr_any.doc_uid == KbDocument.doc_uid,
            ),
        )
        active_gen_expr = func.coalesce(KbBinding.active_generation, 1)
        resolved_build_expr = case(
            (KbActivePointer.active_build_uid.is_not(None), KbActivePointer.active_build_uid),
            (
                and_(
                    active_gen_expr == 1,
                    KbDocument.active_build_uid.is_not(None),
                    ~any_ptr_exists,
                ),
                KbDocument.active_build_uid,
            ),
            else_=None,
        )
        active_builds_raw = (
            select(
                KbDocument.kb_id.label("kb_id"),
                resolved_build_expr.label("build_uid"),
            )
            .select_from(KbDocument)
            .outerjoin(
                KbBinding,
                and_(
                    KbBinding.tenant_id == KbDocument.tenant_id,
                    KbBinding.kb_id == KbDocument.kb_id,
                ),
            )
            .outerjoin(
                KbActivePointer,
                and_(
                    KbActivePointer.tenant_id == KbDocument.tenant_id,
                    KbActivePointer.kb_id == KbDocument.kb_id,
                    KbActivePointer.doc_uid == KbDocument.doc_uid,
                    KbActivePointer.generation == active_gen_expr,
                ),
            )
            .where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id.in_(kbs_with_docs),
                KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
            )
            .subquery()
        )
        active_builds_sq = (
            select(active_builds_raw.c.kb_id, active_builds_raw.c.build_uid).where(active_builds_raw.c.build_uid.is_not(None)).distinct().subquery()
        )

        chunk_rows = (
            await db.execute(
                select(
                    active_builds_sq.c.kb_id,
                    func.coalesce(func.sum(KbDocBuild.chunk_count), 0),
                )
                .select_from(active_builds_sq)
                .join(
                    KbDocBuild,
                    and_(
                        KbDocBuild.tenant_id == tenant_id,
                        KbDocBuild.kb_id == active_builds_sq.c.kb_id,
                        KbDocBuild.build_uid == active_builds_sq.c.build_uid,
                    ),
                )
                .group_by(active_builds_sq.c.kb_id),
            )
        ).all()
        chunk_count_by_kb = {str(row_kb_id): int(row_sum or 0) for row_kb_id, row_sum in chunk_rows}

        token_rows = (
            await db.execute(
                select(
                    active_builds_sq.c.kb_id,
                    func.coalesce(func.sum(KbDocTree.total_tokens), 0),
                )
                .select_from(active_builds_sq)
                .join(
                    KbDocTree,
                    and_(
                        KbDocTree.tenant_id == tenant_id,
                        KbDocTree.kb_id == active_builds_sq.c.kb_id,
                        KbDocTree.build_uid == active_builds_sq.c.build_uid,
                    ),
                )
                .group_by(active_builds_sq.c.kb_id),
            )
        ).all()
        total_tokens_by_kb = {str(row_kb_id): int(row_sum or 0) for row_kb_id, row_sum in token_rows}

        table_rows = (
            await db.execute(
                select(
                    active_builds_sq.c.kb_id,
                    func.count(KbTableMeta.id),
                )
                .select_from(active_builds_sq)
                .join(
                    KbTableMeta,
                    and_(
                        KbTableMeta.tenant_id == tenant_id,
                        KbTableMeta.kb_id == active_builds_sq.c.kb_id,
                        KbTableMeta.build_uid == active_builds_sq.c.build_uid,
                    ),
                )
                .group_by(active_builds_sq.c.kb_id),
            )
        ).all()
        table_count_by_kb = {str(row_kb_id): int(row_cnt or 0) for row_kb_id, row_cnt in table_rows}

    configured_emb = str(getattr(get_config(), "MODEL_EMBEDDING_NAME", "") or "").strip()
    fallback_index_contract = dict(DEFAULT_RELEASE_DEFINITION.get("index_contract", {}))

    results: list[dict[str, Any]] = []
    for kb_id in sorted_kb_ids:
        binding = binding_by_kb.get(kb_id)
        release = release_by_kb.get(kb_id)
        active_generation = int(binding.active_generation) if binding is not None else 1
        active_release_code = str(binding.active_release_code) if binding is not None else DEFAULT_RELEASE_CODE
        binding_revision = int(binding.revision) if binding is not None else 1
        release_version = int(release.release_version) if release is not None else 1

        doc_count = doc_count_by_kb.get(kb_id, 0)
        parsing_count = parsing_count_by_kb.get(kb_id, 0)
        chunk_count = chunk_count_by_kb.get(kb_id, 0)
        total_tokens = total_tokens_by_kb.get(kb_id, 0)
        table_count = table_count_by_kb.get(kb_id, 0)
        concept_count = concept_count_by_kb.get(kb_id, 0)
        rule_count = rule_count_by_kb.get(kb_id, 0)

        dep_lock = dict(release.dependency_lock_json or {}) if release is not None else {}
        console_meta = dict(dep_lock.get("console_meta") or {})
        index_contract = dict(release.index_contract_json or {}) if release is not None else fallback_index_contract
        embedding_raw = index_contract.get("embedding")
        embedding_cfg: dict[str, Any] = embedding_raw if isinstance(embedding_raw, dict) else {}
        default_emb = str(embedding_cfg.get("model") or "sparse_local_v1")
        if default_emb == "sparse_local_v1" and configured_emb:
            default_emb = configured_emb

        catalog = catalog_by_kb.get(kb_id)
        latest_ts = (binding.update_time or binding.create_time) if binding is not None else None
        if (
            catalog is not None
            and catalog.update_time is not None
            and (latest_ts is None or catalog.update_time.replace(tzinfo=None) > latest_ts.replace(tzinfo=None))
        ):
            latest_ts = catalog.update_time
        doc_max_ts = doc_latest_ts_by_kb.get(kb_id)
        if doc_max_ts is not None and (latest_ts is None or doc_max_ts.replace(tzinfo=None) > latest_ts.replace(tzinfo=None)):
            latest_ts = doc_max_ts
        if latest_ts is None:
            latest_ts = shanghai_now()

        resolved_name = catalog.name if catalog is not None else str(console_meta.get("name") or kb_id)
        resolved_template = catalog.template_name if catalog is not None else str(console_meta.get("template_name") or "制度标准解析模板")
        resolved_emb = catalog.embedding_model if catalog is not None else str(console_meta.get("embedding_model") or default_emb)
        base_ontology_flag = bool(catalog.ontology_enabled) if catalog is not None else bool(console_meta.get("ontology_enabled", True))
        ontology_enabled = base_ontology_flag or concept_count > 0 or rule_count > 0

        results.append(
            {
                "kb_id": kb_id,
                "name": resolved_name,
                "template_name": resolved_template,
                "embedding_model": resolved_emb,
                "doc_count": doc_count,
                "parsing_count": parsing_count,
                "chunk_count": chunk_count,
                "table_count": table_count,
                "total_tokens": total_tokens,
                "config_version": f"配置 v{release_version}",
                "active_release_code": active_release_code,
                "active_generation": active_generation,
                "revision": binding_revision,
                "ontology_enabled": ontology_enabled,
                "status": "parsing" if parsing_count > 0 else "normal",
                "updated_at": latest_ts.isoformat() if latest_ts is not None else shanghai_now().isoformat(),
            },
        )

    results.sort(key=lambda item: (item["doc_count"] > 0, item["updated_at"]), reverse=True)
    return results


async def create_knowledge_base(
    db: AsyncSession,
    *,
    tenant_id: str,
    name: str,
    kb_id: str | None = None,
    template_name: str = "制度标准解析模板",
    embedding_model: str = "sparse_local_v1",
    ontology_enabled: bool = True,
    actor: str = "console",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """创建并持久化知识库目录元数据（KbCatalog）以及初始不可变发布版本与生效绑定。"""
    resolved_kb_id = (kb_id or f"kb-{uuid.uuid4().hex[:8]}").strip()
    existing_catalog = (
        await db.execute(
            select(KbCatalog).where(
                KbCatalog.tenant_id == tenant_id,
                KbCatalog.kb_id == resolved_kb_id,
            ),
        )
    ).scalar_one_or_none()
    existing_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == resolved_kb_id,
            ),
        )
    ).scalar_one_or_none()
    if existing_catalog is not None or existing_binding is not None:
        raise CustomException(
            status_code=409,
            detail=f"知识库标识已存在: kb_id={resolved_kb_id}",
            custom_code=40912,
        )

    release_code = "console-init@1"
    definition = dict(DEFAULT_RELEASE_DEFINITION)
    contract = dict(definition["index_contract"])
    if embedding_model.strip():
        contract["embedding"] = {**contract["embedding"], "model": embedding_model.strip()}
    definition["index_contract"] = contract
    console_meta = {
        "name": name.strip(),
        "template_name": template_name.strip() or "制度标准解析模板",
        "embedding_model": embedding_model.strip() or "sparse_local_v1",
        "ontology_enabled": bool(ontology_enabled),
    }

    try:
        catalog = KbCatalog(
            tenant_id=tenant_id,
            kb_id=resolved_kb_id,
            name=console_meta["name"],
            template_name=console_meta["template_name"],
            embedding_model=console_meta["embedding_model"],
            ontology_enabled=bool(ontology_enabled),
            revision=1,
            is_deleted=0,
            status=1,
        )
        db.add(catalog)
        await db.flush()

        release = await register_immutable_release(
            db,
            tenant_id=tenant_id,
            kb_id=resolved_kb_id,
            release_code=release_code,
            release_version=1,
            compiled_digest=_compute_definition_digest(definition),
            definition_json=definition,
            index_contract_json=dict(definition.get("index_contract", {})),
            dependency_lock_json={
                "operator_pack": "builtin@1.0.0",
                "console_meta": console_meta,
                "summary": f"初始化知识库「{console_meta['name']}」默认流水线",
            },
            creator=actor,
            auto_commit=False,
        )
        binding = await switch_binding_cas(
            db,
            tenant_id=tenant_id,
            kb_id=resolved_kb_id,
            target_release_code=release.release_code,
            target_generation=1,
            expected_revision=None,
            auto_commit=False,
        )
        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=resolved_kb_id,
            domain="catalog",
            command="create_knowledge_base",
            actor=actor,
            resource_type="knowledge_base",
            resource_uid=resolved_kb_id,
            before_state=None,
            after_state={
                "kb_id": resolved_kb_id,
                "name": console_meta["name"],
                "active_release_code": binding.active_release_code,
                "active_generation": int(binding.active_generation),
            },
            reason="创建知识库工作空间",
            trace_id=trace_id,
            auto_commit=False,
        )
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise CustomException(
            status_code=409,
            detail=f"知识库标识并发冲突: kb_id={resolved_kb_id}",
            custom_code=40912,
        ) from exc
    except Exception:
        await db.rollback()
        raise

    await db.refresh(binding)
    now_iso = (binding.update_time or binding.create_time or shanghai_now()).isoformat()
    return {
        "kb_id": resolved_kb_id,
        "name": console_meta["name"],
        "template_name": console_meta["template_name"],
        "embedding_model": console_meta["embedding_model"],
        "doc_count": 0,
        "parsing_count": 0,
        "chunk_count": 0,
        "table_count": 0,
        "total_tokens": 0,
        "config_version": "配置 v1",
        "active_release_code": binding.active_release_code,
        "active_generation": int(binding.active_generation),
        "revision": int(binding.revision),
        "ontology_enabled": bool(ontology_enabled),
        "status": "normal",
        "updated_at": now_iso,
    }


async def get_kb_directories(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> list[dict[str, Any]]:
    """从数据库读取指定知识库的受控目录树。"""
    rows = list(
        (
            await db.execute(
                select(KbDirectory)
                .where(
                    KbDirectory.tenant_id == tenant_id,
                    KbDirectory.kb_id == kb_id,
                    or_(KbDirectory.is_deleted.is_(None), KbDirectory.is_deleted == 0),
                )
                .order_by(KbDirectory.sort_order.asc(), KbDirectory.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    return _build_nested_directory_tree(rows)


async def create_directory_node(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    name: str,
    directory_uid: str | None = None,
    parent_directory_uid: str | None = None,
    default_tags: list[str] | None = None,
    sort_order: int = 0,
    actor: str = "console",
) -> KbDirectory:
    """创建单个受控目录节点并校验同库父节点归属与无环约束。"""
    cleaned_uid = (directory_uid or f"dir-{uuid.uuid4().hex[:8]}").strip()
    cleaned_name = name.strip()
    if not cleaned_uid or not cleaned_name:
        raise CustomException(status_code=400, detail="目录标识与名称不能为空", custom_code=40001)
    cleaned_parent = parent_directory_uid.strip() if isinstance(parent_directory_uid, str) and parent_directory_uid.strip() else None

    await _lock_kb_directory_scope(db, tenant_id=tenant_id, kb_id=kb_id)
    existing_rows = list(
        (
            await db.execute(
                select(KbDirectory).where(
                    KbDirectory.tenant_id == tenant_id,
                    KbDirectory.kb_id == kb_id,
                    or_(KbDirectory.is_deleted.is_(None), KbDirectory.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    parent_map = {row.directory_uid: row.parent_directory_uid for row in existing_rows}
    if cleaned_uid in parent_map:
        raise CustomException(status_code=409, detail=f"目录标识已存在: {cleaned_uid}", custom_code=40913)
    if cleaned_parent is not None and cleaned_parent != cleaned_uid and cleaned_parent not in parent_map:
        raise CustomException(status_code=404, detail=f"父目录不存在于当前知识库: {cleaned_parent}", custom_code=40413)
    parent_map[cleaned_uid] = cleaned_parent
    _validate_directory_acyclic(parent_map)

    row = KbDirectory(
        tenant_id=tenant_id,
        kb_id=kb_id,
        directory_uid=cleaned_uid,
        parent_directory_uid=cleaned_parent,
        name=cleaned_name,
        default_tags_json=[str(t).strip() for t in (default_tags or []) if str(t).strip()],
        sort_order=int(sort_order),
        revision=1,
        is_deleted=0,
        status=1,
    )
    db.add(row)
    try:
        await db.flush()
        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            domain="catalog",
            command="mutate_directory_tree_cas",
            actor=actor,
            resource_type="directory",
            resource_uid=cleaned_uid,
            before_state=None,
            after_state={
                "directory_uid": cleaned_uid,
                "parent_directory_uid": cleaned_parent,
                "name": cleaned_name,
                "revision": 1,
            },
            reason="新增目录节点",
            auto_commit=False,
        )
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        raise CustomException(status_code=409, detail=f"目录节点并发创建冲突: {cleaned_uid}", custom_code=40913) from exc
    await db.refresh(row)
    return row


async def update_directory_cas(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    directory_uid: str,
    expected_revision: int,
    name: str | None = None,
    parent_directory_uid: str | None = None,
    update_parent: bool = False,
    default_tags: list[str] | None = None,
    sort_order: int | None = None,
    actor: str = "console",
    trace_id: str | None = None,
) -> KbDirectory:
    """基于 expected_revision CAS 原子编辑目录节点，强制校验无环并拒绝并发冲突（409）。"""
    await _lock_kb_directory_scope(db, tenant_id=tenant_id, kb_id=kb_id)
    existing_rows = list(
        (
            await db.execute(
                select(KbDirectory).where(
                    KbDirectory.tenant_id == tenant_id,
                    KbDirectory.kb_id == kb_id,
                    or_(KbDirectory.is_deleted.is_(None), KbDirectory.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    by_uid = {row.directory_uid: row for row in existing_rows}
    target = by_uid.get(directory_uid)
    if target is None:
        raise CustomException(status_code=404, detail=f"目录节点不存在: {directory_uid}", custom_code=40413)

    next_parent = target.parent_directory_uid
    if update_parent:
        next_parent = parent_directory_uid.strip() if isinstance(parent_directory_uid, str) and parent_directory_uid.strip() else None
        if next_parent is not None and next_parent != directory_uid and next_parent not in by_uid:
            raise CustomException(status_code=404, detail=f"父目录不存在于当前知识库: {next_parent}", custom_code=40413)

    parent_map = {row.directory_uid: row.parent_directory_uid for row in existing_rows}
    parent_map[directory_uid] = next_parent
    _validate_directory_acyclic(parent_map)

    next_name = target.name
    if name is not None:
        cleaned = name.strip()
        if not cleaned:
            raise CustomException(status_code=400, detail="目录名称不能为空", custom_code=40001)
        next_name = cleaned

    next_tags = list(target.default_tags_json or []) if default_tags is None else [str(t).strip() for t in default_tags if str(t).strip()]
    next_order = int(target.sort_order) if sort_order is None else int(sort_order)

    before_state = {
        "directory_uid": target.directory_uid,
        "parent_directory_uid": target.parent_directory_uid,
        "name": target.name,
        "revision": int(target.revision),
    }

    stmt = (
        update(KbDirectory)
        .where(
            KbDirectory.tenant_id == tenant_id,
            KbDirectory.kb_id == kb_id,
            KbDirectory.directory_uid == directory_uid,
            KbDirectory.revision == expected_revision,
        )
        .values(
            name=next_name,
            parent_directory_uid=next_parent,
            default_tags_json=next_tags,
            sort_order=next_order,
            revision=KbDirectory.revision + 1,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(stmt))
    if (result.rowcount or 0) == 0:
        await db.rollback()
        raise CustomException(
            status_code=409,
            detail=f"目录节点 CAS 并发编辑冲突: directory_uid={directory_uid}, expected_revision={expected_revision}",
            custom_code=40913,
        )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="catalog",
        command="mutate_directory_tree_cas",
        actor=actor,
        resource_type="directory",
        resource_uid=directory_uid,
        before_state=before_state,
        after_state={
            "directory_uid": directory_uid,
            "parent_directory_uid": next_parent,
            "name": next_name,
            "revision": expected_revision + 1,
        },
        reason="编辑目录节点",
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()
    updated = (
        await db.execute(
            select(KbDirectory).where(
                KbDirectory.tenant_id == tenant_id,
                KbDirectory.kb_id == kb_id,
                KbDirectory.directory_uid == directory_uid,
            ),
        )
    ).scalar_one()
    await db.refresh(updated)
    return updated


async def save_kb_directories(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    directories: list[dict[str, Any]],
    expected_revision: int | None = None,
    actor: str = "console",
    trace_id: str | None = None,
) -> list[dict[str, Any]]:
    """全量保存知识库受控目录树至 PostgreSQL/SQLite（零对象存储 JSON 写入，带无环校验与可选 CAS 校验）。"""
    flat_nodes = _flatten_directory_tree(directories)
    parent_map: dict[str, str | None] = {}
    for node in flat_nodes:
        uid = node["directory_uid"]
        if uid in parent_map:
            raise CustomException(status_code=400, detail=f"目录树包含重复目录标识: {uid}", custom_code=40052)
        parent_map[uid] = node["parent_directory_uid"]

    for uid, parent_uid in parent_map.items():
        if parent_uid is not None and parent_uid not in parent_map:
            raise CustomException(status_code=400, detail=f"目录 {uid} 引用了不存在的父目录: {parent_uid}", custom_code=40052)

    _validate_directory_acyclic(parent_map)
    await _lock_kb_directory_scope(db, tenant_id=tenant_id, kb_id=kb_id)

    if expected_revision is not None:
        cas_stmt = (
            update(KbCatalog)
            .where(
                KbCatalog.tenant_id == tenant_id,
                KbCatalog.kb_id == kb_id,
                KbCatalog.revision == expected_revision,
            )
            .values(revision=KbCatalog.revision + 1)
            .execution_options(synchronize_session="fetch")
        )
        cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
        if (cas_result.rowcount or 0) == 0:
            await db.rollback()
            raise CustomException(
                status_code=409,
                detail=f"知识库目录树 CAS 保存冲突: kb_id={kb_id}, expected_revision={expected_revision}",
                custom_code=40913,
            )

    existing_rows = list(
        (
            await db.execute(
                select(KbDirectory).where(
                    KbDirectory.tenant_id == tenant_id,
                    KbDirectory.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    existing_revisions = {row.directory_uid: int(row.revision) for row in existing_rows}

    await db.execute(
        delete(KbDirectory).where(
            KbDirectory.tenant_id == tenant_id,
            KbDirectory.kb_id == kb_id,
        ),
    )
    for node in flat_nodes:
        uid = node["directory_uid"]
        next_rev = existing_revisions.get(uid, 0) + 1
        db.add(
            KbDirectory(
                tenant_id=tenant_id,
                kb_id=kb_id,
                directory_uid=uid,
                parent_directory_uid=node["parent_directory_uid"],
                name=node["name"],
                default_tags_json=node["default_tags"],
                sort_order=node["sort_order"],
                revision=next_rev,
                is_deleted=0,
                status=1,
            ),
        )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="catalog",
        command="mutate_directory_tree_cas",
        actor=actor,
        resource_type="directory_tree",
        resource_uid=kb_id,
        before_state={
            "directory_count": len(existing_rows),
        },
        after_state={
            "directory_count": len(flat_nodes),
        },
        reason="保存知识库目录树",
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()
    return await get_kb_directories(db, tenant_id=tenant_id, kb_id=kb_id)
