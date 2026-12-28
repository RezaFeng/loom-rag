# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 12:30:00
# @Author  : yangyuexiong
# @File    : chunk_loader.py
"""基于 RustFS DocPack（chunks.json + manifest.json）的统一冷切块读取器（替代已退役的 kb_doc_chunks 表）。"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.documents.docpack import DocPackRangeReader
from app.integrations.storage import RustFSClient
from app.models.document import KbDocBuild, KbDocument
from app.pipelines.contracts import ChunkRecord


def extract_manifest_tag_facets(manifest_json: dict[str, Any] | None) -> list[str] | None:
    """从 KbDocBuild.manifest_json 提取动态标签覆盖值（仅当显式存在 normalized_facets 时覆盖）。"""
    if not isinstance(manifest_json, dict):
        return None
    raw = manifest_json.get("normalized_facets")
    if not isinstance(raw, list):
        return None
    return [str(item).strip() for item in raw if str(item).strip()]


def chunk_record_from_docpack_entry(
    entry: dict[str, Any],
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    fallback_doc_title: str = "",
    override_tag_facets: list[str] | None = None,
) -> ChunkRecord:
    """将 DocPack chunks.json 单条记录反序列化为标准 ChunkRecord。"""
    chunk_text = str(entry.get("chunk_text") or "")
    raw_text = str(entry.get("raw_text") or chunk_text)
    doc_title = str(entry.get("doc_title") or fallback_doc_title)
    heading_path = str(entry.get("heading_path") or "")
    if override_tag_facets is not None:
        tag_facets = list(override_tag_facets)
    else:
        raw_tags = entry.get("tag_facets")
        tag_facets = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else []
    raw_boxes = entry.get("prov_boxes")
    prov_boxes = [dict(b) for b in raw_boxes if isinstance(b, dict)] if isinstance(raw_boxes, list) else []
    doc_year_raw = entry.get("doc_year")
    doc_year = int(doc_year_raw) if isinstance(doc_year_raw, int) and not isinstance(doc_year_raw, bool) else None
    raw_concepts = entry.get("concept_uids")
    concept_uids = [str(c) for c in raw_concepts] if isinstance(raw_concepts, list) else []
    raw_entities = entry.get("entity_uids")
    entity_uids = [str(e) for e in raw_entities] if isinstance(raw_entities, list) else []
    raw_assertions = entry.get("assertions")
    assertions = [dict(a) for a in raw_assertions if isinstance(a, dict)] if isinstance(raw_assertions, list) else []

    return ChunkRecord(
        chunk_uid=str(entry["chunk_uid"]),
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        chunk_index=int(entry.get("chunk_index") or 0),
        node_id=str(entry.get("node_id") or ""),
        parent_node_id=str(entry["parent_node_id"]) if entry.get("parent_node_id") is not None else None,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=raw_text,
        page_start=int(entry.get("page_start") or 1),
        std_code=str(entry["std_code"]) if entry.get("std_code") is not None else None,
        doc_year=doc_year,
        tag_facets=tag_facets,
        prov_boxes=prov_boxes,
        token_count=int(entry.get("token_count") or 0),
        concept_uids=concept_uids,
        entity_uids=entity_uids,
        assertions=assertions,
    )


async def load_chunks_from_docpack_key(
    storage: RustFSClient,
    *,
    docpack_object_key: str,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    fallback_doc_title: str = "",
    override_tag_facets: list[str] | None = None,
    verify_manifest: bool = False,
    allowed_manifest_build_uids: set[str] | None = None,
) -> tuple[dict[str, Any] | None, list[ChunkRecord]]:
    """通过 HTTP Range 读取器从 RustFS DocPack 对象加载切块列表（及可选 manifest.json 校验）。"""
    manifest: dict[str, Any] | None = None
    if verify_manifest:
        manifest_bytes = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_object_key, "manifest.json")
        parsed_manifest = json.loads(manifest_bytes.decode("utf-8"))
        if not isinstance(parsed_manifest, dict):
            raise ValueError(f"DocPack manifest.json 格式非法: build_uid={build_uid}")
        manifest_build_uid = str(parsed_manifest.get("build_uid") or "")
        expected_set = allowed_manifest_build_uids or {build_uid}
        if manifest_build_uid and manifest_build_uid not in expected_set:
            raise ValueError(f"DocPack manifest build_uid 不匹配: expected={build_uid}, actual={manifest_build_uid}")
        manifest = parsed_manifest

    chunks_bytes = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_object_key, "chunks.json")
    raw_chunks = json.loads(chunks_bytes.decode("utf-8"))
    if not isinstance(raw_chunks, list):
        raise ValueError(f"DocPack chunks.json 格式非法: build_uid={build_uid}")

    chunks = [
        chunk_record_from_docpack_entry(
            item,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            fallback_doc_title=fallback_doc_title,
            override_tag_facets=override_tag_facets,
        )
        for item in raw_chunks
        if isinstance(item, dict) and item.get("chunk_uid")
    ]
    chunks.sort(key=lambda item: item.chunk_index)
    return (manifest, chunks)


async def load_build_chunks(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    doc_uid: str | None = None,
    storage: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    max_chunks: int = 0,
    page_no: int | None = None,
) -> list[ChunkRecord]:
    """按 build_uid 从 PG 查询 DocPack 键与动态标签覆盖并经 RustFS Range 读取冷切块。"""
    stmt = select(KbDocBuild).where(
        KbDocBuild.tenant_id == tenant_id,
        KbDocBuild.kb_id == kb_id,
        KbDocBuild.build_uid == build_uid,
    )
    if doc_uid is not None:
        stmt = stmt.where(KbDocBuild.doc_uid == doc_uid)
    build = (await db.execute(stmt)).scalar_one_or_none()
    if build is None or not build.docpack_object_key:
        return []

    doc_title = (
        await db.execute(
            select(KbDocument.title).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == build.doc_uid,
            ),
        )
    ).scalar_one_or_none() or ""

    client = storage or RustFSClient.from_settings(settings or get_config())
    override_tags = extract_manifest_tag_facets(build.manifest_json)
    try:
        _, chunks = await load_chunks_from_docpack_key(
            client,
            docpack_object_key=build.docpack_object_key,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=build.doc_uid,
            doc_version=int(build.doc_version),
            build_uid=build.build_uid,
            fallback_doc_title=str(doc_title),
            override_tag_facets=override_tags,
        )
    except Exception:  # noqa: BLE001
        return []

    if page_no is not None:
        chunks = [chunk for chunk in chunks if chunk.page_start == page_no]
    if max_chunks > 0:
        chunks = chunks[:max_chunks]
    return chunks


async def load_builds_chunks_map(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uids: Sequence[str],
    storage: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, list[ChunkRecord]]:
    """批量加载多个 build_uid 对应的冷切块列表（按 build_uid 索引）。"""
    unique_uids = sorted({str(uid).strip() for uid in build_uids if str(uid).strip()})
    if not unique_uids:
        return {}

    builds = list(
        (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.build_uid.in_(unique_uids),
                ),
            )
        )
        .scalars()
        .all(),
    )
    if not builds:
        return {}

    doc_uids = sorted({build.doc_uid for build in builds})
    title_rows = (
        await db.execute(
            select(KbDocument.doc_uid, KbDocument.title).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid.in_(doc_uids),
            ),
        )
    ).all()
    title_map = {str(d_uid): str(title or "") for d_uid, title in title_rows}

    client = storage or RustFSClient.from_settings(settings or get_config())
    result: dict[str, list[ChunkRecord]] = {}
    for build in builds:
        if not build.docpack_object_key:
            result[build.build_uid] = []
            continue
        override_tags = extract_manifest_tag_facets(build.manifest_json)
        try:
            _, chunks = await load_chunks_from_docpack_key(
                client,
                docpack_object_key=build.docpack_object_key,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=build.doc_uid,
                doc_version=int(build.doc_version),
                build_uid=build.build_uid,
                fallback_doc_title=title_map.get(build.doc_uid, ""),
                override_tag_facets=override_tags,
            )
            result[build.build_uid] = chunks
        except Exception:  # noqa: BLE001
            result[build.build_uid] = []
    return result


__all__ = [
    "chunk_record_from_docpack_entry",
    "extract_manifest_tag_facets",
    "load_build_chunks",
    "load_builds_chunks_map",
    "load_chunks_from_docpack_key",
]
