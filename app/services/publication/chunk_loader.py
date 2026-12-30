# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 12:30:00
# @Author  : yangyuexiong
# @File    : chunk_loader.py
"""基于 RustFS DocPack（chunks.json + manifest.json）的统一冷切块读取器（替代已退役的 kb_doc_chunks 表）。"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Sequence
from typing import Any

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.documents.docpack import (
    DocPackIndex,
    DocPackRangeReader,
    _extract_eocd_comment,
    _parse_index_pointer_comment,
)
from app.integrations.storage import RustFSClient
from app.models.document import KbDocBuild, KbDocument
from app.pipelines.contracts import ChunkRecord

_CHUNK_LOADER_CONCURRENCY = 16
_DOCPACK_SUFFIX_BYTES = 4096


async def _read_docpack_index_once(
    storage: RustFSClient,
    bucket: str,
    key: str,
    *,
    tail_bytes: int = _DOCPACK_SUFFIX_BYTES,
) -> DocPackIndex:
    """单次读取 DocPack 尾部索引；存储支持后缀 Range 时单次 ``bytes=-4096`` 完成，否则回退标准 ``read_index``。"""
    suffix_fn = getattr(storage, "get_object_suffix", None)
    if callable(suffix_fn):
        try:
            tail_buf, total_size = await suffix_fn(bucket, key, tail_bytes)
            if total_size > 0 and tail_buf:
                tail_start = max(0, total_size - len(tail_buf))
                comment = _extract_eocd_comment(tail_buf)
                index_offset, index_length, expected_sha16 = _parse_index_pointer_comment(comment)
                if index_offset + index_length > total_size:
                    raise ValueError(f"DocPack 索引区间 [{index_offset}, {index_offset + index_length}) 超出对象大小 {total_size}")
                if index_offset >= tail_start and index_offset + index_length <= tail_start + len(tail_buf):
                    rel_start = index_offset - tail_start
                    index_bytes = tail_buf[rel_start : rel_start + index_length]
                else:
                    index_bytes = await storage.get_object_range(
                        bucket,
                        key,
                        start=index_offset,
                        end=index_offset + index_length - 1,
                    )
                if len(index_bytes) != index_length:
                    raise ValueError(f"读取 DocPack 索引长度不匹配: 期望 {index_length}，实际 {len(index_bytes)}")
                actual_sha256 = hashlib.sha256(index_bytes).hexdigest()
                if actual_sha256[:16] != expected_sha16:
                    raise ValueError(f"DocPack 索引 SHA-256 校验失败: 期望前缀 {expected_sha16}，实际 {actual_sha256[:16]}")
                parsed = json.loads(index_bytes.decode("utf-8"))
                if not isinstance(parsed, dict):
                    raise ValueError("DocPack _index.json 顶层结构必须为 JSON 对象")
                return DocPackIndex.from_dict(
                    parsed,
                    index_data_offset=index_offset,
                    index_length=index_length,
                    index_sha256=actual_sha256,
                    total_size=total_size,
                )
        except FileNotFoundError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"DocPack 后缀 Range 读取失败，回退标准 read_index: key={key}, err={exc}")
    return await DocPackRangeReader.read_index(storage, bucket, key, tail_bytes=tail_bytes)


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
    """通过单次尾部索引读取与 HTTP Range 读取器从 RustFS DocPack 对象加载切块列表（及可选 manifest.json 校验）。"""
    docpack_index = await _read_docpack_index_once(storage, storage.bucket_docpack, docpack_object_key)
    manifest: dict[str, Any] | None = None
    if verify_manifest:
        manifest_bytes, chunks_bytes = await asyncio.gather(
            DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_object_key, "manifest.json", index=docpack_index),
            DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_object_key, "chunks.json", index=docpack_index),
        )
        parsed_manifest = json.loads(manifest_bytes.decode("utf-8"))
        if not isinstance(parsed_manifest, dict):
            raise ValueError(f"DocPack manifest.json 格式非法: build_uid={build_uid}")
        manifest_build_uid = str(parsed_manifest.get("build_uid") or "")
        expected_set = allowed_manifest_build_uids or {build_uid}
        if manifest_build_uid and manifest_build_uid not in expected_set:
            raise ValueError(f"DocPack manifest build_uid 不匹配: expected={build_uid}, actual={manifest_build_uid}")
        manifest = parsed_manifest
    else:
        chunks_bytes = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_object_key, "chunks.json", index=docpack_index)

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
    load_sem = asyncio.Semaphore(_CHUNK_LOADER_CONCURRENCY)

    async def _load_one(build: KbDocBuild) -> tuple[str, list[ChunkRecord]]:
        if not build.docpack_object_key:
            return build.build_uid, []
        override_tags = extract_manifest_tag_facets(build.manifest_json)
        async with load_sem:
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
                return build.build_uid, chunks
            except Exception:  # noqa: BLE001
                return build.build_uid, []

    loaded_pairs = await asyncio.gather(*(_load_one(build) for build in builds))
    return dict(loaded_pairs)


__all__ = [
    "chunk_record_from_docpack_entry",
    "extract_manifest_tag_facets",
    "load_build_chunks",
    "load_builds_chunks_map",
    "load_chunks_from_docpack_key",
]
