# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:27:00
# @Author  : yangyuexiong
# @File    : index_backend.py
"""内存多租户混合检索引擎（BM25 + 稀疏向量余弦 + 精确锚点池）。"""

import hashlib
import json
import math
import re
import struct
import threading
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

import numpy as np

from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit

_STD_CODE_TOKEN_PATTERN = re.compile(
    r"[A-Za-z]{2,8}(?:[/-][A-Za-z]{1,6})?\s*[-_]?\s*\d+(?:\.\d+)*(?:-\d{4})?",
)
_ASCII_TOKEN_PATTERN = re.compile(r"#?\d+(?:\.\d+)*[A-Za-z]*|[A-Za-z][A-Za-z0-9_./-]*")
_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")


def tokenize_text(text: str) -> list[str]:
    """对中英文混合文本执行分词，保留文档系列编号并切分中文单字/二元组。

    Args:
        text: 待分词文本。

    Returns:
        小写标准化词元列表。
    """
    tokens: list[str] = []
    for match in _STD_CODE_TOKEN_PATTERN.finditer(text):
        normalized = re.sub(r"\s+", "_", match.group(0).strip()).lower()
        tokens.append(normalized)
    tokens.extend(match.group(0).lower() for match in _ASCII_TOKEN_PATTERN.finditer(text))
    for match in _CJK_RUN_PATTERN.finditer(text):
        run = match.group(0)
        tokens.extend(run)
        if len(run) >= 2:
            tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
    return tokens


def compute_sparse_vector(text: str) -> dict[str, float]:
    """计算 L2 归一化的稀疏词频向量，用于离线语义召回与 DPP 相似度计算。

    Args:
        text: 待向量化文本。

    Returns:
        词元到归一化权重的稀疏向量字典。
    """
    counts: dict[str, float] = {}
    for token in tokenize_text(text):
        counts[token] = counts.get(token, 0.0) + 1.0
    if not counts:
        return {}
    norm = math.sqrt(sum(val * val for val in counts.values()))
    if norm <= 0.0:
        return {}
    return {token: round(val / norm, 6) for token, val in counts.items()}


def compute_local_dense_vector(text: str, dimensions: int = 1024) -> list[float]:
    """基于符号特征哈希计算确定性 L2 归一化稠密向量（用于离线或未配置模型网关兜底）。

    Args:
        text: 待向量化文本。
        dimensions: 目标稠密向量维度（默认 1024）。

    Returns:
        长度为 ``dimensions`` 的 L2 单位长度浮点向量（全空文本回退单位基向量以兼容 cosinesimil）。
    """
    dim = max(1, int(dimensions))
    vec = [0.0] * dim
    for token in tokenize_text(text):
        digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
        raw_int = int.from_bytes(digest, "big")
        bucket = raw_int % dim
        sign = 1.0 if ((raw_int >> 63) & 1) == 0 else -1.0
        vec[bucket] += sign

    norm = math.sqrt(sum(val * val for val in vec))
    if norm <= 0.0:
        vec[0] = 1.0
        return vec
    return [round(val / norm, 6) for val in vec]


def _cosine_similarity(vec_a: dict[str, float], vec_b: dict[str, float]) -> float:
    """计算两个已归一化稀疏向量的余弦相似度。"""
    if not vec_a or not vec_b:
        return 0.0
    if len(vec_a) > len(vec_b):
        vec_a, vec_b = vec_b, vec_a
    score = 0.0
    for token, weight in vec_a.items():
        other = vec_b.get(token)
        if other is not None:
            score += weight * other
    return score


def _sanitize_model_slug(model_name: str) -> str:
    """将模型标识规范化为安全的对象存储路径片段。"""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", (model_name or "default").strip()).strip("._-")
    return cleaned or "default"


def build_dense_vector_sidecar_key(build_uid: str, model_name: str) -> str:
    """构造单次文档构建对应的 float32 稠密向量旁路对象键。"""
    return f"embeddings/{_sanitize_model_slug(model_name)}/{build_uid}.f32.bin"


def pack_dense_vectors_payload(
    chunk_uids: Sequence[str],
    vectors: Sequence[Sequence[float]],
    *,
    model_name: str,
) -> bytes:
    """将切块稠密向量矩阵按 L2 归一化 float32 紧凑二进制格式打包，供对象存储持久化。

    格式：``[4B big-endian header_len][UTF-8 JSON header][little-endian float32 matrix]``。
    """
    if len(chunk_uids) != len(vectors):
        raise ValueError(f"chunk_uids({len(chunk_uids)}) 与 vectors({len(vectors)}) 长度不一致")
    if not chunk_uids:
        header = json.dumps({"version": 1, "model": model_name, "dim": 0, "chunk_uids": []}, ensure_ascii=False).encode("utf-8")
        return struct.pack(">I", len(header)) + header

    matrix = np.asarray(vectors, dtype="<f4")
    if matrix.ndim != 2 or matrix.shape[0] != len(chunk_uids) or matrix.shape[1] <= 0:
        raise ValueError("稠密向量矩阵维度非法")

    norms = np.linalg.norm(matrix, axis=1, keepdims=True)
    safe_norms = np.where(norms > 1e-12, norms, 1.0)
    normalized = (matrix / safe_norms).astype("<f4", copy=False)

    header_bytes = json.dumps(
        {
            "version": 1,
            "model": model_name,
            "dim": int(normalized.shape[1]),
            "chunk_uids": [str(uid) for uid in chunk_uids],
        },
        ensure_ascii=False,
    ).encode("utf-8")
    return struct.pack(">I", len(header_bytes)) + header_bytes + normalized.tobytes()


def unpack_dense_vectors_payload(payload: bytes) -> tuple[str, dict[str, tuple[float, ...]]]:
    """解包紧凑二进制 float32 稠密向量旁路数据为 ``(model_name, {chunk_uid: vec})``。"""
    if len(payload) < 4:
        return ("", {})
    (header_len,) = struct.unpack(">I", payload[:4])
    if header_len <= 0 or 4 + header_len > len(payload):
        return ("", {})
    try:
        header = json.loads(payload[4 : 4 + header_len].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return ("", {})
    if not isinstance(header, dict):
        return ("", {})
    chunk_uids = header.get("chunk_uids")
    dim = int(header.get("dim") or 0)
    model_name = str(header.get("model") or "")
    if not isinstance(chunk_uids, list) or not chunk_uids or dim <= 0:
        return (model_name, {})

    body = payload[4 + header_len :]
    expected_bytes = len(chunk_uids) * dim * 4
    if len(body) != expected_bytes:
        return (model_name, {})

    matrix = np.frombuffer(body, dtype="<f4").reshape((len(chunk_uids), dim))
    mapping: dict[str, tuple[float, ...]] = {str(uid): tuple(float(v) for v in matrix[idx].tolist()) for idx, uid in enumerate(chunk_uids)}
    return (model_name, mapping)


def _extract_dense_query_array(
    query_vector: Sequence[float] | None,
    query_plan: QueryPlan,
) -> np.ndarray | None:
    """优先从显式参数或查询计划提取归一化 float32 稠密查询向量。"""
    raw: Any = query_vector if query_vector is not None else query_plan.query_vector
    if not isinstance(raw, (list, tuple)) or not raw:
        return None
    if not all(isinstance(val, int | float) and not isinstance(val, bool) for val in raw):
        return None
    arr = np.asarray(raw, dtype=np.float32)
    norm = float(np.linalg.norm(arr))
    if norm <= 1e-12:
        return None
    return arr / norm


def _matches_tag_filters(chunk: ChunkRecord, tag_filters: list[str] | None) -> bool:
    """判断切块标签分面是否满足全部显式标签过滤条件（与 OpenSearch 与 PG 门控保持 AND 语义一致）。"""
    if not tag_filters:
        return True
    for expected in tag_filters:
        cleaned = expected.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            matched = any(facet == cleaned for facet in chunk.tag_facets)
        else:
            matched = any(facet == cleaned or facet.endswith(f":{cleaned}") for facet in chunk.tag_facets)
        if not matched:
            return False
    return True


def _resolve_allowed_build_uids(
    allowed_build_uids: set[str] | Sequence[str] | None,
    query_plan: QueryPlan,
) -> set[str] | None:
    """解析生效构建白名单集合，优先采用显式入参，其次回落至查询计划。"""
    raw = allowed_build_uids if allowed_build_uids is not None else query_plan.allowed_build_uids
    if raw is None:
        return None
    return {str(uid).strip() for uid in raw if str(uid).strip()}


def chunk_record_from_orm(row: Any) -> ChunkRecord:
    """将持久化的 ``KbDocChunk`` ORM 行还原为内存混合检索 ``ChunkRecord``。

    Args:
        row: 数据库 ``KbDocChunk`` ORM 实例或具有相同属性的对象。

    Returns:
        可用于 BM25、稀疏向量与锚点检索的不可变 ``ChunkRecord`` 对象。
    """
    raw_heading = getattr(row, "heading_path", None)
    heading_path = " > ".join(str(part).strip() for part in raw_heading if str(part).strip()) if isinstance(raw_heading, list) else str(raw_heading or "")

    raw_bbox = getattr(row, "bbox_json", None)
    prov_boxes: list[dict[str, Any]]
    if isinstance(raw_bbox, list):
        prov_boxes = [dict(item) for item in raw_bbox if isinstance(item, dict)]
    elif isinstance(raw_bbox, dict):
        prov_boxes = [dict(raw_bbox)]
    else:
        prov_boxes = []

    content_text = str(getattr(row, "content_text", "") or "")
    raw_text_val = getattr(row, "raw_text", None)
    raw_text = str(raw_text_val) if raw_text_val is not None else content_text

    raw_tags = getattr(row, "tags_json", None)
    tag_facets = [str(tag) for tag in raw_tags] if isinstance(raw_tags, list) else []

    raw_vec = getattr(row, "token_vector_json", None)
    token_vector = {str(key): float(val) for key, val in raw_vec.items()} if isinstance(raw_vec, dict) and raw_vec else compute_sparse_vector(content_text)

    parent_node = getattr(row, "parent_node_id", None)
    doc_series = getattr(row, "doc_series", None)
    doc_year = getattr(row, "doc_year", None)

    return ChunkRecord(
        chunk_uid=str(row.chunk_uid),
        tenant_id=str(row.tenant_id),
        kb_id=str(row.kb_id),
        doc_uid=str(row.doc_uid),
        doc_version=int(row.doc_version),
        build_uid=str(row.build_uid),
        chunk_index=int(row.chunk_index),
        node_id=str(row.node_id),
        parent_node_id=str(parent_node) if parent_node is not None else None,
        doc_title=str(row.doc_title),
        heading_path=heading_path,
        chunk_text=content_text,
        raw_text=raw_text,
        page_start=int(row.page_no),
        std_code=str(doc_series) if doc_series is not None else None,
        doc_year=int(doc_year) if doc_year is not None else None,
        tag_facets=tag_facets,
        prov_boxes=prov_boxes,
        token_count=int(row.token_count),
        token_vector=token_vector,
    )


class HybridChunkIndexStore:
    """按 ``(tenant_id, kb_id)`` 严格隔离的混合检索引擎存储。"""

    def __init__(self) -> None:
        """初始化线程安全的多租户索引存储结构。"""
        self._lock = threading.RLock()
        self._buckets: dict[tuple[str, str], dict[str, ChunkRecord]] = {}

    def upsert_build(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        build_uid: str,
        chunks: list[ChunkRecord],
    ) -> int:
        """按文档构建批次幂等写入或替换切块记录。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            doc_uid: 文档唯一标识。
            build_uid: 本次构建唯一标识。
            chunks: 待写入的切块列表。

        Returns:
            成功写入的切块数量。
        """
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.setdefault(bucket_key, {})
            stale_ids = [uid for uid, rec in bucket.items() if rec.doc_uid == doc_uid and rec.build_uid == build_uid]
            for uid in stale_ids:
                del bucket[uid]
            for chunk in chunks:
                bucket[chunk.chunk_uid] = chunk
            return len(chunks)

    def has_build(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        build_uid: str,
    ) -> bool:
        """检查指定文档构建是否已在当前内存索引中完成加载。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            doc_uid: 文档唯一标识。
            build_uid: 构建唯一标识。

        Returns:
            若内存桶中存在属于该构建的切块返回 ``True``，否则返回 ``False``。
        """
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.get(bucket_key)
            if not bucket:
                return False
            return any(rec.doc_uid == doc_uid and rec.build_uid == build_uid for rec in bucket.values())

    def hydrate_build_from_rows(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        build_uid: str,
        rows: Sequence[Any],
        dense_vectors: Mapping[str, Sequence[float]] | None = None,
    ) -> int:
        """从数据库 ``KbDocChunk`` ORM 行列表回填文档生效构建到内存索引，并可选挂载稠密向量。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            doc_uid: 文档唯一标识。
            build_uid: 目标生效构建唯一标识。
            rows: 数据库查询返回的 ``KbDocChunk`` ORM 对象序列。
            dense_vectors: 可选的 ``{chunk_uid: dense_vector}`` 稠密向量映射。

        Returns:
            成功回填的切块数量。
        """
        chunks = sorted((chunk_record_from_orm(row) for row in rows), key=lambda item: item.chunk_index)
        if dense_vectors:
            enriched: list[ChunkRecord] = []
            for chunk in chunks:
                vec = dense_vectors.get(chunk.chunk_uid)
                if vec:
                    enriched.append(replace(chunk, dense_vector=tuple(float(v) for v in vec)))
                else:
                    enriched.append(chunk)
            chunks = enriched
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.setdefault(bucket_key, {})
            stale_ids = [uid for uid, rec in bucket.items() if rec.doc_uid == doc_uid]
            for uid in stale_ids:
                del bucket[uid]
            for chunk in chunks:
                bucket[chunk.chunk_uid] = chunk
            return len(chunks)

    def has_dense_vectors(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        build_uid: str,
    ) -> bool:
        """判断指定文档构建在内存索引中是否已挂载稠密浮点向量。"""
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.get(bucket_key)
            if not bucket:
                return False
            return any(
                rec.doc_uid == doc_uid and rec.build_uid == build_uid and rec.dense_vector is not None and len(rec.dense_vector) > 0 for rec in bucket.values()
            )

    def attach_dense_vectors(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        build_uid: str,
        dense_vectors: Mapping[str, Sequence[float]],
    ) -> int:
        """向内存中已加载的文档构建增量挂载稠密向量。"""
        if not dense_vectors:
            return 0
        bucket_key = (tenant_id, kb_id)
        updated = 0
        with self._lock:
            bucket = self._buckets.get(bucket_key)
            if not bucket:
                return 0
            for uid, rec in list(bucket.items()):
                if rec.doc_uid != doc_uid or rec.build_uid != build_uid:
                    continue
                vec = dense_vectors.get(uid)
                if vec:
                    bucket[uid] = replace(rec, dense_vector=tuple(float(v) for v in vec))
                    updated += 1
        return updated

    def delete_document_builds(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        keep_build_uid: str | None = None,
    ) -> int:
        """删除指定文档的全部构建或保留生效构建后清理历史残余块。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            doc_uid: 文档唯一标识。
            keep_build_uid: 可选保留的生效构建 ID；为 ``None`` 时删除该文档全部块。

        Returns:
            实际删除的切块数量。
        """
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.get(bucket_key)
            if not bucket:
                return 0
            to_delete = [uid for uid, rec in bucket.items() if rec.doc_uid == doc_uid and (keep_build_uid is None or rec.build_uid != keep_build_uid)]
            for uid in to_delete:
                del bucket[uid]
            return len(to_delete)

    def list_doc_chunks(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        build_uid: str | None = None,
    ) -> list[ChunkRecord]:
        """按块序号升序列出指定文档的切块。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            doc_uid: 文档唯一标识。
            build_uid: 可选构建 ID 过滤。

        Returns:
            按 ``chunk_index`` 升序排列的切块列表。
        """
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.get(bucket_key, {})
            matched = [rec for rec in bucket.values() if rec.doc_uid == doc_uid and (build_uid is None or rec.build_uid == build_uid)]
        return sorted(matched, key=lambda item: item.chunk_index)

    def get_doc_chunks_by_node(
        self,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        node_id: str,
        build_uid: str | None = None,
    ) -> list[ChunkRecord]:
        """按文档与 DOM 节点标识查询对应切块。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            doc_uid: 文档唯一标识。
            node_id: 目标 DOM 节点 ID。
            build_uid: 可选构建 ID 过滤。

        Returns:
            按 ``chunk_index`` 升序排列的节点切块列表。
        """
        bucket_key = (tenant_id, kb_id)
        with self._lock:
            bucket = self._buckets.get(bucket_key, {})
            matched = [
                rec for rec in bucket.values() if rec.doc_uid == doc_uid and rec.node_id == node_id and (build_uid is None or rec.build_uid == build_uid)
            ]
        return sorted(matched, key=lambda item: item.chunk_index)

    def search_bm25(
        self,
        tenant_id: str,
        kb_id: str,
        query_plan: QueryPlan,
        limit: int = 60,
        tag_filters: list[str] | None = None,
        allowed_build_uids: set[str] | Sequence[str] | None = None,
    ) -> list[RecallHit]:
        """执行多字段加权 Okapi BM25 词法召回（支持生效构建下推、同义词权重与短语提权）。

        字段权重与 OpenSearch 保持严格对等：``doc_title=3.0``、``heading_path=2.0``、``chunk_text=1.0``。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            query_plan: 查询解析计划。
            limit: 返回候选上限。
            tag_filters: 可选标签过滤条件。
            allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。

        Returns:
            按相关性降序排列的 BM25 命中列表。
        """
        if limit <= 0:
            return []
        allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
        if allowed_set is not None and not allowed_set:
            return []

        bucket_key = (tenant_id, kb_id)
        with self._lock:
            candidates = [
                rec
                for rec in self._buckets.get(bucket_key, {}).values()
                if (allowed_set is None or rec.build_uid in allowed_set) and _matches_tag_filters(rec, tag_filters)
            ]
        if not candidates:
            return []

        base_terms = tokenize_text(query_plan.raw_query)
        term_weights: dict[str, float] = {}
        for token in base_terms:
            term_weights[token] = max(term_weights.get(token, 0.0), 1.0)
        for term in query_plan.expanded_terms:
            syn_weight = float(query_plan.synonym_weights.get(term, 0.75))
            for token in tokenize_text(term):
                term_weights[token] = max(term_weights.get(token, 0.0), syn_weight)
        if not term_weights:
            return []

        doc_tokens_list: list[tuple[ChunkRecord, list[str], list[str], list[str]]] = []
        doc_freq: dict[str, int] = {}
        total_len = 0

        for chunk in candidates:
            title_toks = tokenize_text(chunk.doc_title)
            heading_toks = tokenize_text(chunk.heading_path)
            body_toks = tokenize_text(chunk.chunk_text)
            doc_tokens_list.append((chunk, title_toks, heading_toks, body_toks))
            total_len += max(len(body_toks), 1)
            unique_terms = set(title_toks) | set(heading_toks) | set(body_toks)
            for tok in unique_terms:
                if tok in term_weights:
                    doc_freq[tok] = doc_freq.get(tok, 0) + 1

        num_docs = len(doc_tokens_list)
        avg_dl = total_len / max(num_docs, 1)
        k1 = 1.5
        b = 0.75
        raw_phrase = query_plan.raw_query.strip().lower()

        scored: list[tuple[float, ChunkRecord]] = []
        for chunk, title_toks, heading_toks, body_toks in doc_tokens_list:
            tf_weighted: dict[str, float] = {}
            for tok in title_toks:
                tf_weighted[tok] = tf_weighted.get(tok, 0.0) + 3.0
            for tok in heading_toks:
                tf_weighted[tok] = tf_weighted.get(tok, 0.0) + 2.0
            for tok in body_toks:
                tf_weighted[tok] = tf_weighted.get(tok, 0.0) + 1.0

            doc_len = max(len(body_toks), 1)
            score = 0.0
            for tok, q_weight in term_weights.items():
                tf = tf_weighted.get(tok, 0.0)
                if tf <= 0.0:
                    continue
                df = doc_freq.get(tok, 0)
                idf = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))
                denom = tf + k1 * (1.0 - b + b * (doc_len / max(avg_dl, 1.0)))
                score += q_weight * idf * (tf * (k1 + 1.0) / denom)

            if len(raw_phrase) >= 2:
                if raw_phrase in chunk.doc_title.lower():
                    score += 1.5
                if raw_phrase in chunk.heading_path.lower():
                    score += 1.0
                if raw_phrase in chunk.chunk_text.lower():
                    score += 0.6

            if query_plan.legacy_phrase_pairs:
                lower_text = chunk.chunk_text.lower()
                for part_a, part_b in query_plan.legacy_phrase_pairs:
                    if part_a.lower() in lower_text and part_b.lower() in lower_text:
                        score += 1.6

            if score > 0.0:
                scored.append((score, chunk))

        scored.sort(key=lambda item: (-item[0], item[1].chunk_uid))
        return [
            RecallHit(
                chunk=chunk,
                score=round(score, 6),
                channel="bm25",
                rank=idx,
                channel_scores={
                    "bm25": round(score, 6),
                },
            )
            for idx, (score, chunk) in enumerate(scored[:limit], start=1)
        ]

    def search_dense(
        self,
        tenant_id: str,
        kb_id: str,
        query_plan: QueryPlan,
        limit: int = 60,
        tag_filters: list[str] | None = None,
        allowed_build_uids: set[str] | Sequence[str] | None = None,
        query_vector: Sequence[float] | None = None,
    ) -> list[RecallHit]:
        """执行语义向量召回：存在真实稠密浮点向量时采用 L2 归一化余弦矩阵检索，否则平滑回退稀疏词频余弦。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            query_plan: 查询解析计划。
            limit: 返回候选上限。
            tag_filters: 可选标签过滤条件。
            allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。
            query_vector: 可选在线稠密查询向量（如 ``bge-m3`` 输出）。

        Returns:
            按余弦相似度降序排列的语义命中列表。
        """
        if limit <= 0:
            return []
        allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
        if allowed_set is not None and not allowed_set:
            return []

        bucket_key = (tenant_id, kb_id)
        with self._lock:
            candidates = [
                rec
                for rec in self._buckets.get(bucket_key, {}).values()
                if (allowed_set is None or rec.build_uid in allowed_set) and _matches_tag_filters(rec, tag_filters)
            ]
        if not candidates:
            return []

        dense_q = _extract_dense_query_array(query_vector, query_plan)
        if dense_q is not None:
            q_dim = int(dense_q.shape[0])
            dense_chunks = [c for c in candidates if c.dense_vector is not None and len(c.dense_vector) == q_dim]
            if dense_chunks:
                matrix = np.asarray([c.dense_vector for c in dense_chunks], dtype=np.float32)
                norms = np.linalg.norm(matrix, axis=1)
                safe_norms = np.where(norms > 1e-12, norms, 1.0)
                sims = (matrix @ dense_q) / safe_norms
                scored_dense: list[tuple[float, ChunkRecord]] = [
                    (float(sim), chunk) for sim, chunk in zip(sims.tolist(), dense_chunks, strict=True) if float(sim) > 0.0
                ]
                scored_dense.sort(key=lambda item: (-item[0], item[1].chunk_uid))
                return [
                    RecallHit(
                        chunk=chunk,
                        score=round(score, 6),
                        channel="dense",
                        rank=idx,
                        channel_scores={
                            "dense": round(score, 6),
                        },
                    )
                    for idx, (score, chunk) in enumerate(scored_dense[:limit], start=1)
                ]

        if isinstance(query_plan.query_vector, dict) and query_plan.query_vector:
            query_vec = {str(k): float(v) for k, v in query_plan.query_vector.items()}
        else:
            query_text = " ".join([query_plan.raw_query, *query_plan.expanded_terms]).strip()
            query_vec = compute_sparse_vector(query_text)
        if not query_vec:
            return []

        scored: list[tuple[float, ChunkRecord]] = []
        for chunk in candidates:
            chunk_vec = chunk.token_vector if chunk.token_vector else compute_sparse_vector(chunk.chunk_text)
            sim = _cosine_similarity(query_vec, chunk_vec)
            if sim > 0.0:
                scored.append((sim, chunk))

        scored.sort(key=lambda item: (-item[0], item[1].chunk_uid))
        return [
            RecallHit(
                chunk=chunk,
                score=round(score, 6),
                channel="dense",
                rank=idx,
                channel_scores={
                    "dense": round(score, 6),
                },
            )
            for idx, (score, chunk) in enumerate(scored[:limit], start=1)
        ]

    def search_anchor(
        self,
        tenant_id: str,
        kb_id: str,
        query_plan: QueryPlan,
        limit: int = 20,
        tag_filters: list[str] | None = None,
        allowed_build_uids: set[str] | Sequence[str] | None = None,
    ) -> list[RecallHit]:
        """执行精确文号与条款号锚点召回，为精确命中块打上 ``protected=True`` 保送标记。

        Args:
            tenant_id: 租户 ID。
            kb_id: 知识库 ID。
            query_plan: 查询解析计划。
            limit: 返回候选上限。
            tag_filters: 可选标签过滤条件。
            allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。

        Returns:
            精确锚点命中列表。
        """
        if (query_plan.std_code is None and query_plan.clause_no is None) or limit <= 0:
            return []
        allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
        if allowed_set is not None and not allowed_set:
            return []

        bucket_key = (tenant_id, kb_id)
        with self._lock:
            candidates = [
                rec
                for rec in self._buckets.get(bucket_key, {}).values()
                if (allowed_set is None or rec.build_uid in allowed_set) and _matches_tag_filters(rec, tag_filters)
            ]
        if not candidates:
            return []

        target_std = query_plan.std_code.upper() if query_plan.std_code else None
        target_clause = query_plan.clause_no

        scored: list[tuple[float, bool, ChunkRecord]] = []
        for chunk in candidates:
            std_matched = False
            if target_std is not None and chunk.std_code is not None:
                std_matched = chunk.std_code.upper() == target_std
            elif target_std is not None:
                compact_std = target_std.replace("_", " ")
                std_matched = target_std in chunk.chunk_text.upper() or compact_std in chunk.chunk_text.upper()

            clause_matched = False
            if target_clause is not None:
                clause_matched = target_clause in chunk.heading_path or f"第{target_clause}条" in chunk.chunk_text or target_clause in chunk.chunk_text

            year_matched = query_plan.year is not None and chunk.doc_year == query_plan.year

            if target_std is not None and target_clause is not None:
                if std_matched and clause_matched:
                    score = 1.0 if year_matched or query_plan.year is None else 0.92
                    scored.append((score, True, chunk))
                elif std_matched:
                    scored.append((0.75, False, chunk))
            elif target_std is not None and std_matched:
                score = 0.95 if year_matched or query_plan.year is None else 0.85
                scored.append((score, True, chunk))
            elif target_clause is not None and clause_matched:
                scored.append((0.88, True, chunk))

        scored.sort(key=lambda item: (-item[0], item[2].chunk_uid))
        return [
            RecallHit(
                chunk=chunk,
                score=round(score, 6),
                channel="anchor",
                rank=idx,
                protected=is_protected,
                channel_scores={
                    "anchor": round(score, 6),
                },
            )
            for idx, (score, is_protected, chunk) in enumerate(scored[:limit], start=1)
        ]

    def reset(self) -> None:
        """清空全部内存索引数据（用于测试隔离）。"""
        with self._lock:
            self._buckets.clear()


chunk_index_store = HybridChunkIndexStore()

__all__ = [
    "HybridChunkIndexStore",
    "build_dense_vector_sidecar_key",
    "chunk_index_store",
    "chunk_record_from_orm",
    "compute_local_dense_vector",
    "compute_sparse_vector",
    "pack_dense_vectors_payload",
    "tokenize_text",
    "unpack_dense_vectors_payload",
]
