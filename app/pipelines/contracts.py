# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : contracts.py
"""流水线跨步骤数据契约定义。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from app.core.enums import BBoxPrecision, ContentLayer, DocRelationType


@dataclass(frozen=True)
class SourceRef:
    """原始上传文档的只读来源引用。"""

    filename: str
    mime_type: str
    sha256: str
    size_bytes: int
    raw_bytes: bytes
    object_key: str


@dataclass(frozen=True)
class PageProbeReport:
    """单页文字层探针与乱码质量报告。"""

    page_no: int
    visible_chars: int
    bad_char_ratio: float
    cjk_coverage: float
    is_garbled: bool
    needs_vision: bool
    has_red_seal: bool


@dataclass
class DOMNode:
    """统一文档结构树（Unified DOM）节点。"""

    node_id: str
    parent_id: str | None
    kind: str
    title: str
    text: str
    level: int = 0
    layer: ContentLayer = ContentLayer.BODY
    page_no: int = 1
    bbox: list[int] = field(default_factory=lambda: [0, 0, 1000, 1000])
    precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT
    table_rows: list[list[str]] | None = None
    kv_header: dict[str, str] | None = None
    children: list[DOMNode] = field(default_factory=list)

    def to_tree_dict(self) -> dict[str, Any]:
        """将当前节点及子树序列化为可落盘的字典结构。"""
        return {
            "node_id": self.node_id,
            "parent_id": self.parent_id,
            "kind": self.kind,
            "title": self.title,
            "text": self.text,
            "level": self.level,
            "layer": str(self.layer),
            "page_no": self.page_no,
            "bbox": list(self.bbox),
            "precision": str(self.precision),
            "table_rows": self.table_rows,
            "kv_header": dict(self.kv_header) if self.kv_header is not None else None,
            "children": [child.to_tree_dict() for child in self.children],
        }


@dataclass(frozen=True)
class ExtractedRelation:
    """从文档正文中抽取的跨文档或跨条款关系边。"""

    rel_type: DocRelationType
    dst_std_key: str
    dst_year: int | None = None
    dst_clause: str | None = None
    src_node_id: str | None = None


@dataclass
class UnifiedDOM:
    """解析归并后的统一文档结构对象。"""

    doc_title: str
    std_series_key: str | None
    std_year: int | None
    is_draft: bool
    root_nodes: list[DOMNode]
    relations: list[ExtractedRelation] = field(default_factory=list)
    tags: dict[str, list[str]] = field(default_factory=dict)
    page_probes: list[PageProbeReport] = field(default_factory=list)
    warnings: list[dict[str, Any]] = field(default_factory=list)
    total_tokens: int = 0


@dataclass(frozen=True)
class ChunkRecord:
    """可索引、可溯源的标准化检索块记录。"""

    chunk_uid: str
    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    build_uid: str
    chunk_index: int
    node_id: str
    parent_node_id: str | None
    doc_title: str
    heading_path: str
    chunk_text: str
    raw_text: str
    page_start: int
    std_code: str | None
    doc_year: int | None
    tag_facets: list[str]
    prov_boxes: list[dict[str, Any]]
    token_count: int
    token_vector: dict[str, float] = field(default_factory=dict)


@dataclass
class QueryPlan:
    """在线检索查询解析与路由计划。"""

    raw_query: str
    expanded_terms: list[str]
    legacy_phrase_pairs: list[tuple[str, str]] = field(default_factory=list)
    std_code: str | None = None
    clause_no: str | None = None
    year: int | None = None
    intent: str = "StandardHybrid"
    detected_tags: list[str] = field(default_factory=list)


@dataclass
class RecallHit:
    """单路召回、融合或精排后的候选命中记录。"""

    chunk: ChunkRecord
    score: float
    channel: str
    rank: int = 0
    protected: bool = False
    is_amendment: bool = False
    amendment_of_doc_uid: str | None = None
    is_ref_walk: bool = False
    channel_scores: dict[str, float] = field(default_factory=dict)


@dataclass
class PipelineStageTrace:
    """流水线单节点执行耗时与状态追踪记录。"""

    node_id: str
    op: str
    duration_ms: float
    status: str = "ok"
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """将阶段追踪对象转换为可序列化字典。"""
        return {
            "node_id": self.node_id,
            "op": self.op,
            "duration_ms": self.duration_ms,
            "status": self.status,
            "detail": dict(self.detail),
        }
