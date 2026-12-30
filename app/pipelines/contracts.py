# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : contracts.py
"""流水线跨步骤数据契约定义。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from app.core.enums import BBoxPrecision, ContentLayer, DocRelationType
from app.utils.html_table import TableGrid

_OUTLINE_SKELETON_KINDS = frozenset({"heading", "table", "figure", "chart", "formula", "seal"})


def _estimate_node_tokens(node: DOMNode) -> int:
    """估算单个 DOM 节点正文的 Token 数量。"""
    return max(0, (len(node.text) + 1) // 2) if node.text else 0


def _is_outline_skeleton_node(node: DOMNode) -> bool:
    """判断节点是否属于导航目录骨架（标题/表/图/公式/印章，或含子节点/资产引用）。"""
    return node.kind in _OUTLINE_SKELETON_KINDS or bool(node.children) or bool(node.asset_ref)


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
    vision_provider: str | None = None
    bbox_precision: str = ""


@dataclass
class MediaAsset:
    """文档内嵌图片/图表/公式的去重资产记录（按 SHA-256 哈希去重，供元素级视觉与 DocPack 落盘共用）。"""

    asset_id: str
    sha256: str
    mime_type: str
    image_bytes: bytes
    filename: str = ""
    width: int = 0
    height: int = 0
    in_furniture_layer: bool = False
    occurrence_count: int = 1
    native_chart_rows: list[list[str]] | None = None
    math_latex: str = ""
    is_vector_metafile: bool = False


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
    body_bbox: list[int] | None = None
    group_bbox: list[int] | None = None
    polygon: list[list[int]] | None = None
    precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT
    table_grid: TableGrid | None = None
    kv_header: dict[str, str] | None = None
    asset_ref: str | None = None
    style_name: str = ""
    font_size_pt: float | None = None
    is_bold: bool = False
    meta: dict[str, Any] = field(default_factory=dict)
    children: list[DOMNode] = field(default_factory=list)

    def to_tree_dict(self) -> dict[str, Any]:
        """将当前节点及子树序列化为可落盘的字典结构。"""
        payload: dict[str, Any] = {
            "node_id": self.node_id,
            "parent_id": self.parent_id,
            "kind": self.kind,
            "title": self.title,
            "text": self.text,
            "level": self.level,
            "layer": str(self.layer),
            "page_no": self.page_no,
            "bbox": list(self.body_bbox if self.body_bbox is not None else self.bbox),
            "precision": str(self.precision),
            "table_grid": self.table_grid.to_dict() if self.table_grid is not None else None,
            "kv_header": dict(self.kv_header) if self.kv_header is not None else None,
            "children": [child.to_tree_dict() for child in self.children],
        }
        if self.body_bbox is not None:
            payload["body_bbox"] = list(self.body_bbox)
        if self.group_bbox is not None:
            payload["group_bbox"] = list(self.group_bbox)
        if self.polygon is not None:
            payload["polygon"] = [list(pt) for pt in self.polygon]
        if self.asset_ref:
            payload["asset_ref"] = self.asset_ref
        if self.style_name:
            payload["style_name"] = self.style_name
        if self.font_size_pt is not None:
            payload["font_size_pt"] = float(self.font_size_pt)
        if self.is_bold:
            payload["is_bold"] = True
        if self.meta:
            payload["meta"] = dict(self.meta)
        return payload

    def to_slim_outline_dict(
        self,
        chunk_ranges: dict[str, tuple[int, int]] | None = None,
    ) -> dict[str, Any]:
        """将当前节点及子树序列化为不含正文、表格明细与纯正文叶子的轻量导航目录骨架。"""
        est_tokens = _estimate_node_tokens(self)
        slim_children: list[dict[str, Any]] = []
        for child in self.children:
            if _is_outline_skeleton_node(child):
                slim_children.append(child.to_slim_outline_dict(chunk_ranges))
            else:
                est_tokens += _estimate_node_tokens(child)
        payload: dict[str, Any] = {
            "node_id": self.node_id,
            "parent_id": self.parent_id,
            "kind": self.kind,
            "title": self.title,
            "level": self.level,
            "layer": str(self.layer),
            "page_no": self.page_no,
            "bbox": list(self.bbox),
            "precision": str(self.precision),
            "token_count": est_tokens,
            "children": slim_children,
        }
        if chunk_ranges and self.node_id in chunk_ranges:
            start_idx, end_idx = chunk_ranges[self.node_id]
            payload["chunk_start"] = start_idx
            payload["chunk_end"] = end_idx
        if self.asset_ref:
            payload["asset_ref"] = self.asset_ref
        return payload


def build_slim_outline_roots(
    root_nodes: Sequence[DOMNode],
    chunk_ranges: dict[str, tuple[int, int]] | None = None,
    *,
    doc_title: str = "",
) -> list[dict[str, Any]]:
    """构造瘦身后的顶层目录骨架列表；若整篇无标题/表格/图件则生成单个紧凑根摘要骨架。"""
    if not root_nodes:
        return []
    slim_roots: list[dict[str, Any]] = [node.to_slim_outline_dict(chunk_ranges) for node in root_nodes if _is_outline_skeleton_node(node)]
    if slim_roots:
        return slim_roots

    total_tokens = 0
    merged_range: tuple[int, int] | None = None
    for node in root_nodes:
        total_tokens += _estimate_node_tokens(node)
        if chunk_ranges and node.node_id in chunk_ranges:
            span = chunk_ranges[node.node_id]
            merged_range = span if merged_range is None else (min(merged_range[0], span[0]), max(merged_range[1], span[1]))

    first = root_nodes[0]
    summary: dict[str, Any] = {
        "node_id": first.node_id,
        "parent_id": None,
        "kind": "section",
        "title": doc_title or "正文",
        "level": 1,
        "layer": str(first.layer),
        "page_no": first.page_no,
        "bbox": list(first.bbox),
        "precision": str(first.precision),
        "token_count": total_tokens,
        "children": [],
    }
    if merged_range is not None:
        summary["chunk_start"] = merged_range[0]
        summary["chunk_end"] = merged_range[1]
    return [summary]


@dataclass(frozen=True)
class ExtractedRelation:
    """从文档正文中抽取的跨文档或跨条款关系边。"""

    rel_type: DocRelationType
    dst_std_key: str
    dst_year: int | None = None
    dst_clause: str | None = None
    src_node_id: str | None = None


@dataclass
class DocumentPage:
    """原始文档单页元数据（页面内容节点统一存放于 ``UnifiedDOM.root_nodes`` 中）。"""

    page_no: int
    raw_text: str = ""
    is_scan_page: bool = False
    has_red_seal: bool = False
    skew_angle: float = 0.0
    needs_deskew: bool = False
    visible_char_count: int = 0
    image_bytes: bytes | None = None
    image_mime_type: str = "image/png"
    probe: PageProbeReport | None = None
    vision_text: str | None = None
    vision_tables: list[list[list[str]]] = field(default_factory=list)
    vision_nodes: list[DOMNode] = field(default_factory=list)
    vision_precision: BBoxPrecision | None = None
    vision_provider: str | None = None
    vision_confidence: float | None = None
    vision_degraded: bool = False
    vision_cached: bool = False
    vision_skipped: bool = False
    width: int = 0
    height: int = 0
    vector_path_count: int = 0
    vector_oom_guard_triggered: bool = False
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass
class UnifiedDOM:
    """统一文档 IR 与解析归并后的统一文档结构对象（原始解码阶段为扁平 2D 节点 + 页元数据，归并后为树）。"""

    doc_title: str
    std_series_key: str | None
    std_year: int | None
    is_draft: bool
    root_nodes: list[DOMNode]
    relations: list[ExtractedRelation] = field(default_factory=list)
    tags: dict[str, list[str]] = field(default_factory=dict)
    page_probes: list[PageProbeReport] = field(default_factory=list)
    warnings: list[dict[str, Any]] = field(default_factory=list)
    outline: list[dict[str, Any]] = field(default_factory=list)
    total_tokens: int = 0
    schema_version: str = "document_ir/v1"
    source: SourceRef | None = None
    input_family: str = ""
    doc_format: str = ""
    pages: list[DocumentPage] = field(default_factory=list)
    media_count: int = 0
    has_signatures: bool = False
    is_encrypted: bool = False
    probed: bool = False
    vision_resolved: bool = False
    window_plans: list[dict[str, Any]] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    assets: dict[str, MediaAsset] = field(default_factory=dict)
    decoder_tool: str = ""
    decoder_version: str = ""
    signature_metadata: list[dict[str, Any]] = field(default_factory=list)

    @property
    def full_text(self) -> str:
        """派生全文纯文本视图（按页序拼接各页 ``raw_text``）。"""
        return "\n".join(page.raw_text for page in self.pages if page.raw_text)

    @property
    def page_count(self) -> int:
        """派生总页数。"""
        return len(self.pages)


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
    dense_vector: tuple[float, ...] | list[float] | None = None
    concept_uids: list[str] = field(default_factory=list)
    entity_uids: list[str] = field(default_factory=list)
    assertions: list[dict[str, Any]] = field(default_factory=list)


_INDEX_BUNDLE_KEYS = frozenset(
    {
        "dom",
        "chunks",
        "chunk_count",
        "total_tokens",
        "bundle_sha256",
        "schema_version",
        "write_prepared",
        "operator_metrics",
    }
)


@dataclass
class IndexBundle:
    """面向索引准备与落盘写入算子的标准打包契约。"""

    dom: UnifiedDOM
    chunks: list[ChunkRecord]
    chunk_count: int
    total_tokens: int
    bundle_sha256: str
    schema_version: str = "index_bundle/v1"
    write_prepared: bool = False
    operator_metrics: dict[str, Any] = field(default_factory=dict)

    def __getitem__(self, key: str) -> Any:
        """按字段名提供字典兼容访问。"""
        if key not in _INDEX_BUNDLE_KEYS:
            raise KeyError(key)
        return getattr(self, key)

    def get(self, key: str, default: Any = None) -> Any:
        """按字段名读取值，字段不存在时返回默认值。"""
        if key not in _INDEX_BUNDLE_KEYS:
            return default
        return getattr(self, key)

    def __contains__(self, key: object) -> bool:
        """判断给定键是否为索引包公开字段。"""
        return isinstance(key, str) and key in _INDEX_BUNDLE_KEYS


@dataclass
class QueryPlan:
    """在线检索查询解析与路由计划。"""

    raw_query: str
    expanded_terms: list[str]
    std_code: str | None = None
    clause_no: str | None = None
    year: int | None = None
    intent: str = "StandardHybrid"
    detected_tags: list[str] = field(default_factory=list)
    synonym_weights: dict[str, float] = field(default_factory=dict)
    query_vector: list[float] | None = None


@dataclass(frozen=True)
class DocVisibilitySnapshot:
    """文档当前可见性与生效版本只读快照（用于门控校验与证据打包）。"""

    doc_uid: str
    active_version: int
    active_build_uid: str | None
    lifecycle_status: str
    std_series_key: str | None = None
    std_year: int | None = None
    effective_date: str | None = None
    superseded_by: str | None = None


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
    applicability: dict[str, Any] | None = None
    concept_uids: list[str] = field(default_factory=list)


_EVIDENCE_SET_KEYS = frozenset(
    {
        "schema_version",
        "evidences",
        "citations",
        "facets",
        "hits",
        "total_evidence_tokens",
        "truncated_by_budget",
        "degraded",
        "degradation_reasons",
        "validation_summary",
    },
)


@dataclass
class EvidenceSet:
    """经过可见性、出处与预算校验的标准化检索证据集合契约。"""

    evidences: list[dict[str, Any]]
    citations: list[dict[str, Any]]
    facets: dict[str, int] = field(default_factory=dict)
    hits: list[RecallHit] = field(default_factory=list)
    total_evidence_tokens: int = 0
    truncated_by_budget: bool = False
    degraded: bool = False
    degradation_reasons: list[str] = field(default_factory=list)
    validation_summary: dict[str, Any] = field(default_factory=dict)
    schema_version: str = "evidence_set/v1"

    def _build_meta(self) -> dict[str, Any]:
        """构造旁路元数据字典，保持与双层引用协议字段一致。"""
        return {
            "citations": self.citations,
            "validation": self.validation_summary,
            "degraded": self.degraded,
            "degradation_reasons": list(self.degradation_reasons),
        }

    def __getitem__(self, key: str) -> Any:
        """按字段名提供字典兼容访问，支持 ``_meta`` 旁路视图。"""
        if key == "_meta":
            return self._build_meta()
        if key not in _EVIDENCE_SET_KEYS:
            raise KeyError(key)
        return getattr(self, key)

    def get(self, key: str, default: Any = None) -> Any:
        """按字段名读取值，字段不存在时返回默认值。"""
        if key == "_meta":
            return self._build_meta()
        if key not in _EVIDENCE_SET_KEYS:
            return default
        return getattr(self, key)

    def __contains__(self, key: object) -> bool:
        """判断给定键是否为证据集公开字段或 ``_meta``。"""
        return isinstance(key, str) and (key == "_meta" or key in _EVIDENCE_SET_KEYS)

    def to_dict(self) -> dict[str, Any]:
        """序列化为兼容下游协议的字典表示。"""
        return {
            "schema_version": self.schema_version,
            "evidences": list(self.evidences),
            "facets": dict(self.facets),
            "hits": list(self.hits),
            "total_evidence_tokens": self.total_evidence_tokens,
            "truncated_by_budget": self.truncated_by_budget,
            "degraded": self.degraded,
            "degradation_reasons": list(self.degradation_reasons),
            "_meta": {
                "citations": list(self.citations),
                "validation": dict(self.validation_summary),
                "degraded": self.degraded,
                "degradation_reasons": list(self.degradation_reasons),
            },
        }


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
