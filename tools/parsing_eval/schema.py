# -*- coding: utf-8 -*-
"""文档解析评测中立数据契约（零业务依赖，仅使用标准库）。"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class EvalHeadingNode:
    """中立目录树节点。"""

    level: int
    title: str
    page_no: int = 1
    node_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> EvalHeadingNode:
        """从字典反序列化目录节点。"""
        return cls(
            level=max(1, int(payload.get("level", 1))),
            title=str(payload.get("title") or "").strip(),
            page_no=max(1, int(payload.get("page_no", 1))),
            node_id=str(payload.get("node_id") or ""),
        )


@dataclass(frozen=True, slots=True)
class EvalTableBlock:
    """中立 HTML 表格块。"""

    html: str
    page_no: int = 1
    title: str = ""
    rows: int = 0
    cols: int = 0

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> EvalTableBlock:
        """从字典反序列化表格块。"""
        return cls(
            html=str(payload.get("html") or ""),
            page_no=max(1, int(payload.get("page_no", 1))),
            title=str(payload.get("title") or ""),
            rows=max(0, int(payload.get("rows", 0))),
            cols=max(0, int(payload.get("cols", 0))),
        )


@dataclass(frozen=True, slots=True)
class EvalLayoutBox:
    """中立 2D 版面元素坐标框（归一化至 [0, 1000] 坐标系）。"""

    kind: str
    bbox: tuple[int, int, int, int]
    page_no: int
    order: int
    text: str = ""
    precision: str = "exact_element"

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return {
            "kind": self.kind,
            "bbox": list(self.bbox),
            "page_no": self.page_no,
            "order": self.order,
            "text": self.text,
            "precision": self.precision,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> EvalLayoutBox:
        """从字典反序列化版面坐标框。"""
        raw_box = payload.get("bbox")
        if isinstance(raw_box, (list, tuple)) and len(raw_box) == 4:
            box = (int(raw_box[0]), int(raw_box[1]), int(raw_box[2]), int(raw_box[3]))
        else:
            box = (0, 0, 1000, 1000)
        return cls(
            kind=str(payload.get("kind") or "paragraph"),
            bbox=box,
            page_no=max(1, int(payload.get("page_no", 1))),
            order=int(payload.get("order", 0)),
            text=str(payload.get("text") or ""),
            precision=str(payload.get("precision") or "exact_element"),
        )


@dataclass(frozen=True, slots=True)
class EvalChunkItem:
    """中立检索切块条目。"""

    index: int
    text: str
    raw_text: str
    heading_path: str
    page_start: int
    token_count: int
    bbox: tuple[int, int, int, int]
    precision: str

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return {
            "index": self.index,
            "text": self.text,
            "raw_text": self.raw_text,
            "heading_path": self.heading_path,
            "page_start": self.page_start,
            "token_count": self.token_count,
            "bbox": list(self.bbox),
            "precision": self.precision,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> EvalChunkItem:
        """从字典反序列化切块条目。"""
        raw_box = payload.get("bbox")
        if isinstance(raw_box, (list, tuple)) and len(raw_box) == 4:
            box = (int(raw_box[0]), int(raw_box[1]), int(raw_box[2]), int(raw_box[3]))
        else:
            box = (0, 0, 1000, 1000)
        return cls(
            index=int(payload.get("index", 0)),
            text=str(payload.get("text") or ""),
            raw_text=str(payload.get("raw_text") or ""),
            heading_path=str(payload.get("heading_path") or ""),
            page_start=max(1, int(payload.get("page_start", 1))),
            token_count=max(0, int(payload.get("token_count", 0))),
            bbox=box,
            precision=str(payload.get("precision") or "page_anchor"),
        )


@dataclass(slots=True)
class CanonicalParseOutput:
    """解析器适配器统一输出的中立文档解析结果。"""

    doc_id: str
    filename: str
    detected_format: str
    page_count: int
    full_text: str
    outline: list[EvalHeadingNode] = field(default_factory=list)
    tables: list[EvalTableBlock] = field(default_factory=list)
    boxes: list[EvalLayoutBox] = field(default_factory=list)
    chunks: list[EvalChunkItem] = field(default_factory=list)
    stage_timings_ms: dict[str, float] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return {
            "doc_id": self.doc_id,
            "filename": self.filename,
            "detected_format": self.detected_format,
            "page_count": self.page_count,
            "full_text": self.full_text,
            "outline": [node.to_dict() for node in self.outline],
            "tables": [tbl.to_dict() for tbl in self.tables],
            "boxes": [box.to_dict() for box in self.boxes],
            "chunks": [chk.to_dict() for chk in self.chunks],
            "stage_timings_ms": dict(self.stage_timings_ms),
            "warnings": list(self.warnings),
            "meta": dict(self.meta),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CanonicalParseOutput:
        """从字典反序列化标准解析输出。"""
        return cls(
            doc_id=str(payload.get("doc_id") or ""),
            filename=str(payload.get("filename") or ""),
            detected_format=str(payload.get("detected_format") or "unknown"),
            page_count=max(0, int(payload.get("page_count", 0))),
            full_text=str(payload.get("full_text") or ""),
            outline=[EvalHeadingNode.from_dict(item) for item in payload.get("outline") or []],
            tables=[EvalTableBlock.from_dict(item) for item in payload.get("tables") or []],
            boxes=[EvalLayoutBox.from_dict(item) for item in payload.get("boxes") or []],
            chunks=[EvalChunkItem.from_dict(item) for item in payload.get("chunks") or []],
            stage_timings_ms={str(k): float(v) for k, v in (payload.get("stage_timings_ms") or {}).items()},
            warnings=[str(w) for w in payload.get("warnings") or []],
            meta=dict(payload.get("meta") or {}),
        )


@dataclass(slots=True)
class GroundTruthSpec:
    """单文档评测真值规格（同时支持学术全量真值与探针式真值）。"""

    doc_id: str
    source_path: str
    dataset: str
    filename: str = ""
    expected_text: str | None = None
    expected_outline: list[EvalHeadingNode] | None = None
    expected_tables_html: list[str] | None = None
    must_contain_probes: list[str] = field(default_factory=list)
    atomic_chunk_probes: list[str] = field(default_factory=list)
    must_not_contain: list[str] = field(default_factory=list)
    expect_exact_bbox: bool = False
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return {
            "doc_id": self.doc_id,
            "source_path": self.source_path,
            "dataset": self.dataset,
            "filename": self.filename,
            "expected_text": self.expected_text,
            "expected_outline": [n.to_dict() for n in self.expected_outline] if self.expected_outline is not None else None,
            "expected_tables_html": list(self.expected_tables_html) if self.expected_tables_html is not None else None,
            "must_contain_probes": list(self.must_contain_probes),
            "atomic_chunk_probes": list(self.atomic_chunk_probes),
            "must_not_contain": list(self.must_not_contain),
            "expect_exact_bbox": self.expect_exact_bbox,
            "meta": dict(self.meta),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> GroundTruthSpec:
        """从字典反序列化真值规格。"""
        raw_outline = payload.get("expected_outline")
        expected_outline = [EvalHeadingNode.from_dict(item) for item in raw_outline] if isinstance(raw_outline, list) else None
        raw_tables = payload.get("expected_tables_html")
        expected_tables = [str(item) for item in raw_tables] if isinstance(raw_tables, list) else None
        raw_text = payload.get("expected_text")
        return cls(
            doc_id=str(payload.get("doc_id") or ""),
            source_path=str(payload.get("source_path") or ""),
            dataset=str(payload.get("dataset") or "local"),
            filename=str(payload.get("filename") or ""),
            expected_text=str(raw_text) if raw_text is not None else None,
            expected_outline=expected_outline,
            expected_tables_html=expected_tables,
            must_contain_probes=[str(p) for p in payload.get("must_contain_probes") or []],
            atomic_chunk_probes=[str(p) for p in payload.get("atomic_chunk_probes") or []],
            must_not_contain=[str(p) for p in payload.get("must_not_contain") or []],
            expect_exact_bbox=bool(payload.get("expect_exact_bbox", False)),
            meta=dict(payload.get("meta") or {}),
        )


@dataclass(slots=True)
class DocumentEvalScore:
    """单文档四维确定性评测指标结果。"""

    doc_id: str
    dataset: str
    filename: str
    detected_format: str
    elapsed_ms: float
    page_count: int
    heading_count: int
    table_count: int
    chunk_count: int
    text_ned: float | None = None
    probe_recall: float | None = None
    noise_clean_rate: float | None = None
    garbled_hits: int = 0
    outline_precision: float | None = None
    outline_recall: float | None = None
    outline_f1: float | None = None
    outline_teds: float | None = None
    table_teds_struct: float | None = None
    table_teds_full: float | None = None
    chunk_contract_score: float = 0.0
    atomic_probe_intact_rate: float | None = None
    exact_bbox_ratio: float = 0.0
    heading_path_ratio: float = 0.0
    healthy_token_ratio: float = 0.0
    warnings_count: int = 0
    error: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return asdict(self)


@dataclass(slots=True)
class SuiteEvalReport:
    """批量评测聚合报告。"""

    adapter_name: str
    total_docs: int
    succeeded_docs: int
    failed_docs: int
    total_elapsed_ms: float
    summary: dict[str, float | int | None]
    by_dataset: dict[str, dict[str, float | int | None]]
    documents: list[DocumentEvalScore]

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化 JSON 字典。"""
        return {
            "adapter_name": self.adapter_name,
            "total_docs": self.total_docs,
            "succeeded_docs": self.succeeded_docs,
            "failed_docs": self.failed_docs,
            "total_elapsed_ms": round(self.total_elapsed_ms, 2),
            "summary": dict(self.summary),
            "by_dataset": dict(self.by_dataset),
            "documents": [doc.to_dict() for doc in self.documents],
        }
