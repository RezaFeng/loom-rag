# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:15:00
# @Author  : yangyuexiong
# @File    : worker_runner.py
"""独立 Worker 入库执行编排器：租约认领、周期心跳围栏、有界窗口、构建隔离检查点与归档落盘（PR06）。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import os
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field, replace
from typing import Any

import httpx
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import build_ingest_handlers, ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException, QoSDeferred, QoSWeightError
from app.core.enums import (
    DocumentIngestStatus,
    IngestOutcome,
    IngestRunStatus,
    TransitionConflictKind,
)
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.documents.decoders import DocumentFormat, detect_document_format
from app.documents.docpack import build_indexed_zip64_docpack
from app.documents.table_store import DEFAULT_MIN_STRUCTURED_TABLE_ROWS
from app.documents.tagging import tag_document_with_llm_skeleton
from app.documents.window_runner import (
    RunCancelledError,
    WindowBudgetConfig,
)
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridVectorStore,
    resolve_vector_target,
)
from app.integrations.vision_spi import VisionProviderRegistry
from app.models.document import KbDocument, KbDocVersion, KbIngestRun
from app.models.release import KbRelease
from app.ontology.quality_gate import compute_clause_fingerprint
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, DOMNode, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import (
    DEFAULT_IMAGE_INGEST_PIPELINE,
    DEFAULT_OFFICE_INGEST_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DEFAULT_TEXT_INGEST_PIPELINE,
    resolve_pipeline_reference,
)
from app.services.documents.mutations import sync_document_relations_in_tx
from app.services.ingestion.transitions import (
    claim_run,
    fail_run_permanently,
    publish_ingest_run_terminal_notification,
    record_worker_crash_attempt,
    renew_lease_and_progress,
    report_transient_failure,
)
from app.services.publication.indexer import EmbeddingIndexError, IndexLeaseFencedError, index_and_verify_build
from app.services.publication.mutations import stage_build_artifacts_in_tx
from app.services.publication.tables import extract_and_upload_structured_tables
from app.services.publication.transitions import (
    publish_verified_build,
    verify_build_index,
)
from app.services.vocabulary import load_effective_taxonomy_pool
from app.services.vocabulary.concepts import link_chunks_to_ontology
from app.services.vocabulary.tags import upsert_canonical_tags

MAX_WINDOW_PAGES_HARD_LIMIT = 32
DEFAULT_LEASE_TTL_SECONDS = 60
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 20.0
DEFAULT_CANCEL_CHECK_CACHE_TTL_SECONDS = 1.5
CHECKPOINT_SCHEMA_VERSION = "window_checkpoint/v1"

SessionFactory = Callable[[], Any]
BeforeStageHook = Callable[[str, dict[str, Any]], Awaitable[None] | None]


def _pool_config_signature(cfg: BaseConfig, redis_client: Any | None) -> tuple[Any, ...]:
    """构建进程级客户端池的配置指纹，确保配置或 Redis 池变化时重建客户端。"""
    return (
        os.getpid(),
        getattr(cfg, "RUSTFS_ENDPOINT", ""),
        getattr(cfg, "RUSTFS_ACCESS_KEY", ""),
        getattr(cfg, "MODEL_GATEWAY_BASE_URL", ""),
        getattr(cfg, "QDRANT_URL", ""),
        bool(getattr(cfg, "QDRANT_ENABLED", False)),
        bool(getattr(cfg, "REDIS_ENABLED", False)),
        id(redis_client) if redis_client is not None else 0,
    )


class WorkerClientPool:
    """进程级池化客户端容器：按 PID 复用对象存储、模型网关、视觉注册表、向量库、QoS 与 Webhook HTTP 客户端。"""

    def __init__(self, cfg: BaseConfig, *, redis_client: Any | None = None) -> None:
        """初始化进程级池化客户端容器。"""
        self._cfg = cfg
        self._redis_client = redis_client
        self._signature = _pool_config_signature(cfg, redis_client)
        self._storage: RustFSClient | None = None
        self._qos_governor: QoSGovernor | None = None
        self._model_gateway: ModelGatewayClient | None = None
        self._vision_registry: VisionProviderRegistry | None = None
        self._vector_store: QdrantHybridVectorStore | None = None
        self._webhook_http_client: httpx.AsyncClient | None = None

    @property
    def signature(self) -> tuple[Any, ...]:
        """返回当前客户端池的配置指纹。"""
        return self._signature

    def get_storage_client(self) -> RustFSClient:
        """懒创建并复用对象存储客户端。"""
        if self._storage is None:
            self._storage = RustFSClient.from_settings(self._cfg)
        return self._storage

    def get_qos_governor(self) -> QoSGovernor:
        """懒创建并复用 QoS 治理器。"""
        if self._qos_governor is None:
            self._qos_governor = QoSGovernor.from_settings(self._cfg, redis_client=self._redis_client)
        return self._qos_governor

    def get_model_gateway(self) -> ModelGatewayClient | None:
        """懒创建并复用模型网关客户端。"""
        if not getattr(self._cfg, "MODEL_GATEWAY_BASE_URL", ""):
            return None
        if self._model_gateway is None:
            self._model_gateway = ModelGatewayClient.from_settings(self._cfg, qos_governor=self.get_qos_governor())
        return self._model_gateway

    def get_vision_registry(self) -> VisionProviderRegistry:
        """懒创建并复用视觉提供方注册表。"""
        if self._vision_registry is None:
            self._vision_registry = VisionProviderRegistry.from_settings(
                self._cfg,
                gateway=self.get_model_gateway(),
                storage=self.get_storage_client(),
                qos_governor=self.get_qos_governor(),
            )
        return self._vision_registry

    def get_vector_store(self) -> QdrantHybridVectorStore | None:
        """懒创建并复用混合向量存储客户端。"""
        if not (getattr(self._cfg, "QDRANT_ENABLED", False) or str(getattr(self._cfg, "QDRANT_URL", "")).strip()):
            return None
        if self._vector_store is None:
            self._vector_store = QdrantHybridVectorStore.from_settings(self._cfg)
        return self._vector_store

    def get_webhook_http_client(self) -> httpx.AsyncClient:
        """懒创建并复用持久化 Webhook HTTP 客户端。"""
        if self._webhook_http_client is None or self._webhook_http_client.is_closed:
            self._webhook_http_client = httpx.AsyncClient(
                follow_redirects=False,
                trust_env=False,
                limits=httpx.Limits(max_connections=64, max_keepalive_connections=16),
            )
        return self._webhook_http_client

    async def aclose(self) -> None:
        """按安全顺序关闭本进程已创建的全部池化客户端。"""
        webhook_client = self._webhook_http_client
        vision_registry = self._vision_registry
        model_gateway = self._model_gateway
        vector_store = self._vector_store
        storage = self._storage
        self._webhook_http_client = None
        self._vision_registry = None
        self._model_gateway = None
        self._vector_store = None
        self._storage = None
        self._qos_governor = None

        if webhook_client is not None and not webhook_client.is_closed:
            with contextlib.suppress(Exception):
                await webhook_client.aclose()
        if vision_registry is not None:
            with contextlib.suppress(Exception):
                await vision_registry.aclose()
        if model_gateway is not None:
            with contextlib.suppress(Exception):
                await model_gateway.close()
        if vector_store is not None:
            with contextlib.suppress(Exception):
                await vector_store.close()
        if storage is not None:
            with contextlib.suppress(Exception):
                await storage.close()


_WORKER_POOL_LOCK = threading.Lock()
_WORKER_CLIENT_POOL: WorkerClientPool | None = None


def get_worker_client_pool(cfg: BaseConfig | None = None, *, redis_client: Any | None = None) -> WorkerClientPool:
    """获取当前进程（PID）的池化客户端实例，配置或 PID 变化时懒重建。"""
    global _WORKER_CLIENT_POOL
    resolved_cfg = cfg or get_config()
    expected_sig = _pool_config_signature(resolved_cfg, redis_client)
    with _WORKER_POOL_LOCK:
        if _WORKER_CLIENT_POOL is None or _WORKER_CLIENT_POOL.signature != expected_sig:
            _WORKER_CLIENT_POOL = WorkerClientPool(resolved_cfg, redis_client=redis_client)
        return _WORKER_CLIENT_POOL


def reset_worker_client_pool_after_fork() -> None:
    """Worker 子进程 fork 后丢弃父进程客户端引用，避免误关父进程底层套接字。"""
    global _WORKER_CLIENT_POOL
    with _WORKER_POOL_LOCK:
        _WORKER_CLIENT_POOL = None


async def close_worker_client_pool() -> None:
    """关闭并清空当前 Worker/派发进程的池化客户端。"""
    global _WORKER_CLIENT_POOL
    with _WORKER_POOL_LOCK:
        pool = _WORKER_CLIENT_POOL
        _WORKER_CLIENT_POOL = None
    if pool is not None:
        await pool.aclose()


PostPublishLexiconHook = Callable[[str, str, str, str], Awaitable[None] | None]

_FORMAT_PIPELINE_MAP: dict[DocumentFormat, dict[str, Any]] = {
    DocumentFormat.PDF: DEFAULT_PDF_INGEST_PIPELINE,
    DocumentFormat.OFD: DEFAULT_PDF_INGEST_PIPELINE,
    DocumentFormat.PNG: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.JPEG: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.TIFF: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.GIF: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.WEBP: DEFAULT_IMAGE_INGEST_PIPELINE,
    DocumentFormat.DOCX: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.DOC: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.PPTX: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.PPT: DEFAULT_OFFICE_INGEST_PIPELINE,
    DocumentFormat.XLSX: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.XLSB: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.XLS: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.ODS: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.CSV: DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DocumentFormat.MARKDOWN: DEFAULT_TEXT_INGEST_PIPELINE,
    DocumentFormat.HTML: DEFAULT_TEXT_INGEST_PIPELINE,
    DocumentFormat.TEXT: DEFAULT_TEXT_INGEST_PIPELINE,
}


class WorkerFencedError(RuntimeError):
    """Worker 租约失效、epoch 漂移或任务被取消/取代时触发的围栏中止异常。"""

    def __init__(self, reason: str) -> None:
        """初始化围栏中止异常并记录原因。"""
        super().__init__(f"Worker 围栏校验失败并立即中止写入: {reason}")
        self.reason = reason


class TransientIngestError(RuntimeError):
    """在途 Worker 主动上报的临时可重试故障（进入 RETRY_WAIT 退避，不计入崩溃计数）。"""

    def __init__(self, error_code: str, detail: str, *, retry_delay_seconds: int = 30) -> None:
        """初始化临时可重试异常。"""
        super().__init__(detail)
        self.error_code = error_code
        self.detail = detail
        self.retry_delay_seconds = max(1, int(retry_delay_seconds))


class PermanentIngestError(RuntimeError):
    """不可恢复的入库业务故障（直接转 FAILED 并废弃未发布构建，不影响旧生效版本）。"""

    def __init__(self, error_code: str, detail: str) -> None:
        """初始化永久失败异常。"""
        super().__init__(detail)
        self.error_code = error_code
        self.detail = detail


def build_isolated_checkpoint_key(build_uid: str, window_idx: int) -> str:
    """构造按 build_uid 严格隔离的窗口检查点对象键（对应 kb-docpack 桶）。"""
    cleaned_build = str(build_uid).strip()
    if not cleaned_build:
        raise ValueError("build_uid 不能为空")
    if window_idx < 0:
        raise ValueError("window_idx 不能为负数")
    return f"checkpoints/{cleaned_build}/window_{window_idx}.json"


@dataclass(frozen=True, slots=True)
class CheckpointBinding:
    """检查点绑定指纹：必须同时匹配原件摘要、方案编码、代际、契约版本与构建标识才允许复用。"""

    raw_sha256: str
    release_code: str
    generation: int
    schema_version: str
    build_uid: str

    def to_dict(self) -> dict[str, Any]:
        """序列化为可持久化校验字典。"""
        return {
            "raw_sha256": self.raw_sha256,
            "release_code": self.release_code,
            "generation": int(self.generation),
            "schema_version": self.schema_version,
            "build_uid": self.build_uid,
        }


def _canonical_json_sha256(payload: dict[str, Any]) -> str:
    """计算字典对象的规范化 JSON SHA-256 摘要，用于检查点完整性校验。"""
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _serialize_checkpoint_envelope(binding_dict: dict[str, Any], window_index: int, state_payload: dict[str, Any]) -> bytes:
    """单遍序列化窗口检查点载荷并同步计算规范化 SHA-256，避免对大状态字典二次 JSON 编码。"""
    state_json = json.dumps(state_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    payload_sha256 = hashlib.sha256(state_json.encode("utf-8")).hexdigest()
    header_json = json.dumps(
        {
            "checkpoint_schema_version": CHECKPOINT_SCHEMA_VERSION,
            "binding": binding_dict,
            "window_index": int(window_index),
            "payload_sha256": payload_sha256,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    # header_json ends with '}'; splice pre-serialized state_json in a single pass.
    envelope_json = f'{header_json[:-1]},"state":{state_json}}}'
    return envelope_json.encode("utf-8")


@dataclass
class BuildCheckpointStore:
    """按 build_uid 隔离、带指纹绑定、完整性校验与滑动窗口剪枝的窗口检查点读写器。"""

    storage: RustFSClient
    binding: CheckpointBinding
    is_fenced: Callable[[], bool]
    max_retained_snapshots: int = 2
    saved_keys: set[str] = field(default_factory=set)
    reused_window_indices: list[int] = field(default_factory=list)
    corrupted_window_indices: list[int] = field(default_factory=list)
    recomputed_from_window: int | None = None

    async def save_window_checkpoint(self, window_idx: int, state_payload: dict[str, Any]) -> str:
        """在未失栏前提下持久化带 SHA-256 校验与绑定指纹的窗口检查点，并裁剪超出保留窗口数的旧快照。"""
        if self.is_fenced():
            raise WorkerFencedError("save_window_checkpoint_fenced")
        cp_key = build_isolated_checkpoint_key(self.binding.build_uid, window_idx)
        cp_bytes = await asyncio.to_thread(
            _serialize_checkpoint_envelope,
            self.binding.to_dict(),
            int(window_idx),
            state_payload,
        )
        await self.storage.put_object(
            self.storage.bucket_docpack,
            cp_key,
            cp_bytes,
            content_type="application/json",
        )
        self.saved_keys.add(cp_key)
        retain = max(2, int(self.max_retained_snapshots))
        prune_idx = int(window_idx) - retain
        if prune_idx >= 0:
            obsolete_key = build_isolated_checkpoint_key(self.binding.build_uid, prune_idx)
            with contextlib.suppress(Exception):
                await self.storage.delete_objects(self.storage.bucket_docpack, [obsolete_key])
            self.saved_keys.discard(obsolete_key)
        return cp_key

    async def _discover_window_indices(self) -> list[int]:
        """枚举当前 build_uid 目录下已落盘的窗口索引（按升序排列）。"""
        prefix = f"checkpoints/{self.binding.build_uid.strip()}/"
        indices: list[int] = []
        try:
            listed = await self.storage.list_objects(self.storage.bucket_docpack, prefix=prefix)
        except Exception:  # noqa: BLE001
            listed = []
        for item in listed:
            key = str(item.get("key") or "")
            if not key.startswith(prefix) or not key.endswith(".json"):
                continue
            stem = key[len(prefix) : -len(".json")]
            if stem.startswith("window_") and stem[len("window_") :].isdigit():
                indices.append(int(stem[len("window_") :]))
        if indices:
            return sorted(set(indices))

        fallback_idx = 0
        while await self.storage.exists(self.storage.bucket_docpack, build_isolated_checkpoint_key(self.binding.build_uid, fallback_idx)):
            indices.append(fallback_idx)
            fallback_idx += 1
        return indices

    async def load_latest_valid_checkpoint(self) -> dict[str, Any] | None:
        """按最新窗口倒序校验检查点绑定与摘要完整性，命中最新有效快照即返回，遇损坏向前回退。"""
        self.reused_window_indices.clear()
        self.corrupted_window_indices.clear()
        self.recomputed_from_window = None

        expected_binding = self.binding.to_dict()
        window_indices = await self._discover_window_indices()
        if not window_indices:
            return None

        corrupted: list[int] = []
        for window_idx in reversed(window_indices):
            cp_key = build_isolated_checkpoint_key(self.binding.build_uid, window_idx)
            try:
                raw_bytes = await self.storage.get_object(self.storage.bucket_docpack, cp_key)
                envelope = await asyncio.to_thread(json.loads, raw_bytes.decode("utf-8"))
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"窗口检查点解析损坏，将回退检查更早窗口 {window_idx}: key={cp_key}, err={exc}")
                corrupted.append(window_idx)
                continue

            if not isinstance(envelope, dict):
                corrupted.append(window_idx)
                continue

            schema_ver = envelope.get("checkpoint_schema_version")
            binding = envelope.get("binding")
            state = envelope.get("state")
            recorded_sha = envelope.get("payload_sha256")
            if (
                schema_ver != CHECKPOINT_SCHEMA_VERSION
                or binding != expected_binding
                or not isinstance(state, dict)
                or not isinstance(recorded_sha, str)
                or (await asyncio.to_thread(_canonical_json_sha256, state)) != recorded_sha
            ):
                logger.warning(
                    f"窗口检查点指纹或摘要校验失败，将回退检查更早窗口 {window_idx}: "
                    f"key={cp_key}, schema={schema_ver}, binding_match={binding == expected_binding}",
                )
                corrupted.append(window_idx)
                continue

            self.reused_window_indices = [idx for idx in window_indices if idx <= window_idx]
            if corrupted:
                self.corrupted_window_indices = sorted(corrupted)
                self.recomputed_from_window = min(corrupted)
            return state

        if corrupted:
            self.corrupted_window_indices = sorted(corrupted)
            self.recomputed_from_window = min(corrupted)
        return None

    async def cleanup_all(self) -> None:
        """构建成功发布后批量清理本次构建遗留的临时窗口检查点对象。"""
        if self.saved_keys:
            with contextlib.suppress(Exception):
                await self.storage.delete_objects(self.storage.bucket_docpack, sorted(self.saved_keys))
            self.saved_keys.clear()

    def metrics(self) -> dict[str, Any]:
        """返回本次执行的检查点复用与重算诊断指标。"""
        return {
            "build_uid": self.binding.build_uid,
            "binding": self.binding.to_dict(),
            "reused_windows": list(self.reused_window_indices),
            "corrupted_windows": list(self.corrupted_window_indices),
            "recomputed_from_window": self.recomputed_from_window,
        }


def _clamp_window_budget(window_budget: WindowBudgetConfig | None) -> WindowBudgetConfig:
    """强制将解析窗口页数收紧在 32 页硬上限内。"""
    if window_budget is None:
        return WindowBudgetConfig(max_window_pages=MAX_WINDOW_PAGES_HARD_LIMIT)
    return WindowBudgetConfig(
        max_window_pages=min(MAX_WINDOW_PAGES_HARD_LIMIT, max(1, int(window_budget.max_window_pages))),
        max_window_bytes=window_budget.max_window_bytes,
        max_window_pixels=window_budget.max_window_pixels,
        default_scan_page_pixels=window_budget.default_scan_page_pixels,
    )


def _resolve_ingest_pipeline_definition(
    release: KbRelease,
    mime_type: str,
    *,
    filename: str = "",
    raw_bytes: bytes = b"",
) -> dict[str, Any] | str:
    """根据知识库发布绑定与魔数格式探测解析待编译的 Haystack 入库流水线定义。"""
    normalized_mime = mime_type.lower().strip()
    ingest_routes = release.definition_json.get("ingest_routes", {})
    if isinstance(ingest_routes, dict) and normalized_mime and normalized_mime != "application/octet-stream" and normalized_mime in ingest_routes:
        route_def = ingest_routes[normalized_mime]
        if isinstance(route_def, (dict, str)):
            return resolve_pipeline_reference(route_def, expected_kind="ingest")

    detected_format = detect_document_format(mime_type=normalized_mime, filename=filename, raw_bytes=raw_bytes)
    family_pipeline = _FORMAT_PIPELINE_MAP.get(detected_format)
    if family_pipeline is not None:
        return family_pipeline
    return DEFAULT_TEXT_INGEST_PIPELINE


def _collect_table_html_entries(dom: UnifiedDOM) -> dict[str, bytes]:
    """遍历 UnifiedDOM 收集结构化表格并通过 ``TableGrid.to_html()`` 无损渲染 ``tables/*.html``（保留 rowspan/colspan 与 HTML 转义）。"""
    entries: dict[str, bytes] = {}
    counter = 0

    def _walk(nodes: list[Any]) -> None:
        nonlocal counter
        for node in nodes:
            if getattr(node, "kind", None) == "table":
                grid = getattr(node, "table_grid", None)
                if grid is not None:
                    counter += 1
                    entries[f"tables/table_{counter}.html"] = grid.to_html().encode("utf-8")
            children = getattr(node, "children", None)
            if isinstance(children, list) and children:
                _walk(children)

    _walk(list(dom.root_nodes))
    return entries


def _collect_asset_entries(dom: UnifiedDOM) -> dict[str, bytes]:
    """遍历 UnifiedDOM 资产表并按 ``asset_ref`` 路径归档原始媒体字节至 DocPack。"""
    entries: dict[str, bytes] = {}
    for asset in dom.assets.values():
        if not asset.image_bytes:
            continue
        filename = asset.filename or f"{asset.asset_id}.bin"
        entries[f"assets/{filename}"] = bytes(asset.image_bytes)
    return entries


def _serialize_chunk(chunk: ChunkRecord) -> dict[str, Any]:
    """将 ChunkRecord 序列化为可写入 DocPack 的字典结构。"""
    return {
        "chunk_uid": chunk.chunk_uid,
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
        "concept_uids": list(chunk.concept_uids),
        "entity_uids": list(chunk.entity_uids),
        "assertions": [],
        "prov_boxes": list(chunk.prov_boxes),
        "token_count": chunk.token_count,
    }


def _compute_node_chunk_ranges(
    root_nodes: list[DOMNode],
    chunks: list[ChunkRecord],
) -> dict[str, tuple[int, int]]:
    """计算每个 DOM 节点对应的有序 chunk 下标半开区间 [chunk_start, chunk_end)，并向上聚合到祖先章节。"""
    direct: dict[str, tuple[int, int]] = {}
    for pos, chunk in enumerate(chunks):
        node_id = chunk.node_id
        if not node_id:
            continue
        cur = direct.get(node_id)
        if cur is None:
            direct[node_id] = (pos, pos + 1)
        else:
            direct[node_id] = (min(cur[0], pos), max(cur[1], pos + 1))

    resolved: dict[str, tuple[int, int]] = {}

    def _walk(node: DOMNode) -> tuple[int, int] | None:
        span = direct.get(node.node_id)
        for child in node.children:
            child_span = _walk(child)
            if child_span is not None:
                span = child_span if span is None else (min(span[0], child_span[0]), max(span[1], child_span[1]))
        if span is not None:
            resolved[node.node_id] = span
        return span

    for root in root_nodes:
        _walk(root)
    return resolved


async def record_unhandled_worker_crash(
    session_factory: SessionFactory,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    error_detail: str = "Worker 进程发生未捕获异常崩溃",
    clock: Clock = default_clock,
) -> None:
    """在 Worker 发生未捕获崩溃时通过 ingestion 域 record_worker_crash_attempt 按真实时钟记录崩溃尝试。"""
    try:
        async with session_factory() as crash_db:
            run_row = (
                await crash_db.execute(
                    select(KbIngestRun).where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.run_uid == run_uid,
                    ),
                )
            ).scalar_one_or_none()
            if run_row is not None and run_row.build_uid is not None and int(run_row.run_epoch or 0) > 0:
                crash_res = await record_worker_crash_attempt(
                    crash_db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=run_uid,
                    expected_epoch=int(run_row.run_epoch),
                    expected_build_uid=run_row.build_uid,
                    error_detail=error_detail,
                    actor="worker_crash_handler",
                    clock=clock,
                    auto_commit=True,
                )
                logger.warning(
                    f"异步入库任务未捕获异常，已按真实时钟通过领域命令登记崩溃尝试: tenant_id={tenant_id}, kb_id={kb_id}, "
                    f"doc_uid={doc_uid}, run_uid={run_uid}, applied={crash_res.applied}, reason={crash_res.reason}",
                )
    except Exception:  # noqa: BLE001
        logger.exception(f"登记异步入库任务崩溃计数失败: doc_uid={doc_uid}, run_uid={run_uid}")


@dataclass
class _ProgressState:
    """运行期心跳共享的当前阶段与进度百分比。"""

    stage: str = "loading_source"
    progress_pct: int = 10


async def _invoke_hook(hook: BeforeStageHook | None, stage: str, info: dict[str, Any]) -> None:
    """触发可选阶段前钩子（支持同步与异步回调）。"""
    if hook is None:
        return
    res = hook(stage, info)
    if inspect.isawaitable(res):
        await res


class _CachedCancelChecker:
    """带 1.5s TTL 缓存的取消与围栏检查器，避免窗口热循环高频重复查库。"""

    def __init__(
        self,
        *,
        session_factory: SessionFactory,
        tenant_id: str,
        kb_id: str,
        run_uid: str,
        expected_epoch: int,
        worker_owner: str,
        fenced_event: asyncio.Event,
        is_cancelled_callback: Callable[[], Awaitable[bool] | bool] | None = None,
        ttl_seconds: float = DEFAULT_CANCEL_CHECK_CACHE_TTL_SECONDS,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session_factory = session_factory
        self._tenant_id = tenant_id
        self._kb_id = kb_id
        self._run_uid = run_uid
        self._expected_epoch = expected_epoch
        self._worker_owner = worker_owner
        self._fenced_event = fenced_event
        self._is_cancelled_callback = is_cancelled_callback
        self._ttl_seconds = max(0.0, float(ttl_seconds))
        self._monotonic = monotonic_fn
        self._last_checked_at: float | None = None
        self._last_cancelled = False

    async def is_cancelled_or_fenced(self) -> bool:
        if self._fenced_event.is_set() or self._last_cancelled:
            return True
        if self._is_cancelled_callback is not None:
            cb_val = self._is_cancelled_callback()
            if bool(await cb_val) if inspect.isawaitable(cb_val) else bool(cb_val):
                return True
        now = self._monotonic()
        if self._last_checked_at is not None and (now - self._last_checked_at) < self._ttl_seconds:
            return False
        async with self._session_factory() as check_db:
            row = (
                await check_db.execute(
                    select(KbIngestRun.run_status, KbIngestRun.run_epoch, KbIngestRun.worker_owner).where(
                        KbIngestRun.tenant_id == self._tenant_id,
                        KbIngestRun.kb_id == self._kb_id,
                        KbIngestRun.run_uid == self._run_uid,
                    ),
                )
            ).one_or_none()
        self._last_checked_at = self._monotonic()
        if row is None:
            self._fenced_event.set()
            self._last_cancelled = True
            return True
        status_val, db_epoch, db_owner = row
        if status_val in {IngestRunStatus.CANCELLED.value, IngestRunStatus.SUPERSEDED.value}:
            self._last_cancelled = True
            return True
        if int(db_epoch or 0) != self._expected_epoch or db_owner != self._worker_owner:
            self._fenced_event.set()
            self._last_cancelled = True
            return True
        return False


async def run_ingest_worker_job(
    session_factory: SessionFactory,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    worker_id: str | None = None,
    lease_ttl_seconds: int = DEFAULT_LEASE_TTL_SECONDS,
    heartbeat_interval_seconds: float = DEFAULT_HEARTBEAT_INTERVAL_SECONDS,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    qos_governor: QoSGovernor | None = None,
    window_budget: WindowBudgetConfig | None = None,
    settings: BaseConfig | None = None,
    min_table_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
    expected_doc_version: int | None = None,
    expected_generation: int | None = None,
    stage_only: bool = False,
    keep_checkpoints: bool = False,
    is_cancelled_callback: Callable[[], Awaitable[bool] | bool] | None = None,
    before_stage_hook: BeforeStageHook | None = None,
    post_publish_lexicon_hook: PostPublishLexiconHook | None = None,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """独立 Worker 单次入库执行完整编排入口（认领、周期心跳、有界窗口、隔离检查点、落盘与发布）。"""
    resolved_worker_id = worker_id or f"celery-worker-{os.getpid()}"
    cfg = settings or get_config()
    effective_budget = _clamp_window_budget(window_budget)

    # 1. 短事务原子认领执行权（重复消息或已被他节点认领则安全退出为 no-op）。
    async with session_factory() as claim_db:
        claim_res = await claim_run(
            claim_db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            run_uid=run_uid,
            worker_owner=resolved_worker_id,
            expected_doc_uid=doc_uid,
            expected_doc_version=expected_doc_version,
            expected_generation=expected_generation,
            lease_ttl_seconds=lease_ttl_seconds,
            actor=resolved_worker_id,
            clock=clock,
            auto_commit=True,
        )

    if claim_res.data is None or (not claim_res.applied and claim_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT):
        logger.info(
            f"入库任务认领跳过（重复消息/已由其他节点持有/非 QUEUED）: tenant_id={tenant_id}, kb_id={kb_id}, "
            f"doc_uid={doc_uid}, run_uid={run_uid}, reason={claim_res.reason}",
        )
        return {
            "status": "skipped",
            "reason": claim_res.reason,
            "doc_uid": doc_uid,
            "run_uid": run_uid,
        }

    priority = claim_res.data.priority
    epoch = int(claim_res.data.run_epoch)
    build_uid = str(claim_res.data.build_uid)
    doc_version = int(claim_res.data.doc_version)
    generation = int(claim_res.data.generation)

    owns_storage = storage_client is None
    storage = storage_client if storage_client is not None else RustFSClient.from_settings(cfg)
    owned_gateway: ModelGatewayClient | None = None
    if model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
        owned_gateway = ModelGatewayClient.from_settings(cfg, qos_governor=qos_governor)
    effective_gateway = model_gateway or owned_gateway
    if vision_registry is not None:
        active_vision = vision_registry.with_ingest_priority(priority)
    else:
        active_vision = VisionProviderRegistry.from_settings(
            cfg,
            gateway=effective_gateway,
            storage=storage,
            qos_governor=qos_governor,
            default_qos_priority=priority,
        )

    progress_state = _ProgressState(stage="loading_source", progress_pct=15)
    fenced_event = asyncio.Event()
    fenced_reason: str = ""
    heartbeat_count = 0
    written_docpack_key: str | None = None
    written_parquet_keys: list[str] = []
    checkpoint_store: BuildCheckpointStore | None = None
    committed_stage = False

    async def _renew_once(*, stage: str | None = None, progress_pct: int | None = None, cp_patch: dict[str, Any] | None = None) -> bool:
        """执行单次短事务续租并检测围栏失效。"""
        nonlocal fenced_reason, heartbeat_count
        if stage is not None:
            progress_state.stage = stage
        if progress_pct is not None:
            progress_state.progress_pct = progress_pct
        async with session_factory() as hb_db:
            res = await renew_lease_and_progress(
                hb_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                worker_owner=resolved_worker_id,
                expected_epoch=epoch,
                lease_ttl_seconds=lease_ttl_seconds,
                current_stage=progress_state.stage,
                progress_pct=progress_state.progress_pct,
                checkpoint_json=cp_patch,
                clock=clock,
                auto_commit=True,
            )
        if not res.applied:
            fenced_reason = res.reason
            fenced_event.set()
            return False
        heartbeat_count += 1
        return True

    async def _heartbeat_loop() -> None:
        """周期性后台心跳协程：每 heartbeat_interval_seconds 秒续租，失栏即刻置位中止信号。"""
        interval = max(0.05, float(heartbeat_interval_seconds))
        while not fenced_event.is_set():
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                return
            try:
                ok = await _renew_once()
                if not ok:
                    logger.warning(
                        f"后台心跳检测到围栏失效，中止当前尝试: run_uid={run_uid}, epoch={epoch}, reason={fenced_reason}",
                    )
                    return
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"后台心跳续租暂时异常: run_uid={run_uid}, epoch={epoch}, err={exc}")

    cancel_checker = _CachedCancelChecker(
        session_factory=session_factory,
        tenant_id=tenant_id,
        kb_id=kb_id,
        run_uid=run_uid,
        expected_epoch=epoch,
        worker_owner=resolved_worker_id,
        fenced_event=fenced_event,
        is_cancelled_callback=is_cancelled_callback,
        ttl_seconds=DEFAULT_CANCEL_CHECK_CACHE_TTL_SECONDS,
    )

    async def _is_cancelled_or_fenced() -> bool:
        """检测外部取消回调、后台心跳围栏信号或带 1.5s 缓存的数据库 CANCELLED/SUPERSEDED 状态。"""
        return await cancel_checker.is_cancelled_or_fenced()

    async def _compensate_uncommitted_objects() -> None:
        """在未落盘构建中止或失栏时补偿删除本次写入的隔离 RustFS 对象。"""
        if committed_stage:
            return
        if written_docpack_key:
            with contextlib.suppress(Exception):
                await storage.delete_objects(storage.bucket_docpack, [written_docpack_key])
        if written_parquet_keys:
            with contextlib.suppress(Exception):
                await storage.delete_objects(storage.bucket_parquet, list(written_parquet_keys))

    heartbeat_task = asyncio.create_task(_heartbeat_loop())

    try:
        if qos_governor is not None and priority.value == "p2_bulk" and (deferred := await qos_governor.bulk_deferral()) is not None:
            raise deferred
        # 2. 读取文档元信息与不可变方案定义（短只读事务）。
        async with session_factory() as read_db:
            session: AsyncSession = read_db
            doc = (
                await session.execute(
                    select(KbDocument).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.doc_uid == doc_uid,
                    ),
                )
            ).scalar_one_or_none()
            ingest_run = (
                await session.execute(
                    select(KbIngestRun).where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.run_uid == run_uid,
                    ),
                )
            ).scalar_one_or_none()
            doc_ver = (
                await session.execute(
                    select(KbDocVersion).where(
                        KbDocVersion.tenant_id == tenant_id,
                        KbDocVersion.kb_id == kb_id,
                        KbDocVersion.doc_uid == doc_uid,
                        KbDocVersion.doc_version == doc_version,
                    ),
                )
            ).scalar_one_or_none()
            if doc is None or ingest_run is None:
                return {"status": "skipped", "reason": "doc_or_run_missing", "doc_uid": doc_uid, "run_uid": run_uid}

            # 优先读取不可变 KbDocVersion 快照，防止并发换版修改可变 KbDocument 污染当前运行版本出处与检查点指纹。
            if doc_ver is not None:
                doc_title = str(doc_ver.title)
                doc_mime = str(doc_ver.mime_type)
                doc_sha256 = str(doc_ver.raw_sha256)
                raw_object_key = str(doc_ver.raw_object_key)
                doc_effective_date = doc_ver.effective_date
                version_caller_tags = [str(t) for t in (doc_ver.caller_tags_json or [])]
            else:
                doc_title = str(doc.title)
                doc_mime = str(doc.mime_type)
                doc_sha256 = str(doc.doc_sha256)
                raw_object_key = str(doc.raw_object_key)
                doc_effective_date = doc.effective_date
                version_caller_tags = []

            release_code = str(ingest_run.release_code)
            saved_cp = dict(ingest_run.checkpoint_json or {})
            vision_policy = str(saved_cp.get("vision_policy") or "strict")
            raw_caller_tags = saved_cp.get("caller_tags")
            caller_tags = [str(t) for t in raw_caller_tags] if isinstance(raw_caller_tags, list) else version_caller_tags
            raw_precheck_warnings = saved_cp.get("precheck_warnings")
            precheck_warnings = [dict(w) for w in raw_precheck_warnings if isinstance(w, dict)] if isinstance(raw_precheck_warnings, list) else []

            release = (
                await session.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == tenant_id,
                        KbRelease.kb_id == kb_id,
                        KbRelease.release_code == release_code,
                    ),
                )
            ).scalar_one_or_none()
            if release is None:
                raise PermanentIngestError(error_code="MISSING_RELEASE", detail="受理时绑定的发布方案不存在")
            vector_target = resolve_vector_target(
                release.index_contract_json,
                tenant_id=tenant_id,
                kb_id=kb_id,
                generation=generation,
            )

        hook_ctx = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "epoch": epoch,
            "worker_id": resolved_worker_id,
        }
        await _invoke_hook(before_stage_hook, "loading_source", hook_ctx)
        if not await _renew_once(stage="loading_source", progress_pct=15):
            raise WorkerFencedError(fenced_reason or "fenced_before_loading_source")

        # 3. 事务外从 RustFS 拉取原件字节并编译 Haystack 2.x 流水线。
        raw_bytes = await storage.get_object(storage.bucket_raw, raw_object_key)
        pipeline_def = _resolve_ingest_pipeline_definition(
            release,
            doc_mime,
            filename=doc_title,
            raw_bytes=raw_bytes,
        )
        ensure_builtin_operators_registered()
        compiled = compile_pipeline(pipeline_def)

        source = SourceRef(
            filename=doc_title,
            mime_type=doc_mime,
            sha256=doc_sha256,
            size_bytes=len(raw_bytes),
            raw_bytes=raw_bytes,
            object_key=raw_object_key,
        )

        # 4. 构造按 build_uid 隔离、绑定 (raw_sha256, release_code, generation, schema_version) 的检查点读写器。
        binding = CheckpointBinding(
            raw_sha256=doc_sha256,
            release_code=release_code,
            generation=generation,
            schema_version="document_ir/v1",
            build_uid=build_uid,
        )
        checkpoint_store = BuildCheckpointStore(
            storage=storage,
            binding=binding,
            is_fenced=fenced_event.is_set,
        )
        window_checkpoints: list[dict[str, Any]] = []

        async def _save_window_checkpoint(window_idx: int, state_payload: dict[str, Any]) -> None:
            await checkpoint_store.save_window_checkpoint(window_idx, state_payload)

        async def _load_latest_window_checkpoint() -> dict[str, Any] | None:
            return await checkpoint_store.load_latest_valid_checkpoint()

        async def _on_window_checkpoint(checkpoint: dict[str, Any]) -> None:
            window_checkpoints.append(dict(checkpoint))
            ok = await _renew_once(stage="parsing", progress_pct=45)
            if not ok:
                raise WorkerFencedError(fenced_reason or "fenced_at_window_boundary")

        async def _on_heartbeat(checkpoint: dict[str, Any] | None = None) -> None:
            del checkpoint
            ok = await _renew_once()
            if not ok:
                raise WorkerFencedError(fenced_reason or "fenced_on_heartbeat")

        await _invoke_hook(before_stage_hook, "parsing", hook_ctx)
        if not await _renew_once(stage="parsing", progress_pct=30):
            raise WorkerFencedError(fenced_reason or "fenced_before_parsing")

        ingest_handlers = build_ingest_handlers(
            doc_title=doc_title,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            vision_policy=vision_policy,
            caller_tags=caller_tags,
            vision_resolver=None,
            vision_registry=active_vision,
            window_budget=effective_budget,
            on_window_checkpoint=_on_window_checkpoint,
            save_window_checkpoint=_save_window_checkpoint,
            load_latest_window_checkpoint=_load_latest_window_checkpoint,
            is_cancelled=_is_cancelled_or_fenced,
        )

        async def _ontology_link_port(target_chunks: list[ChunkRecord], _ctx: dict[str, Any]) -> dict[str, Any]:
            async with session_factory() as ont_db:
                return await link_chunks_to_ontology(
                    ont_db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    chunks=target_chunks,
                )

        exec_context: dict[str, Any] = {
            "is_bulk": priority.value == "p2_bulk",
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "worker_id": resolved_worker_id,
            "vision_policy": vision_policy,
            "max_vision_pages": int(getattr(cfg, "MODEL_VISION_MAX_PAGES_PER_DOC", 500)),
            "max_vision_elements": int(getattr(cfg, "MODEL_VISION_MAX_ELEMENTS_PER_DOC", 48)),
            "max_vlm_elements": int(getattr(cfg, "MODEL_VISION_MAX_VLM_ELEMENTS_PER_DOC", 24)),
            "on_heartbeat": _on_heartbeat,
            "on_window_checkpoint": _on_window_checkpoint,
            "save_window_checkpoint": _save_window_checkpoint,
            "load_latest_window_checkpoint": _load_latest_window_checkpoint,
            "is_cancelled": _is_cancelled_or_fenced,
            "ontology_link_port": _ontology_link_port,
        }

        try:
            bundle, traces = await execute_pipeline(
                compiled=compiled,
                initial_input=source,
                handlers=ingest_handlers,
                context=exec_context,
            )
        except Exception as exc:
            cause = exc.__cause__
            while cause is not None:
                if isinstance(cause, (QoSDeferred, QoSWeightError)):
                    raise cause from None
                cause = cause.__cause__
            raise

        if fenced_event.is_set():
            raise WorkerFencedError(fenced_reason or "fenced_after_pipeline")
        if await _is_cancelled_or_fenced():
            raise RunCancelledError("入库执行在流水线完成后检测到取消信号，中止归档落盘")

        dom: UnifiedDOM = bundle["dom"]
        chunks: list[ChunkRecord] = list(bundle["chunks"])

        # 基于知识库可配置标签池执行确定性/有界骨架打标（空标签池时不臆造业务标签，仅保留显式标签与通用结构属性）
        async with session_factory() as tax_db:
            taxonomy_pool = await load_effective_taxonomy_pool(
                tax_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
            )
        llm_tagging_enabled = bool(getattr(cfg, "KB_LLM_TAGGING_ENABLED", False))
        tag_gateway = effective_gateway if llm_tagging_enabled else None
        headings = [node.title for node in dom.root_nodes if node.title]
        sample_excerpt = "\n".join(c.raw_text for c in chunks[:3] if c.raw_text)[:1200]
        tag_res = await tag_document_with_llm_skeleton(
            title=dom.doc_title or doc_title,
            headings=headings,
            sample_excerpt=sample_excerpt,
            tenant_id=tenant_id,
            kb_id=kb_id,
            sections=dom.root_nodes,
            std_series_key=dom.std_series_key,
            taxonomy_pool=taxonomy_pool,
            model_gateway=tag_gateway,
            priority=priority,
            model_name=str(getattr(cfg, "MODEL_LLM_TAGGING_NAME", "llm-tagging-default") or "llm-tagging-default"),
        )
        for dim, vals in tag_res.document_tags.items():
            existing = dom.tags.setdefault(dim, [])
            for val in vals:
                if val not in existing:
                    existing.append(val)
        doc_facets = [f"{dim}:{val}" for dim, vals in tag_res.document_tags.items() for val in vals]
        section_tags_by_id = {sec.node_id: sec.tags for sec in tag_res.sections}
        node_to_section_id: dict[str, str] = {}

        def _map_section_descendants(node_obj: Any, root_sec_id: str) -> None:
            nid = getattr(node_obj, "node_id", None)
            if nid:
                node_to_section_id[str(nid)] = root_sec_id
            for child in getattr(node_obj, "children", None) or []:
                _map_section_descendants(child, root_sec_id)

        for root_node in dom.root_nodes:
            if getattr(root_node, "kind", None) == "heading" and root_node.node_id in section_tags_by_id:
                _map_section_descendants(root_node, root_node.node_id)

        updated_chunks: list[ChunkRecord] = []
        for chunk in chunks:
            sec_id = node_to_section_id.get(chunk.node_id) or node_to_section_id.get(chunk.parent_node_id or "") or ""
            sec_tags = section_tags_by_id.get(sec_id) or {}
            sec_facets = [f"{dim}:{val}" for dim, vals in sec_tags.items() for val in vals]
            merged = list(dict.fromkeys([*caller_tags, *sec_facets])) if sec_facets else list(dict.fromkeys([*chunk.tag_facets, *doc_facets]))
            updated_chunks.append(replace(chunk, tag_facets=merged))
        chunks = updated_chunks

        all_warnings: list[dict[str, Any]] = [*precheck_warnings, *dom.warnings]
        operator_traces = [trace.to_dict() for trace in traces]
        schema_versions = {
            "source_ref": "source_ref/v1",
            "document_ir": "document_ir/v1",
            "dom": "document_ir/v1",
            "chunk_set": "chunk_set/v1",
            "index_bundle": str(bundle.get("schema_version") or "index_bundle/v1"),
            "window_checkpoint": CHECKPOINT_SCHEMA_VERSION,
        }

        await _invoke_hook(before_stage_hook, "staging_artifacts", hook_ctx)
        # 5. 写 RustFS 前再次校验围栏，确保过期 Worker 零污染对象存储。
        if not await _renew_once(stage="indexing", progress_pct=75):
            raise WorkerFencedError(fenced_reason or "fenced_before_storage_write")

        docpack_object_key = RustFSClient.build_docpack_key(doc_sha256, doc_uid, doc_version, build_uid)
        chunk_ranges = _compute_node_chunk_ranges(dom.root_nodes, chunks)
        slim_tree_payload: dict[str, Any] = {
            "doc_title": dom.doc_title,
            "std_series_key": dom.std_series_key,
            "std_year": dom.std_year,
            "is_draft": dom.is_draft,
            "root_nodes": [node.to_slim_outline_dict(chunk_ranges) for node in dom.root_nodes],
            "page_probes": [asdict(probe) for probe in dom.page_probes],
        }
        dom_archive_payload: dict[str, Any] = {
            "doc_title": dom.doc_title,
            "std_series_key": dom.std_series_key,
            "std_year": dom.std_year,
            "is_draft": dom.is_draft,
            "root_nodes": [node.to_tree_dict() for node in dom.root_nodes],
            "page_probes": [asdict(probe) for probe in dom.page_probes],
            "total_tokens": dom.total_tokens,
            "tags": dom.tags,
            "warnings": all_warnings,
        }
        chunks_archive_payload = [_serialize_chunk(chunk) for chunk in chunks]
        page_numbers = sorted({int(chunk.page_start) for chunk in chunks})
        docpack_manifest: dict[str, Any] = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "doc_uid": doc_uid,
            "doc_version": doc_version,
            "generation": generation,
            "build_uid": build_uid,
            "run_uid": run_uid,
            "run_epoch": epoch,
            "release_code": release_code,
            "doc_sha256": doc_sha256,
            "title": doc_title,
            "mime_type": doc_mime,
            "raw_object_key": raw_object_key,
            "docpack_object_key": docpack_object_key,
            "caller_tags": list(caller_tags),
            "directory_id": str(saved_cp.get("directory_id") or ""),
            "chunk_count": len(chunks),
            "page_numbers": page_numbers,
            "total_tokens": dom.total_tokens,
            "warning_count": len(all_warnings),
            "schema_versions": schema_versions,
            "checkpoint_metrics": checkpoint_store.metrics(),
            "created_at": normalize_clock_time(clock()).isoformat(),
        }

        table_html_entries = _collect_table_html_entries(dom)
        asset_entries = _collect_asset_entries(dom)
        extra_pack_entries = {**table_html_entries, **asset_entries}
        zip_bytes = await asyncio.to_thread(
            build_indexed_zip64_docpack,
            manifest=docpack_manifest,
            dom_payload=dom_archive_payload,
            chunks_payload=chunks_archive_payload,
            extra_entries=extra_pack_entries or None,
        )
        await storage.put_object(
            storage.bucket_docpack,
            docpack_object_key,
            zip_bytes,
            content_type="application/zip",
        )
        written_docpack_key = docpack_object_key

        # 导出达标结构化大表到按 build_uid 隔离的 Parquet 路径（复用 publication.tables 单一入口，事务外写入 RustFS）。
        table_payloads, parquet_keys = await extract_and_upload_structured_tables(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            build_uid=build_uid,
            dom=dom,
            chunks=chunks,
            storage=storage,
            min_rows=min_table_rows,
        )
        written_parquet_keys.extend(parquet_keys)

        clause_fingerprints: dict[str, str] = {}
        clause_fingerprint_values_set: set[str] = set()
        for chunk in chunks:
            c_text = chunk.chunk_text or ""
            c_fp = compute_clause_fingerprint(c_text)
            clause_fingerprint_values_set.add(c_fp)
            for line in c_text.splitlines():
                cleaned_line = line.strip()
                if len(cleaned_line) >= 8:
                    clause_fingerprint_values_set.add(compute_clause_fingerprint(cleaned_line))
            if chunk.node_id:
                clause_fingerprints.setdefault(str(chunk.node_id), c_fp)
            if chunk.heading_path:
                clause_fingerprints.setdefault(str(chunk.heading_path), c_fp)

        build_manifest = {
            **docpack_manifest,
            "table_count": len(table_payloads),
            "parquet_object_keys": parquet_keys,
            "window_count": len(window_checkpoints),
            "max_window_pages": effective_budget.max_window_pages,
            "operator_traces": operator_traces,
            "decoder": dict(exec_context.get("_decoder_provenance") or {}),
            "signatures": list(exec_context.get("_signature_metadata") or []),
            "clause_fingerprints": clause_fingerprints,
            "clause_fingerprint_values": sorted(clause_fingerprint_values_set),
        }

        # 6. 短事务落盘 publication 隔离构建产物与清单（STAGING + epoch CAS 围栏；PR14 零 PG 切块表）。
        if not await _renew_once(stage="indexing", progress_pct=85):
            raise WorkerFencedError(fenced_reason or "fenced_before_pg_stage")

        async with session_factory() as stage_db:
            stage_res = await stage_build_artifacts_in_tx(
                stage_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                generation=generation,
                build_uid=build_uid,
                run_uid=run_uid,
                run_epoch=epoch,
                docpack_object_key=docpack_object_key,
                manifest_json=build_manifest,
                tree_json=slim_tree_payload,
                total_tokens=dom.total_tokens,
                warnings_json=all_warnings,
                chunk_count=len(chunks),
                table_payloads=table_payloads,
                enqueue_upsert_outbox=stage_only,
                clock=clock,
                auto_commit=False,
            )
            if stage_res.applied or stage_res.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT:
                if dom.tags:
                    await upsert_canonical_tags(
                        stage_db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        tags=dom.tags,
                    )
                await stage_db.commit()
        if not stage_res.applied and stage_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
            raise WorkerFencedError(f"stage_build_rejected:{stage_res.reason}")
        committed_stage = True

        if not keep_checkpoints and checkpoint_store.saved_keys:
            for cp_key in checkpoint_store.saved_keys:
                with contextlib.suppress(Exception):
                    await storage.delete_object(storage.bucket_docpack, cp_key)

        if stage_only:
            return {
                "status": "staged",
                "doc_uid": doc_uid,
                "run_uid": run_uid,
                "build_uid": build_uid,
                "epoch": epoch,
                "doc_version": doc_version,
                "generation": generation,
                "chunk_count": len(chunks),
                "table_count": len(table_payloads),
                "page_numbers": page_numbers,
                "docpack_object_key": docpack_object_key,
                "parquet_object_keys": parquet_keys,
                "manifest": build_manifest,
                "heartbeat_count": heartbeat_count,
                "run_status": IngestRunStatus.RUNNING.value,
                "ingest_status": DocumentIngestStatus.PROCESSING.value,
                "checkpoint_metrics": checkpoint_store.metrics(),
            }

        # 7. 事务外写入真实 Qdrant 单引擎与 PG kb_chunk_evidences，并逐项核验双端可见性（PR23）。
        effective_store: HybridVectorStore | None = vector_store
        owns_store = False
        if effective_store is None and (getattr(cfg, "QDRANT_ENABLED", False) or str(getattr(cfg, "QDRANT_URL", "")).strip()):
            effective_store = QdrantHybridVectorStore.from_settings(cfg)
            owns_store = True

        embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip() or vector_target.model
        embedding_dim = vector_target.dimensions or max(
            1,
            int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
        )

        async def _renew_during_index(stage_name: str, pct: int) -> bool:
            return await _renew_once(stage=stage_name, progress_pct=pct)

        try:
            if effective_store is None:
                raise TransientIngestError(
                    error_code="VECTOR_STORE_UNAVAILABLE",
                    detail="Qdrant 混合向量存储未启用或未注入，禁止降级至进程内内存索引",
                )
            try:
                batch_res = await index_and_verify_build(
                    effective_store,
                    target=vector_target,
                    session_factory=session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=doc_version,
                    generation=generation,
                    build_uid=build_uid,
                    chunks=chunks,
                    model_gateway=model_gateway or owned_gateway,
                    embedding_model=embedding_model,
                    priority=priority,
                    embedding_dim=embedding_dim,
                    manifest_digest=doc_sha256,
                    lease_renew_callback=_renew_during_index,
                )
            except IndexLeaseFencedError as exc:
                raise WorkerFencedError(fenced_reason or str(exc)) from exc
            except (QoSDeferred, QoSWeightError):
                raise
            except EmbeddingIndexError as exc:
                if exc.retryable:
                    raise TransientIngestError(
                        error_code=exc.error_code,
                        detail=exc.detail,
                    ) from exc
                raise PermanentIngestError(
                    error_code=exc.error_code,
                    detail=exc.detail,
                ) from exc
            except Exception as exc:
                raise TransientIngestError(
                    error_code="VECTOR_STORE_UNAVAILABLE",
                    detail=f"Qdrant 混合索引写入或核验失败: {exc}",
                ) from exc

            if not batch_res.verified or batch_res.proof is None:
                if batch_res.permanent_failure:
                    raise PermanentIngestError(
                        error_code=batch_res.error_code or "VECTOR_STORE_PERMANENT_FAILURE",
                        detail=batch_res.error_detail or "向量写入永久失败，阻止 VERIFIED",
                    )
                raise TransientIngestError(
                    error_code=batch_res.error_code or "INDEX_VERIFICATION_FAILED",
                    detail=batch_res.error_detail or "Qdrant 与 PG 证据核验未通过，阻止 VERIFIED",
                )
            proof = batch_res.proof
        finally:
            if owns_store and effective_store is not None:
                await effective_store.close()

        await _invoke_hook(before_stage_hook, "publishing", hook_ctx)
        final_cp_patch: dict[str, Any] = {
            "worker_id": resolved_worker_id,
            "epoch": epoch,
            "pipeline_name": compiled.name,
            "compiled_digest": compiled.compiled_digest,
            "chunk_count": len(chunks),
            "table_count": len(table_payloads),
            "warning_count": len(all_warnings),
            "docpack_object_key": docpack_object_key,
            "operator_traces": operator_traces,
            "window_checkpoints": list(window_checkpoints),
            "vision_metrics": dict(exec_context.get("_vision_metrics") or {}),
            "repair_metrics": dict(exec_context.get("_repair_metrics") or {}),
            "ontology_metrics": dict(exec_context.get("_ontology_metrics") or {}),
        }
        if not await _renew_once(stage="publishing", progress_pct=95, cp_patch=final_cp_patch):
            raise WorkerFencedError(fenced_reason or "fenced_before_publish")

        has_degradation = bool(all_warnings)
        final_outcome = IngestOutcome.DEGRADED if has_degradation else IngestOutcome.NORMAL
        final_ingest_status = DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value if has_degradation else DocumentIngestStatus.COMPLETED.value

        async with session_factory() as pub_db:
            verify_res = await verify_build_index(
                pub_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                build_uid=build_uid,
                worker_owner=resolved_worker_id,
                expected_epoch=epoch,
                proof=proof,
                clock=clock,
                auto_commit=False,
            )
            if not verify_res.applied and verify_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
                await pub_db.rollback()
                raise WorkerFencedError(f"verify_build_rejected:{verify_res.reason}")

            publish_res = await publish_verified_build(
                pub_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                build_uid=build_uid,
                worker_owner=resolved_worker_id,
                expected_epoch=epoch,
                outcome=final_outcome,
                docpack_object_key=docpack_object_key,
                warnings=all_warnings,
                actor=resolved_worker_id,
                clock=clock,
                auto_commit=False,
            )
            if publish_res.applied or publish_res.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT:
                await sync_document_relations_in_tx(
                    pub_db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    build_uid=build_uid,
                    std_series_key=dom.std_series_key,
                    std_year=dom.std_year,
                    is_draft=bool(dom.is_draft),
                    relations=list(dom.relations or []),
                    effective_date=doc_effective_date,
                    clock=clock,
                )
                await pub_db.commit()
            else:
                await pub_db.rollback()
        if not publish_res.applied and publish_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
            raise WorkerFencedError(f"publish_build_rejected:{publish_res.reason}")

        await publish_ingest_run_terminal_notification(run_uid, IngestRunStatus.SUCCEEDED.value)

        # ACTIVE 发布落库后非阻塞派发 P2 通用结构候选词库抽取（任何延迟或异常严禁阻塞或回滚已发布的 ACTIVE 构建）
        if post_publish_lexicon_hook is not None:
            try:
                hook_result = post_publish_lexicon_hook(tenant_id, kb_id, doc_uid, build_uid)
                if inspect.isawaitable(hook_result):
                    await hook_result
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    f"文档发布后派发 P2 候选词库抽取失败（已忽略，不影响 ACTIVE 发布）: "
                    f"tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, build_uid={build_uid}, err={exc}",
                )

        return {
            "status": "completed",
            "outcome": final_outcome.value,
            "warnings": all_warnings,
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "epoch": epoch,
            "doc_version": doc_version,
            "generation": generation,
            "chunk_count": len(chunks),
            "table_count": len(table_payloads),
            "page_numbers": page_numbers,
            "ingest_status": final_ingest_status,
            "run_status": IngestRunStatus.SUCCEEDED.value,
            "docpack_object_key": docpack_object_key,
            "parquet_object_keys": parquet_keys,
            "manifest": build_manifest,
            "heartbeat_count": heartbeat_count,
            "checkpoint_metrics": checkpoint_store.metrics(),
        }
    except WorkerFencedError as exc:
        await _compensate_uncommitted_objects()
        logger.warning(f"Worker 围栏中止执行: run_uid={run_uid}, epoch={epoch}, reason={exc.reason}")
        return {
            "status": "fenced",
            "reason": exc.reason,
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "epoch": epoch,
            "heartbeat_count": heartbeat_count,
        }
    except RunCancelledError as exc:
        await _compensate_uncommitted_objects()
        logger.info(f"Worker 检测到协作取消信号并停止写入: run_uid={run_uid}, epoch={epoch}, detail={exc.detail}")
        return {
            "status": "cancelled",
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "epoch": epoch,
            "run_status": IngestRunStatus.CANCELLED.value,
            "heartbeat_count": heartbeat_count,
        }
    except (TransientIngestError, QoSDeferred) as exc:
        error_code = exc.error_code if isinstance(exc, TransientIngestError) else f"QOS_{exc.reason.upper()}"
        detail = exc.detail if isinstance(exc, TransientIngestError) else str(exc)
        await _compensate_uncommitted_objects()
        async with session_factory() as fail_db:
            await report_transient_failure(
                fail_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                worker_owner=resolved_worker_id,
                expected_epoch=epoch,
                expected_build_uid=build_uid,
                error_code=error_code,
                error_detail=detail,
                retry_delay_seconds=exc.retry_delay_seconds if isinstance(exc, TransientIngestError) else exc.retry_after_seconds,
                actor=resolved_worker_id,
                clock=clock,
                auto_commit=True,
            )
        return {
            "status": "retry_wait",
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "epoch": epoch,
            "run_status": IngestRunStatus.RETRY_WAIT.value,
            "error_code": error_code,
        }
    except (PermanentIngestError, QoSWeightError, CustomException) as exc:
        if isinstance(exc.__cause__, RunCancelledError) or isinstance(exc.__context__, RunCancelledError) or await _is_cancelled_or_fenced():
            await _compensate_uncommitted_objects()
            detail_msg = (
                exc.__cause__.detail
                if isinstance(exc.__cause__, RunCancelledError)
                else exc.__context__.detail
                if isinstance(exc.__context__, RunCancelledError)
                else str(exc)
            )
            logger.info(f"Worker 检测到协作取消信号并停止写入: run_uid={run_uid}, epoch={epoch}, detail={detail_msg}")
            return {
                "status": "cancelled",
                "doc_uid": doc_uid,
                "run_uid": run_uid,
                "build_uid": build_uid,
                "epoch": epoch,
                "run_status": IngestRunStatus.CANCELLED.value,
                "heartbeat_count": heartbeat_count,
            }
        await _compensate_uncommitted_objects()
        if isinstance(exc, PermanentIngestError):
            err_code = exc.error_code
        elif isinstance(exc, QoSWeightError):
            err_code = "QOS_WEIGHT_EXCEEDS_CAPACITY"
        else:
            err_code = f"HTTP_{exc.status_code}"
        err_detail = exc.detail if isinstance(exc, (PermanentIngestError, CustomException)) else str(exc)
        async with session_factory() as fail_db:
            await fail_run_permanently(
                fail_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid=run_uid,
                worker_owner=resolved_worker_id,
                expected_epoch=epoch,
                expected_build_uid=build_uid,
                error_code=err_code,
                error_detail=str(err_detail)[:2000],
                stage=progress_state.stage,
                actor=resolved_worker_id,
                clock=clock,
                auto_commit=True,
            )
        return {
            "status": "failed",
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "epoch": epoch,
            "run_status": IngestRunStatus.FAILED.value,
            "error_code": err_code,
        }
    except Exception:
        await _compensate_uncommitted_objects()
        await record_unhandled_worker_crash(
            session_factory,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            run_uid=run_uid,
            clock=clock,
        )
        raise
    finally:
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task
        if owned_gateway is not None:
            await owned_gateway.close()
        if vision_registry is None:
            await active_vision.aclose()
        if owns_storage:
            await storage.close()


__all__ = [
    "CHECKPOINT_SCHEMA_VERSION",
    "DEFAULT_CANCEL_CHECK_CACHE_TTL_SECONDS",
    "DEFAULT_HEARTBEAT_INTERVAL_SECONDS",
    "DEFAULT_LEASE_TTL_SECONDS",
    "MAX_WINDOW_PAGES_HARD_LIMIT",
    "BuildCheckpointStore",
    "CheckpointBinding",
    "PermanentIngestError",
    "PostPublishLexiconHook",
    "TransientIngestError",
    "WorkerClientPool",
    "WorkerFencedError",
    "build_isolated_checkpoint_key",
    "close_worker_client_pool",
    "get_worker_client_pool",
    "record_unhandled_worker_crash",
    "reset_worker_client_pool_after_fork",
    "run_ingest_worker_job",
]
