# -*- coding: utf-8 -*-
"""PR36 验收与对抗反例测试：MCP 三集合授权代数（T ⊆ C ⊆ A）与跨库自治召回/单次全局精排/单次全局打包架构。"""

from __future__ import annotations

import asyncio
import copy
import inspect
import json
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import compute_gateway_hmac_signature
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import (
    AuthMode,
    DocReferenceStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    OntologyReviewStatus,
)
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qos import (
    CompartmentCircuitBreaker,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridSearchBatchResult, VectorCollectionTarget
from app.main import create_app
from app.models.access import KbCredential
from app.models.document import KbActivePointer, KbDocBuild, KbDocument
from app.models.lineage import KbDocReference
from app.models.ontology import KbConcept, KbOntologyProcess
from app.models.release import KbBinding, KbRelease
from app.pipelines.contracts import ChunkRecord, DocVisibilitySnapshot, RecallHit
from app.pipelines.templates import DEFAULT_LEXICAL_RETRIEVE_PIPELINE, DEFAULT_RELEASE_DEFINITION
from app.profiles.policies import POLICY_FORBID_REMOTE_RERANK, POLICY_REQUIRE_REMOTE_RERANK
from app.retrieval.citations import validate_and_pack_evidence
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf
from app.services.access import create_api_credential, revoke_api_credential
from app.services.catalog import create_knowledge_base
from app.services.evidence import search as evidence_search_module
from app.services.evidence.search import execute_multi_kb_retrieval
from app.services.mcp_service import McpConnectionScope, McpInvalidParamsError, resolve_mcp_request_kb_scope
from app.services.publication.indexer import build_chunk_doc_id
from app.utils.deadline import RequestDeadline
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore
from tests.fakes.docpack_helper import index_test_chunks, write_test_docpack
from tests.fakes.embedding_fake import deterministic_unit_vector


def _make_settings(**overrides: Any) -> BaseConfig:
    """构造 PR36 离线隔离测试配置。"""
    defaults: dict[str, Any] = {
        "ENV": "test",
        "SECRET_KEY": "pr36-test-secret",
        "MCP_CURSOR_SECRET": "pr36-cursor-secret",
        "QDRANT_ENABLED": False,
        "QDRANT_URL": "",
        "REDIS_ENABLED": False,
        "MODEL_GATEWAY_BASE_URL": "",
        "MODEL_EMBEDDING_DIMENSIONS": 1024,
        "MCP_WILDCARD_MAX_KBS": 16,
        "RETRIEVE_MULTI_KB_MAX_CONCURRENCY": 4,
    }
    defaults.update(overrides)
    return BaseConfig(**defaults)


def _rpc_post(
    client: TestClient,
    *,
    path: str = "/mcp",
    headers: dict[str, str],
    method: str = "tools/call",
    params: dict[str, Any] | None = None,
    req_id: int | str = 1,
) -> httpx.Response:
    """向 MCP 端点发送 JSON-RPC 2.0 请求并返回原始 HTTP 响应。"""
    merged_headers = {"Accept": "application/json, text/event-stream", **headers}
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        body["params"] = params
    return client.post(path, headers=merged_headers, json=body)


class _CountingGateway(DeterministicEmbeddingGateway):
    """统计 embeddings 与 rerank 调用次数的确定性模型网关替身，支持故障注入与中段回调。"""

    def __init__(
        self,
        *,
        dimensions_by_model: dict[str, int] | None = None,
        fail_rerank_with: Exception | None = None,
        malformed_rerank: bool = False,
        on_rerank_hook: Any = None,
        embed_delay_seconds: float = 0.0,
        rerank_delay_seconds: float = 0.0,
        custom_rerank_scores: Any = None,
    ) -> None:
        super().__init__(dimensions=1024, model_name="shared-embed-v1")
        self.dimensions_by_model = dict(dimensions_by_model or {})
        self.fail_rerank_with = fail_rerank_with
        self.malformed_rerank = malformed_rerank
        self.on_rerank_hook = on_rerank_hook
        self.embed_delay_seconds = embed_delay_seconds
        self.rerank_delay_seconds = rerank_delay_seconds
        self.custom_rerank_scores = custom_rerank_scores
        self.embed_calls: list[dict[str, Any]] = []
        self.rerank_calls: list[dict[str, Any]] = []

    async def embeddings(
        self,
        payload: dict[str, Any],
        *args: Any,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """按请求模型名返回对应维度的确定性向量并记录调用。"""
        if self.embed_delay_seconds > 0:
            await asyncio.sleep(self.embed_delay_seconds)
        model = str(payload.get("model") or self.model_name)
        raw_input = payload.get("input", [])
        inputs = [str(raw_input)] if isinstance(raw_input, str) else [str(item) for item in raw_input]
        self.embed_calls.append({"model": model, "input": list(inputs)})
        dim = self.dimensions_by_model.get(model, self.dimensions)
        return {
            "object": "list",
            "model": model,
            "data": [{"object": "embedding", "index": idx, "embedding": deterministic_unit_vector(text, dim=dim)} for idx, text in enumerate(inputs)],
        }

    async def rerank(
        self,
        payload: dict[str, Any],
        *args: Any,
        diagnostics_sink: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """记录全局精排调用，支持异步中段钩子、异常注入与畸形响应注入。"""
        if self.rerank_delay_seconds > 0:
            await asyncio.sleep(self.rerank_delay_seconds)
        self.rerank_calls.append(copy.deepcopy(payload))
        if self.on_rerank_hook is not None:
            hook_res = self.on_rerank_hook(payload)
            if asyncio.iscoroutine(hook_res):
                await hook_res
        if self.fail_rerank_with is not None:
            if diagnostics_sink is not None:
                diagnostics_sink["skip_reason"] = getattr(self.fail_rerank_with, "reason", "remote_error")
                diagnostics_sink["actual_ms"] = 12.0
            raise self.fail_rerank_with
        if self.malformed_rerank:
            if diagnostics_sink is not None:
                diagnostics_sink["actual_ms"] = 5.0
            # 缺索引触发 A-05 完整性门禁回退
            return {"results": [{"index": 0, "relevance_score": 0.99}]}
        if self.custom_rerank_scores is not None:
            if diagnostics_sink is not None:
                diagnostics_sink["actual_ms"] = 4.0
            docs = list(payload.get("documents") or [])
            return {
                "results": [{"index": idx, "relevance_score": float(self.custom_rerank_scores(idx, doc))} for idx, doc in enumerate(docs)],
            }
        return await super().rerank(payload, *args, diagnostics_sink=diagnostics_sink, **kwargs)


class _AffineDenseOverrideVectorStore(InMemoryHybridVectorStore):
    """允许按 KB 覆写原始稠密相似度分数的混合向量存储替身，用于构造正仿射噪声对抗反例。"""

    def __init__(
        self,
        *,
        dense_overrides: dict[str, list[tuple[str, float]]] | None = None,
        sparse_overrides: dict[str, list[tuple[str, float]]] | None = None,
        search_delay_seconds: float = 0.0,
    ) -> None:
        super().__init__()
        self.dense_overrides = dict(dense_overrides or {})
        self.sparse_overrides = dict(sparse_overrides or {})
        self.search_delay_seconds = search_delay_seconds

    async def search_hybrid(
        self,
        target: VectorCollectionTarget,
        *,
        dense_vector: Sequence[float] | None,
        sparse_vector: Mapping[int, float] | None,
        limit: int,
        tag_filters: Sequence[str] = (),
        exclude_build_uids: Sequence[str] = (),
    ) -> HybridSearchBatchResult:
        if self.search_delay_seconds > 0:
            await asyncio.sleep(self.search_delay_seconds)
        base = await super().search_hybrid(
            target,
            dense_vector=dense_vector,
            sparse_vector=sparse_vector,
            limit=limit,
            tag_filters=tag_filters,
            exclude_build_uids=exclude_build_uids,
        )
        dense_hits = (
            list(self.dense_overrides[target.kb_id])[:limit] if (dense_vector is not None and target.kb_id in self.dense_overrides) else base.dense_hits
        )
        sparse_hits = list(self.sparse_overrides[target.kb_id])[:limit] if (sparse_vector and target.kb_id in self.sparse_overrides) else base.sparse_hits
        return HybridSearchBatchResult(dense_hits=dense_hits, sparse_hits=sparse_hits)


async def _seed_kb_release(
    session: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str = "rel-pr36@1",
    definition_json: dict[str, Any] | None = None,
    embedding_model: str = "shared-embed-v1",
    embedding_dim: int = 1024,
    allow_lexical_fallback: bool = True,
    generation: int = 1,
) -> None:
    """在隔离数据库中为知识库写入不可变发布定义与生效绑定。"""
    definition = copy.deepcopy(definition_json or DEFAULT_RELEASE_DEFINITION)
    contract = copy.deepcopy(definition.get("index_contract") or DEFAULT_RELEASE_DEFINITION["index_contract"])
    contract["vector_provider"] = "qdrant"
    contract["allow_lexical_fallback"] = allow_lexical_fallback
    contract["embedding"] = {
        **(contract.get("embedding") or {}),
        "model": embedding_model,
        "dimensions": embedding_dim,
        "metric": "cosine",
    }
    definition["index_contract"] = contract

    session.add(
        KbRelease(
            tenant_id=tenant_id,
            kb_id=kb_id,
            release_code=release_code,
            release_version=1,
            compiled_digest=deterministic_uuid5("digest", tenant_id, kb_id, release_code),
            definition_json=definition,
            index_contract_json=contract,
            dependency_lock_json={"operator_pack": "builtin@1.0.0"},
            release_status="ACTIVE",
            creator="test",
            is_deleted=0,
            status=1,
        ),
    )
    session.add(
        KbBinding(
            tenant_id=tenant_id,
            kb_id=kb_id,
            active_release_code=release_code,
            active_generation=generation,
            revision=1,
            is_deleted=0,
            status=1,
        ),
    )


async def _seed_doc_with_chunks(
    session: AsyncSession,
    *,
    storage: RustFSClient,
    vector_store: InMemoryHybridVectorStore,
    tenant_id: str,
    kb_id: str,
    title: str,
    chunks_text: list[str],
    doc_uid: str | None = None,
    build_uid: str | None = None,
    doc_version: int = 1,
    generation: int = 1,
    doc_year: int | None = 2025,
    std_code: str | None = None,
    tag_facets: list[str] | None = None,
    embedding_model: str = "shared-embed-v1",
    embedding_dim: int = 1024,
) -> tuple[str, str, list[str]]:
    """写入文档、构建、指针、DocPack、PG 证据行与 Qdrant 向量点，返回 ``(doc_uid, build_uid, point_ids)``。"""
    resolved_doc_uid = doc_uid or generate_uuid7()
    resolved_build_uid = build_uid or generate_uuid7()
    facets = list(tag_facets or [f"kb:{kb_id}"])

    chunks: list[ChunkRecord] = []
    point_ids: list[str] = []
    for idx, text in enumerate(chunks_text):
        chunk_uid = deterministic_uuid5("chunk", tenant_id, kb_id, resolved_doc_uid, resolved_build_uid, idx)
        point_ids.append(build_chunk_doc_id(resolved_build_uid, idx))
        chunks.append(
            ChunkRecord(
                chunk_uid=chunk_uid,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=resolved_doc_uid,
                doc_version=doc_version,
                build_uid=resolved_build_uid,
                chunk_index=idx,
                node_id=f"sec-{idx + 1}",
                parent_node_id=None,
                doc_title=title,
                heading_path=f"{title} > 第{idx + 1}条",
                chunk_text=text,
                raw_text=text,
                page_start=idx + 1,
                std_code=std_code,
                doc_year=doc_year,
                tag_facets=facets,
                prov_boxes=[],
                token_count=max(8, len(text) // 2),
                dense_vector=deterministic_unit_vector(text, dim=embedding_dim),
            ),
        )

    docpack_key = await write_test_docpack(
        storage,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=resolved_doc_uid,
        doc_version=doc_version,
        build_uid=resolved_build_uid,
        chunks=chunks,
    )
    await index_test_chunks(
        vector_store,
        tenant_id=tenant_id,
        kb_id=kb_id,
        chunks=chunks,
        generation=generation,
        dim=embedding_dim,
        db=session,
    )
    session.add(
        KbDocument(
            doc_uid=resolved_doc_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            client_doc_id=f"cid-{kb_id}-{resolved_doc_uid}",
            title=title,
            mime_type="text/markdown",
            std_series_key=std_code,
            std_year=doc_year,
            doc_sha256="a" * 64,
            latest_version=doc_version,
            active_version=doc_version,
            active_build_uid=resolved_build_uid,
            lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
            ingest_status=DocumentIngestStatus.COMPLETED.value,
            raw_object_key=f"raw/{kb_id}/{resolved_doc_uid}.md",
            docpack_object_key=docpack_key,
        ),
    )
    session.add(
        KbDocBuild(
            build_uid=resolved_build_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=resolved_doc_uid,
            doc_version=doc_version,
            generation=generation,
            release_code="rel-pr36@1",
            raw_object_key=f"raw/{kb_id}/{resolved_doc_uid}.md",
            docpack_object_key=docpack_key,
            chunk_count=len(chunks),
            manifest_json={"normalized_facets": facets, "page_numbers": [1]},
        ),
    )
    session.add(
        KbActivePointer(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=resolved_doc_uid,
            generation=generation,
            active_doc_version=doc_version,
            active_build_uid=resolved_build_uid,
        ),
    )
    return (resolved_doc_uid, resolved_build_uid, point_ids)


# ---------------------------------------------------------------------------
# PR36-AC01: Connection Auth & Three-Set Algebra (T ⊆ C ⊆ A)
# ---------------------------------------------------------------------------


def test_pr36_ac01_forwarded_headers_omit_kb_id_url_multi_kb_and_boundary_rejections(isolated_db: Path) -> None:
    """PR36-AC01: 省略 X-KB-ID 不误报 403、?kb_ids= 不丢库、单库凭据保默认、冲突/空列表/混 */越权全拦截。"""
    del isolated_db
    tenant_id = "tenant-pr36-ac01"
    settings = _make_settings(
        AUTH_MODE=AuthMode.DEV_PASSTHROUGH,
    )
    fake_vs = InMemoryHybridVectorStore()
    gw = _CountingGateway()

    async def _seed() -> None:
        storage = RustFSClient.from_settings(settings)
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("hr_kb", "legal_kb", "fin_kb"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id)
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="hr_kb",
                title="HR 休假制度",
                chunks_text=["AC01_SHARED_POLICY 员工年假审批与人事合规规则说明。"],
            )
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="legal_kb",
                title="法务合同审查规范",
                chunks_text=["AC01_SHARED_POLICY 合同法务条款审查与签署授权标准。"],
            )
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="fin_kb",
                title="财务报销机密制度",
                chunks_text=["AC01_SHARED_POLICY 财务预算审批与报销风控细则。"],
            )
            await session.commit()

    asyncio.run(_seed())

    # 1. DEV_PASSTHROUGH: 仅传 X-Authorized-KB-IDs: hr_kb,legal_kb 而省略 X-KB-ID -> 不误 403 且检索两库
    app = create_app(settings)
    with TestClient(app) as client:
        app.state.vector_store = fake_vs
        app.state.model_gateway = gw

        resp = _rpc_post(
            client,
            headers={
                "X-Tenant-ID": tenant_id,
                "X-Authorized-KB-IDs": "hr_kb,legal_kb",
            },
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY", "top_k": 6}},
            req_id=101,
        )
        assert resp.status_code == 200, resp.text
        sc = resp.json()["result"]["structuredContent"]
        assert resp.json()["result"]["isError"] is False
        assert sc["kb_ids"] == ["hr_kb", "legal_kb"]
        assert {h["kb_id"] for h in sc["hits"]} == {"hr_kb", "legal_kb"}

        # 显式传入不在 A 中的 X-KB-ID -> HTTP 403 / 40301
        bad_hdr = _rpc_post(
            client,
            headers={
                "X-Tenant-ID": tenant_id,
                "X-KB-ID": "fin_kb",
                "X-Authorized-KB-IDs": "hr_kb,legal_kb",
            },
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=102,
        )
        assert bad_hdr.status_code == 403
        assert bad_hdr.json()["code"] == 40301

        # 显式传入空 X-Authorized-KB-IDs -> HTTP 403 / 40301
        empty_auth_hdr = _rpc_post(
            client,
            headers={
                "X-Tenant-ID": tenant_id,
                "X-Authorized-KB-IDs": " , ",
            },
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=103,
        )
        assert empty_auth_hdr.status_code == 403
        assert empty_auth_hdr.json()["code"] == 40301

        # 2. URL ?kb_ids=hr_kb,legal_kb 且工具省略 kb_ids -> 完整保留两库，绝不静默丢弃 legal_kb
        url_multi = _rpc_post(
            client,
            path="/mcp?kb_ids=hr_kb,legal_kb",
            headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "hr_kb,legal_kb,fin_kb"},
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY", "top_k": 6}},
            req_id=104,
        )
        assert url_multi.status_code == 200, url_multi.text
        sc_multi = url_multi.json()["result"]["structuredContent"]
        assert sc_multi["kb_ids"] == ["hr_kb", "legal_kb"]
        assert {h["kb_id"] for h in sc_multi["hits"]} == {"hr_kb", "legal_kb"}

        # 越出连接收窄集合 C（fin_kb ∈ A 但 fin_kb ∉ C）-> 整次拒绝 isError=True + status_code=403
        exceed_c = _rpc_post(
            client,
            path="/mcp?kb_ids=hr_kb,legal_kb",
            headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "hr_kb,legal_kb,fin_kb"},
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY", "kb_ids": ["hr_kb", "fin_kb"]}},
            req_id=105,
        )
        assert exceed_c.status_code == 200
        assert exceed_c.json()["result"]["isError"] is True
        assert exceed_c.json()["result"]["structuredContent"]["status_code"] == 403
        assert exceed_c.json()["result"]["structuredContent"]["custom_code"] == 40301

        # 3. URL 参数冲突、全空白、混传 * -> HTTP 400 / 40001
        for bad_path in (
            "/mcp?kb_id=hr_kb&kb_ids=hr_kb,legal_kb",
            "/mcp?kb_ids=%20,%20",
            "/mcp?kb_id=%20%20",
            "/mcp?kb_ids=*,hr_kb",
        ):
            bad_url = _rpc_post(
                client,
                path=bad_path,
                headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "hr_kb,legal_kb"},
                params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
                req_id=106,
            )
            assert bad_url.status_code == 400, f"{bad_path} expected 400, got {bad_url.status_code}"
            assert bad_url.json()["code"] == 40001

        # 4. 工具层非法 kb_ids：空列表 []、空白项、混传 * 与具体 ID、超过 16 项 -> JSON-RPC -32602
        for bad_kb_ids in (
            [],
            ["hr_kb", "   "],
            ["*", "hr_kb"],
            [f"kb-{i}" for i in range(17)],
        ):
            bad_args_resp = _rpc_post(
                client,
                headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "*"},
                params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY", "kb_ids": bad_kb_ids}},
                req_id=107,
            )
            assert bad_args_resp.status_code == 200
            payload = bad_args_resp.json()
            assert "error" in payload, f"Expected error for {bad_kb_ids}, got {payload}"
            assert payload["error"]["code"] == -32602, f"Expected -32602 for {bad_kb_ids}, got {payload}"

        # 非通配连接工具显式传 ["*"] -> 403 / 40301
        wild_denied = _rpc_post(
            client,
            headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "hr_kb,legal_kb"},
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY", "kb_ids": ["*"]}},
            req_id=108,
        )
        assert wild_denied.status_code == 200
        assert wild_denied.json()["result"]["isError"] is True
        assert wild_denied.json()["result"]["structuredContent"]["status_code"] == 403

    # 5. SERVICE_TOKEN 模式：网关令牌透传省略 X-KB-ID + 绑定凭据（单库绑定 vs 无单库绑定）+ 越权 URL 403
    svc_creds = json.dumps(
        {
            "tok-multi-unbound": {
                "tenant_id": tenant_id,
                "authorized_kb_ids": ["hr_kb", "legal_kb"],
                "allow_historical": False,
            },
            "tok-single-bound": {
                "tenant_id": tenant_id,
                "kb_id": "hr_kb",
                "authorized_kb_ids": ["hr_kb", "legal_kb"],
                "allow_historical": False,
            },
        },
    )
    svc_app = create_app(
        _make_settings(
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_GATEWAY_TOKEN="gw-pr36-tok",
            AUTH_SERVICE_CREDENTIALS_JSON=svc_creds,
        ),
    )
    with TestClient(svc_app) as client:
        svc_app.state.vector_store = fake_vs
        svc_app.state.model_gateway = gw

        # 网关令牌省略 X-KB-ID
        gw_resp = _rpc_post(
            client,
            headers={
                "Authorization": "Bearer gw-pr36-tok",
                "X-Tenant-ID": tenant_id,
                "X-Authorized-KB-IDs": "hr_kb,legal_kb",
            },
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=109,
        )
        assert gw_resp.status_code == 200
        assert gw_resp.json()["result"]["structuredContent"]["kb_ids"] == ["hr_kb", "legal_kb"]

        # 多库无单库绑定凭据省略 kb_ids -> T = A
        unbound_resp = _rpc_post(
            client,
            headers={"Authorization": "Bearer tok-multi-unbound"},
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=110,
        )
        assert unbound_resp.status_code == 200
        assert unbound_resp.json()["result"]["structuredContent"]["kb_ids"] == ["hr_kb", "legal_kb"]

        # 单库绑定凭据省略 kb_ids -> 仅查绑定的 default_kb_id
        bound_resp = _rpc_post(
            client,
            headers={"Authorization": "Bearer tok-single-bound"},
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=111,
        )
        assert bound_resp.status_code == 200
        assert bound_resp.json()["result"]["structuredContent"]["kb_ids"] == ["hr_kb"]

        # URL 越权含 fin_kb -> 整次 HTTP 403 / 40301
        url_forbid = _rpc_post(
            client,
            path="/mcp?kb_ids=hr_kb,fin_kb",
            headers={"Authorization": "Bearer tok-multi-unbound"},
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=112,
        )
        assert url_forbid.status_code == 403
        assert url_forbid.json()["code"] == 40301

    # 6. GATEWAY_HMAC 模式：省略 X-KB-ID 携带 X-Authorized-KB-IDs: hr_kb,legal_kb 放行并查两库
    hmac_secret = "pr36-hmac-secret-key"
    hmac_app = create_app(
        _make_settings(
            AUTH_MODE=AuthMode.GATEWAY_HMAC,
            AUTH_GATEWAY_HMAC_SECRET=hmac_secret,
        ),
    )
    with TestClient(hmac_app) as client:
        hmac_app.state.vector_store = fake_vs
        hmac_app.state.model_gateway = gw
        now_ts = int(time.time())
        sig = compute_gateway_hmac_signature(
            secret=hmac_secret,
            timestamp=now_ts,
            tenant_id=tenant_id,
            kb_id=settings.KB_DEFAULT_KB_ID,
            authorized_kb_ids=["hr_kb", "legal_kb"],
            allow_historical=False,
            principal_id="gw-agent",
            role="retrieve_only",
            method="POST",
            path="/mcp",
        )
        hmac_resp = _rpc_post(
            client,
            headers={
                "X-Tenant-ID": tenant_id,
                "X-Authorized-KB-IDs": "hr_kb,legal_kb",
                "X-Principal-ID": "gw-agent",
                "X-Principal-Role": "retrieve_only",
                "X-Gateway-Timestamp": str(now_ts),
                "X-Gateway-Signature": sig,
            },
            params={"name": "kb_search", "arguments": {"query": "AC01_SHARED_POLICY"}},
            req_id=113,
        )
        assert hmac_resp.status_code == 200, hmac_resp.text
        assert hmac_resp.json()["result"]["structuredContent"]["kb_ids"] == ["hr_kb", "legal_kb"]

    # 直接单元测试 resolve_mcp_request_kb_scope 返回结构化 McpConnectionScope
    conn = resolve_mcp_request_kb_scope(
        default_kb_id="hr_kb",
        authorized_kb_ids=frozenset({"hr_kb", "legal_kb", "fin_kb"}),
        auth_mode=AuthMode.SERVICE_TOKEN,
        has_explicit_authorized_header=True,
        query_kb_ids="legal_kb,hr_kb",
    )
    assert isinstance(conn, McpConnectionScope)
    assert conn.scoped_kb_ids == ("hr_kb", "legal_kb")
    assert conn.authorized_kb_ids == frozenset({"hr_kb", "legal_kb"})
    assert conn.is_wildcard is False


# ---------------------------------------------------------------------------
# PR36-AC02: Wildcard * Bounded Discovery (0 / 3 / 17 KBs) & Permutation Invariance
# ---------------------------------------------------------------------------


def test_pr36_ac02_wildcard_bounded_discovery_zero_three_seventeen_and_permutation_invariance(isolated_db: Path) -> None:
    """PR36-AC02: * 通配 0 库返回空（不回退 default）、3 库全查、17 库触发 LIMIT 17 溢出引导 kb_list_kbs，且 kb_ids 排列严格不变。"""
    del isolated_db
    settings = _make_settings(MCP_WILDCARD_MAX_KBS=16)
    fake_vs = InMemoryHybridVectorStore()
    gw = _CountingGateway()

    t_empty = "tenant-ac02-empty"
    t_three = "tenant-ac02-three"
    t_seventeen = "tenant-ac02-seventeen"

    async def _seed() -> None:
        storage = RustFSClient.from_settings(settings)
        async with db_session.AsyncSessionLocal() as session:
            # 3-KB 租户
            for kb_id, sentence in (
                ("kb-01", "AC02_PERM_QUERY 第一号知识库核心规程条款。"),
                ("kb-02", "AC02_PERM_QUERY 第二号知识库安全审计规范。"),
                ("kb-03", "AC02_PERM_QUERY 第三号知识库容灾切换流程。"),
            ):
                await _seed_kb_release(session, tenant_id=t_three, kb_id=kb_id)
                await _seed_doc_with_chunks(
                    session,
                    storage=storage,
                    vector_store=fake_vs,
                    tenant_id=t_three,
                    kb_id=kb_id,
                    title=f"{kb_id} 规范",
                    chunks_text=[sentence],
                )
            # 17-KB 租户（恰好超过 16 上限，触发 LIMIT 17）
            for idx in range(1, 18):
                await create_knowledge_base(
                    session,
                    tenant_id=t_seventeen,
                    kb_id=f"kb-many-{idx:02d}",
                    name=f"知识库 {idx:02d}",
                )
            await session.commit()

    asyncio.run(_seed())

    app = create_app(settings)
    with TestClient(app) as client:
        app.state.vector_store = fake_vs
        app.state.model_gateway = gw

        # 1. 0 库租户 * 通配省略目标 -> 诚实返回空结果，零回退 default-kb，零 Qdrant 检索
        fake_vs.search_history.clear()
        empty_resp = _rpc_post(
            client,
            headers={"X-Tenant-ID": t_empty, "X-Authorized-KB-IDs": "*"},
            params={"name": "kb_search", "arguments": {"query": "任何查询"}},
            req_id=201,
        )
        assert empty_resp.status_code == 200
        empty_sc = empty_resp.json()["result"]["structuredContent"]
        assert empty_resp.json()["result"]["isError"] is False
        assert empty_sc["kb_ids"] == []
        assert empty_sc["hits"] == []
        assert empty_sc["citations"] == []
        assert fake_vs.search_history == []

        # 2. 3 库租户 * 通配省略目标 -> 全部 3 库被发现并检索
        three_resp = _rpc_post(
            client,
            headers={"X-Tenant-ID": t_three, "X-Authorized-KB-IDs": "*"},
            params={"name": "kb_search", "arguments": {"query": "AC02_PERM_QUERY", "top_k": 8}},
            req_id=202,
        )
        assert three_resp.status_code == 200
        three_sc = three_resp.json()["result"]["structuredContent"]
        assert three_sc["kb_ids"] == ["kb-01", "kb-02", "kb-03"]
        assert {h["kb_id"] for h in three_sc["hits"]} == {"kb-01", "kb-02", "kb-03"}

        # 3. 17 库租户 * 通配省略目标 -> LIMIT 17 溢出报错并引导 kb_list_kbs，零 Qdrant 扇出
        fake_vs.search_history.clear()
        overflow_resp = _rpc_post(
            client,
            headers={"X-Tenant-ID": t_seventeen, "X-Authorized-KB-IDs": "*"},
            params={"name": "kb_search", "arguments": {"query": "AC02_PERM_QUERY"}},
            req_id=203,
        )
        assert overflow_resp.status_code == 200
        overflow_json = overflow_resp.json()
        assert "error" in overflow_json
        assert overflow_json["error"]["code"] == -32602
        assert "kb_list_kbs" in overflow_json["error"]["message"]
        assert overflow_json["error"]["data"]["error_code"] == "TOO_MANY_KBS"
        assert fake_vs.search_history == []

        # 4. kb_ids 排列不变性：["kb-03", "kb-01", "kb-02"] 与 ["kb-01", "kb-02", "kb-03"] 输出完全一致
        perm_a = _rpc_post(
            client,
            headers={"X-Tenant-ID": t_three, "X-Authorized-KB-IDs": "kb-01,kb-02,kb-03"},
            params={"name": "kb_search", "arguments": {"query": "AC02_PERM_QUERY", "kb_ids": ["kb-01", "kb-02", "kb-03"], "top_k": 6}},
            req_id=204,
        ).json()["result"]["structuredContent"]
        perm_b = _rpc_post(
            client,
            headers={"X-Tenant-ID": t_three, "X-Authorized-KB-IDs": "kb-01,kb-02,kb-03"},
            params={"name": "kb_search", "arguments": {"query": "AC02_PERM_QUERY", "kb_ids": ["kb-03", "kb-01", "kb-02"], "top_k": 6}},
            req_id=205,
        ).json()["result"]["structuredContent"]
        perm_c = _rpc_post(
            client,
            headers={"X-Tenant-ID": t_three, "X-Authorized-KB-IDs": "kb-01,kb-02,kb-03"},
            params={"name": "kb_search", "arguments": {"query": "AC02_PERM_QUERY", "kb_ids": ["kb-02", "kb-03", "kb-01"], "top_k": 6}},
            req_id=206,
        ).json()["result"]["structuredContent"]
        assert perm_a == perm_b == perm_c


# ---------------------------------------------------------------------------
# PR36-AC03: 4 Same-Model KBs, Affine Noise Elimination, Embed=1 / Rerank<=1 / Pack=1
# ---------------------------------------------------------------------------


def test_pr36_ac03_four_same_model_kbs_affine_noise_and_single_global_budget(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR36-AC03: 4 同模型库仅 1 次向量化、<=1 次精排、1 次打包；正仿射噪声下无论精排成功、失败还是事前拒入，库 A 均占满 100% Top3。"""
    del isolated_db
    tenant_id = "tenant-pr36-ac03"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)

    a_points: list[str] = []
    b_points: list[str] = []
    c_points: list[str] = []
    d_points: list[str] = []
    probe_store = _AffineDenseOverrideVectorStore()

    async def _seed() -> None:
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("kb-a", "kb-b", "kb-c", "kb-d"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id, embedding_model="shared-bge-m3", embedding_dim=1024)

            _, _, p_a = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=probe_store,
                tenant_id=tenant_id,
                kb_id="kb-a",
                title="核心密钥轮换安全基线",
                chunks_text=[
                    "核心密钥轮换周期为每 90 天强制执行一次并留存审计轨迹。",
                    "高权限服务密钥轮换前须完成双活平滑切换与回滚演练。",
                    "密钥轮换完成后 24 小时内吊销旧密钥并验证全链路零残留。",
                ],
                embedding_model="shared-bge-m3",
            )
            a_points.extend(p_a)

            _, _, p_b = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=probe_store,
                tenant_id=tenant_id,
                kb_id="kb-b",
                title="园区食堂餐饮与绿化保洁须知",
                chunks_text=[
                    "园区食堂每周三供应手工水饺与时令鲜果沙拉。",
                    "办公楼大厅绿植每两周浇水修剪并清理落叶。",
                    "地下车库夜间照明按时段自动切换节能模式。",
                    "物业前台提供雨伞借用与快递代收登记服务。",
                    "会议室茶歇预约须提前一个工作日提交行政部。",
                ],
                embedding_model="shared-bge-m3",
            )
            b_points.extend(p_b)

            _, _, p_c = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=probe_store,
                tenant_id=tenant_id,
                kb_id="kb-c",
                title="差旅交通补贴说明",
                chunks_text=["出差高铁二等座与市内公共交通按实报销。", "住宿标准按城市等级分档核定。"],
                embedding_model="shared-bge-m3",
            )
            c_points.extend(p_c)

            _, _, p_d = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=probe_store,
                tenant_id=tenant_id,
                kb_id="kb-d",
                title="文具领用清单",
                chunks_text=["中性笔与便签本按季度由部门接口人统一申领。"],
                embedding_model="shared-bge-m3",
            )
            d_points.extend(p_d)
            await session.commit()

    asyncio.run(_seed())

    # 构造严格正仿射噪声 s_B = 0.25 * s_A + 0.12（若按旧方案单库 DBSF 归一化，B 库首条噪声将与 A 库真答案得分完全齐平）
    raw_a_scores = [0.94, 0.90, 0.86]
    affine_b_scores = [round(0.25 * s + 0.12, 6) for s in (0.94, 0.90, 0.86, 0.82, 0.78)]
    probe_store.dense_overrides = {
        "kb-a": list(zip(a_points, raw_a_scores, strict=True)),
        "kb-b": list(zip(b_points, affine_b_scores, strict=True)),
        "kb-c": [(c_points[0], 0.31), (c_points[1], 0.29)],
        "kb-d": [(d_points[0], 0.28)],
    }

    # 先数学验证：旧单库 DBSF 在 s_B = a*s_A + b 下会把无关库 B 首条抬到与 A 相同的分值
    dummy_chunk_a = ChunkRecord("ca", tenant_id, "kb-a", "da", 1, "ba", 0, "n", None, "t", "h", "x", "x", 1, None, None, [], [], 10)
    dummy_chunk_b = ChunkRecord("cb", tenant_id, "kb-b", "db", 1, "bb", 0, "n", None, "t", "h", "x", "x", 1, None, None, [], [], 10)
    dbsf_a, _ = fuse_adaptive_dbsf([[RecallHit(dummy_chunk_a, s, "dense") for s in raw_a_scores]])
    dbsf_b, _ = fuse_adaptive_dbsf([[RecallHit(dummy_chunk_b, s, "dense") for s in affine_b_scores[:3]]])
    assert dbsf_a[0].score == pytest.approx(dbsf_b[0].score, abs=1e-6)

    pack_calls = 0
    orig_pack = evidence_search_module.validate_and_pack_evidence

    def _spy_pack(*args: Any, **kwargs: Any) -> Any:
        nonlocal pack_calls
        pack_calls += 1
        return orig_pack(*args, **kwargs)

    monkeypatch.setattr(evidence_search_module, "validate_and_pack_evidence", _spy_pack)

    # 1. 全局 Cross-Encoder 精排成功：embed=1, rerank=1, pack=1，库 A 占满 100% Top3
    gw_ok = _CountingGateway()

    async def _run_case(gw_client: Any, *, deadline: RequestDeadline | None = None) -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-d", "kb-b", "kb-c", "kb-a"],
                query="核心密钥轮换周期与吊销",
                top_k=3,
                max_tokens=3500,
                authorized_kb_ids=frozenset({"kb-a", "kb-b", "kb-c", "kb-d"}),
                request_deadline=deadline,
                storage_client=storage,
                vector_store=probe_store,
                model_gateway=gw_client,
                settings=settings,
            )

    pack_calls = 0
    res_ok = asyncio.run(_run_case(gw_ok))
    assert len(gw_ok.embed_calls) == 1
    assert len(gw_ok.rerank_calls) == 1
    assert pack_calls == 1
    assert res_ok["_meta"]["ranking_mode"] == "global_cross_encoder"
    assert res_ok["_meta"]["degraded"] is False
    assert [ev["kb_id"] for ev in res_ok["evidences"]] == ["kb-a", "kb-a", "kb-a"]
    assert [ev["ref_id"] for ev in res_ok["evidences"]] == ["c1", "c2", "c3"]

    # 2. 全局精排畸形响应（违反 A-05 双射）-> 整池原子回退 S_base，embed=1, rerank=1, pack=1，库 A 仍占满 100% Top3
    gw_bad = _CountingGateway(malformed_rerank=True)
    pack_calls = 0
    res_fallback = asyncio.run(_run_case(gw_bad))
    assert len(gw_bad.embed_calls) == 1
    assert len(gw_bad.rerank_calls) == 1
    assert pack_calls == 1
    assert res_fallback["_meta"]["ranking_mode"] == "global_hybrid_base"
    assert res_fallback["_meta"]["degraded"] is True
    assert all(ev["channel"] != "cross_encoder" for ev in res_fallback["evidences"])
    assert [ev["kb_id"] for ev in res_fallback["evidences"]] == ["kb-a", "kb-a", "kb-a"]

    # 3. 方案 B 事前准入拒入（右删失高延迟桶）-> 零远端 /v1/rerank HTTP 调用，embed=1, rerank=0, pack=1，库 A 占满 100% Top3
    now = [500.0]
    governor = QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, clock=lambda: now[0]),
        aimd=WindowedMinRttAimd(initial_window=4, max_window=4, clock=lambda: now[0]),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=5, recovery_timeout_seconds=10.0, clock=lambda: now[0]),
        clock=lambda: now[0],
    )
    http_embed_cnt = 0
    http_rerank_cnt = 0

    def _scheme_b_handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_embed_cnt, http_rerank_cnt
        body = json.loads(request.content.decode("utf-8"))
        if request.url.path.endswith("/embeddings"):
            http_embed_cnt += 1
            inputs = body.get("input", [])
            return httpx.Response(
                200,
                json={"data": [{"index": i, "embedding": deterministic_unit_vector(str(t), dim=1024)} for i, t in enumerate(inputs)]},
            )
        http_rerank_cnt += 1
        return httpx.Response(200, json={"results": []})

    # 预先向所有可能命中的分桶灌入 900ms 超时样本，令剩余 400ms 预算触发零 HTTP capacity_rejected
    for card_bucket in ("c8", "c16", "c24", "c32"):
        for len_bucket in ("l128", "l256", "l512"):
            governor.rerank_admission.record_observation(
                ("cross-encoder-default", card_bucket, len_bucket), latency_ms=900.0, is_timeout=True, timeout_budget_ms=900.0
            )

    scheme_b_gw = ModelGatewayClient(
        base_url="http://pr36-scheme-b.internal",
        rerank_timeout_ms=1200,
        transport=httpx.MockTransport(_scheme_b_handler),
        qos_governor=governor,
    )
    pack_calls = 0
    tight_deadline = RequestDeadline.from_budgets(service_budget_ms=520, clock=lambda: now[0])
    res_rejected = asyncio.run(_run_case(scheme_b_gw, deadline=tight_deadline))
    assert http_embed_cnt == 1
    assert http_rerank_cnt == 0
    assert res_rejected["_meta"]["rerank_calls"] == 0
    assert pack_calls == 1
    assert res_rejected["_meta"]["ranking_mode"] == "global_hybrid_base"
    assert res_rejected["_meta"]["degraded"] is True
    assert res_rejected["_meta"]["rerank"]["skip_reason"] == "capacity_rejected"
    assert [ev["kb_id"] for ev in res_rejected["evidences"]] == ["kb-a", "kb-a", "kb-a"]

    # 4. 纯语义改写反例（零词法重叠 + 精排不可用）：共享全局原始稠密尺度仍令库 A 占满 100% Top3
    async def _run_paraphrase() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-a", "kb-b", "kb-c", "kb-d"],
                query="zephyr_paraphrase_zero_lexical_overlap",
                top_k=3,
                storage_client=storage,
                vector_store=probe_store,
                model_gateway=_CountingGateway(malformed_rerank=True),
                settings=settings,
            )

    res_para = asyncio.run(_run_paraphrase())
    assert [ev["kb_id"] for ev in res_para["evidences"]] == ["kb-a", "kb-a", "kb-a"]


# ---------------------------------------------------------------------------
# PR36-AC04: Heterogeneous Models, Egress Policy, Conflicts, Compound Identity,
#            Mid-Request Revocation/Version Switch, and AsyncSession Guard
# ---------------------------------------------------------------------------


def test_pr36_ac04_heterogeneous_models_policy_conflict_and_profile_validation(isolated_db: Path) -> None:
    """PR36-AC04(1)(2): 异构模型按 G 次编码 + 禁外发走 global_lexical_base；强制精排与禁外发冲突报错；不存在 Profile 报错。"""
    del isolated_db
    tenant_id = "tenant-pr36-ac04-het"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)
    fake_vs = InMemoryHybridVectorStore()

    async def _seed() -> None:
        async with db_session.AsyncSessionLocal() as session:
            # 1. kb-m1: 1024 维模型 alpha，默认允许精排
            await _seed_kb_release(
                session,
                tenant_id=tenant_id,
                kb_id="kb-m1",
                release_code="rel-m1@1",
                embedding_model="embed-alpha-1024",
                embedding_dim=1024,
            )
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-m1",
                title="数据脱敏规范",
                chunks_text=["SENSITIVE_AUDIT_RULE 生产环境个人敏感字段必须脱敏存储。"],
                embedding_model="embed-alpha-1024",
                embedding_dim=1024,
            )

            # 2. kb-m2-no-egress: 512 维模型 beta + 禁止正文外发远端精排
            no_egress_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            no_egress_def["allow_remote_rerank"] = False
            await _seed_kb_release(
                session,
                tenant_id=tenant_id,
                kb_id="kb-m2-no-egress",
                release_code="rel-m2@1",
                definition_json=no_egress_def,
                embedding_model="embed-beta-512",
                embedding_dim=512,
            )
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-m2-no-egress",
                title="内网涉密档案制度",
                chunks_text=["SENSITIVE_AUDIT_RULE 涉密数据正文严禁外发至外部精排服务。"],
                embedding_model="embed-beta-512",
                embedding_dim=512,
            )

            # 3. kb-strict-rerank: 强制要求远端精排
            strict_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            strict_def["require_remote_rerank"] = True
            await _seed_kb_release(
                session,
                tenant_id=tenant_id,
                kb_id="kb-strict-rerank",
                release_code="rel-strict@1",
                definition_json=strict_def,
                embedding_model="embed-alpha-1024",
                embedding_dim=1024,
            )
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-strict-rerank",
                title="强制精排规程",
                chunks_text=["SENSITIVE_AUDIT_RULE 必须经由精排复核。"],
                embedding_model="embed-alpha-1024",
                embedding_dim=1024,
            )

            # 4. kb-lex-only: 纯词法默认 Profile
            lex_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            lex_def["retrieve_profiles"] = {"default": DEFAULT_LEXICAL_RETRIEVE_PIPELINE}
            await _seed_kb_release(
                session,
                tenant_id=tenant_id,
                kb_id="kb-lex-only",
                release_code="rel-lex@1",
                definition_json=lex_def,
                embedding_model="embed-alpha-1024",
                embedding_dim=1024,
            )
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-lex-only",
                title="纯词法操作手册",
                chunks_text=["SENSITIVE_AUDIT_RULE 纯词法检索快速响应条款。"],
                embedding_model="embed-alpha-1024",
                embedding_dim=1024,
            )
            await session.commit()

    asyncio.run(_seed())

    gw = _CountingGateway(dimensions_by_model={"embed-alpha-1024": 1024, "embed-beta-512": 512})

    # 1. 异构模型 + 禁外发库 -> embedding=2（两模型各 1 次），rerank=0，ranking_mode=global_lexical_base
    async def _run_het() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-m1", "kb-m2-no-egress"],
                query="SENSITIVE_AUDIT_RULE 涉密数据",
                top_k=5,
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=gw,
                settings=settings,
            )

    res_het = asyncio.run(_run_het())
    assert len(gw.embed_calls) == 2
    assert {call["model"] for call in gw.embed_calls} == {"embed-alpha-1024", "embed-beta-512"}
    assert len(gw.rerank_calls) == 0
    assert res_het["_meta"]["embedding_groups"] == 2
    assert res_het["_meta"]["rerank_calls"] == 0
    assert res_het["_meta"]["ranking_mode"] == "global_lexical_base"
    assert res_het["_meta"]["remote_rerank_skipped_by_policy"] is True
    assert {ev["kb_id"] for ev in res_het["evidences"]} == {"kb-m1", "kb-m2-no-egress"}

    # 2. 混合配置（混合检索库 + 纯词法库）在无精排网关时走 global_lexical_base，embedding 仅 1 次
    gw_mix = _CountingGateway(dimensions_by_model={"embed-alpha-1024": 1024}, malformed_rerank=True)

    async def _run_mix() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-m1", "kb-lex-only"],
                query="SENSITIVE_AUDIT_RULE",
                top_k=5,
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=gw_mix,
                settings=settings,
            )

    res_mix = asyncio.run(_run_mix())
    assert len(gw_mix.embed_calls) == 1
    assert res_mix["_meta"]["ranking_mode"] == "global_lexical_base"

    # 3. 冲突组合：一库强制远端精排、另一库禁止外发 -> 明确报错 400 / 40024（且零精排调用）
    gw_conflict = _CountingGateway(dimensions_by_model={"embed-alpha-1024": 1024, "embed-beta-512": 512})

    async def _run_conflict() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-strict-rerank", "kb-m2-no-egress"],
                query="SENSITIVE_AUDIT_RULE",
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=gw_conflict,
                settings=settings,
            )

    with pytest.raises(CustomException) as exc_info:
        asyncio.run(_run_conflict())
    assert exc_info.value.status_code == 400
    assert exc_info.value.custom_code == 40024
    assert len(gw_conflict.rerank_calls) == 0

    # 4. 显式请求不存在的 Profile -> 明确报错 400 / 40020
    async def _run_bad_profile() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-m1", "kb-m2-no-egress"],
                query="SENSITIVE_AUDIT_RULE",
                profile="no-such-profile",
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=gw,
                settings=settings,
            )

    with pytest.raises(CustomException) as prof_exc:
        asyncio.run(_run_bad_profile())
    assert prof_exc.value.status_code == 400
    assert prof_exc.value.custom_code == 40020


def test_pr36_ac04_cross_kb_same_doc_uid_amendment_isolation(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR36-AC04(3): 真实库隔离 + 跨库同名 doc_uid 修订宿主复合键 (tenant_id, kb_id, doc_uid) 零串库反例。"""
    del isolated_db
    tenant_id = "tenant-pr36-ac04-same-uid"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)
    fake_vs = InMemoryHybridVectorStore()
    gw = _CountingGateway()

    async def _seed() -> tuple[str, str]:
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("kb-alpha", "kb-bravo"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id)

            alpha_uid, _, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-alpha",
                title="Alpha 2025 规范",
                chunks_text=["COLLISION_TEST_MARKER Alpha 2025 年最新生效标准条款。"],
                doc_year=2025,
                std_code="STD-SHARED-SERIES",
            )
            bravo_uid, _, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-bravo",
                title="Bravo 2020 规范",
                chunks_text=["COLLISION_TEST_MARKER Bravo 2020 年旧版业务标准条款。"],
                doc_year=2020,
                std_code="STD-SHARED-SERIES",
            )
            amend_uid, _, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-bravo",
                title="Bravo 2020 规范第1号修订单",
                chunks_text=["BRAVO_AMEND_ONLY_SECRET 修订 Bravo 2020 第1条限值参数。"],
                doc_year=2024,
            )
            session.add(
                KbDocReference(
                    tenant_id=tenant_id,
                    kb_id="kb-bravo",
                    src_doc_uid=amend_uid,
                    dst_doc_uid=bravo_uid,
                    rel_type=DocRelationType.AMENDS.value,
                    ref_status=DocReferenceStatus.ACTIVE.value,
                    dst_clause="第1条",
                ),
            )
            # 对抗性脏边：kb-bravo 指向 kb-alpha 的 doc_uid，跨库必须按 kb_id 严格隔离
            session.add(
                KbDocReference(
                    tenant_id=tenant_id,
                    kb_id="kb-bravo",
                    src_doc_uid=amend_uid,
                    dst_doc_uid=alpha_uid,
                    rel_type=DocRelationType.AMENDS.value,
                    ref_status=DocReferenceStatus.ACTIVE.value,
                    dst_clause="第1条",
                ),
            )
            await session.commit()
            return (alpha_uid, bravo_uid)

    alpha_uid, bravo_uid = asyncio.run(_seed())

    app = create_app(settings)
    with TestClient(app) as client:
        app.state.vector_store = fake_vs
        app.state.model_gateway = gw

        # Part A（真实 DB 端到端）：过滤 doc_year=2025 -> 仅库 A 命中，严禁串库携带库 B 的 AMENDS 修订单
        resp_2025 = _rpc_post(
            client,
            headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "kb-alpha,kb-bravo"},
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "COLLISION_TEST_MARKER",
                    "kb_ids": ["kb-alpha", "kb-bravo"],
                    "filters": {"doc_year": 2025},
                    "top_k": 8,
                },
            },
            req_id=401,
        )
        assert resp_2025.status_code == 200
        sc_2025 = resp_2025.json()["result"]["structuredContent"]
        assert len(sc_2025["hits"]) == 1
        assert sc_2025["hits"][0]["kb_id"] == "kb-alpha"
        assert sc_2025["hits"][0]["doc_uid"] == alpha_uid
        assert sc_2025["amends_notices"] == []
        assert all("BRAVO_AMEND_ONLY_SECRET" not in h["content"] for h in sc_2025["hits"])

        # 不过滤年份 -> 两库均命中，库 B 修订单仅标注 kb_id="kb-bravo" 且按 (kb_id, doc_uid) 去重为 1 条
        resp_all = _rpc_post(
            client,
            headers={"X-Tenant-ID": tenant_id, "X-Authorized-KB-IDs": "kb-alpha,kb-bravo"},
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "COLLISION_TEST_MARKER",
                    "kb_ids": ["kb-alpha", "kb-bravo"],
                    "top_k": 8,
                },
            },
            req_id=402,
        )
        assert resp_all.status_code == 200
        sc_all = resp_all.json()["result"]["structuredContent"]
        assert len(sc_all["amends_notices"]) == 1
        assert sc_all["amends_notices"][0]["kb_id"] == "kb-bravo"
        assert sc_all["amends_notices"][0]["amendment_of_doc_uid"] == bravo_uid

    # Part B（同名 doc_uid 精确碰撞反例）：两库拥有完全相同的 doc_uid="doc-identical-001"，仅 kb-bravo 含修订单
    # 当 kb-bravo 宿主在阶段 7 不可见而 kb-alpha 同名宿主仍存活时，复合键 (kb_id, doc_uid) 必须剔除 kb-bravo 修订单
    same_uid = "doc-identical-001"
    chunk_alpha = ChunkRecord(
        chunk_uid="chk-identical-0",
        tenant_id=tenant_id,
        kb_id="kb-alpha",
        doc_uid=same_uid,
        doc_version=1,
        build_uid="build-alpha-v1",
        chunk_index=0,
        node_id="s1",
        parent_node_id=None,
        doc_title="Alpha 同名文档",
        heading_path="Alpha > 第1条",
        chunk_text="SAME_UID_QUERY Alpha 同名宿主内容",
        raw_text="SAME_UID_QUERY Alpha 同名宿主内容",
        page_start=1,
        std_code=None,
        doc_year=2025,
        tag_facets=["kb:kb-alpha"],
        prov_boxes=[],
        token_count=20,
    )
    chunk_bravo = ChunkRecord(
        chunk_uid="chk-identical-0",
        tenant_id=tenant_id,
        kb_id="kb-bravo",
        doc_uid=same_uid,
        doc_version=2,
        build_uid="build-bravo-v2",
        chunk_index=0,
        node_id="s1",
        parent_node_id=None,
        doc_title="Bravo 同名文档",
        heading_path="Bravo > 第1条",
        chunk_text="SAME_UID_QUERY Bravo 同名宿主内容",
        raw_text="SAME_UID_QUERY Bravo 同名宿主内容",
        page_start=1,
        std_code=None,
        doc_year=2020,
        tag_facets=["kb:kb-bravo"],
        prov_boxes=[],
        token_count=20,
    )
    chunk_bravo_amend = ChunkRecord(
        chunk_uid="chk-bravo-amend-0",
        tenant_id=tenant_id,
        kb_id="kb-bravo",
        doc_uid="doc-bravo-amend-001",
        doc_version=1,
        build_uid="build-bravo-amend-v1",
        chunk_index=0,
        node_id="a1",
        parent_node_id=None,
        doc_title="Bravo 修订单",
        heading_path="Bravo 修订单 > 第1条",
        chunk_text="BRAVO_IDENTICAL_AMEND 局部修订条款",
        raw_text="BRAVO_IDENTICAL_AMEND 局部修订条款",
        page_start=1,
        std_code=None,
        doc_year=2024,
        tag_facets=["kb:kb-bravo"],
        prov_boxes=[],
        token_count=20,
    )

    # 1. validate_and_pack_evidence 复合键快照校验：即使两库 doc_uid 与 chunk_uid 完全相同，也不碰撞且成对保序严格隔离
    composite_snaps = {
        (tenant_id, "kb-alpha", same_uid): DocVisibilitySnapshot(same_uid, 1, "build-alpha-v1", DocumentLifecycleStatus.ACTIVE.value),
        (tenant_id, "kb-bravo", same_uid): DocVisibilitySnapshot(same_uid, 2, "build-bravo-v2", DocumentLifecycleStatus.ACTIVE.value),
        (tenant_id, "kb-bravo", "doc-bravo-amend-001"): DocVisibilitySnapshot(
            "doc-bravo-amend-001", 1, "build-bravo-amend-v1", DocumentLifecycleStatus.ACTIVE.value
        ),
    }
    packed_both = validate_and_pack_evidence(
        [
            RecallHit(chunk=chunk_bravo_amend, score=0.99, channel="amends_pin", protected=True, is_amendment=True, amendment_of_doc_uid=same_uid),
            RecallHit(chunk=chunk_alpha, score=0.95, channel="global_hybrid_base", protected=True),
            RecallHit(chunk=chunk_bravo, score=0.80, channel="global_hybrid_base", protected=True),
        ],
        top_k=3,
        composite_visibility_map=composite_snaps,
    )
    assert len(packed_both.evidences) == 3
    # 修订块 [0] 必须与同库 kb-bravo 宿主 [1] 紧邻成对，而不是误配 kb-alpha 的同名 doc_uid！
    assert packed_both.evidences[0]["kb_id"] == "kb-bravo"
    assert packed_both.evidences[0]["is_amendment"] is True
    assert packed_both.evidences[1]["kb_id"] == "kb-bravo"
    assert packed_both.evidences[1]["doc_uid"] == same_uid
    assert packed_both.evidences[2]["kb_id"] == "kb-alpha"
    assert packed_both.evidences[2]["doc_uid"] == same_uid

    # 2. 经完整 execute_multi_kb_retrieval 验证：kb-bravo 的同名 doc_uid 在阶段 7 失效而 kb-alpha 同名 doc_uid 存活 -> 必须剔除 kb-bravo 修订单
    class _DummyDoc:
        def __init__(self, uid: str) -> None:
            self.doc_uid = uid
            self.std_series_key = None
            self.std_year = 2025
            self.effective_date = None
            self.superseded_by_doc_uid = None

    class _DummyVis:
        def __init__(self, kb_id: str, uid: str, ver: int, buid: str) -> None:
            self.doc = _DummyDoc(uid)
            self.doc_uid = uid
            self.kb_id = kb_id
            self.active_version = ver
            self.active_build_uid = buid
            self.lifecycle_status = DocumentLifecycleStatus.ACTIVE.value

    async def _fake_hydrate(_db: Any, *, tenant_id: str, kb_id: str, point_ids: Sequence[str]) -> dict[str, ChunkRecord]:
        del tenant_id
        c = chunk_alpha if kb_id == "kb-alpha" else chunk_bravo
        return {str(pid): c for pid in point_ids}

    stage_vis_calls = {"kb-bravo": 0}

    async def _fake_vis_batch(_db: Any, *, tenant_id: str, kb_id: str, doc_uids: Any = None, **kwargs: Any) -> dict[str, Any]:
        del tenant_id, doc_uids, kwargs
        if kb_id == "kb-alpha":
            return {same_uid: _DummyVis("kb-alpha", same_uid, 1, "build-alpha-v1")}
        stage_vis_calls["kb-bravo"] += 1
        # 第 1 次（阶段 4）kb-bravo 宿主可见；第 2 次（阶段 7 最终复核）kb-bravo 宿主已删除，仅修订单文档仍活跃
        if stage_vis_calls["kb-bravo"] == 1:
            return {same_uid: _DummyVis("kb-bravo", same_uid, 2, "build-bravo-v2")}
        return {"doc-bravo-amend-001": _DummyVis("kb-bravo", "doc-bravo-amend-001", 1, "build-bravo-amend-v1")}

    async def _fake_amends(_db: Any, *, kb_id: str, **kwargs: Any) -> list[RecallHit]:
        del kwargs
        if kb_id == "kb-bravo":
            return [RecallHit(chunk=chunk_bravo_amend, score=0.99, channel="amends_pin", protected=True, is_amendment=True, amendment_of_doc_uid=same_uid)]
        return []

    same_uid_vs = _AffineDenseOverrideVectorStore(
        dense_overrides={"kb-alpha": [("pt-a", 0.92)], "kb-bravo": [("pt-b", 0.85)]},
    )
    monkeypatch.setattr(evidence_search_module, "_hydrate_evidences_from_pg", _fake_hydrate)
    monkeypatch.setattr(evidence_search_module, "query_visible_documents_batch", _fake_vis_batch)
    monkeypatch.setattr(evidence_search_module, "_collect_amends_pins", _fake_amends)

    async def _run_same_uid() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-alpha", "kb-bravo"],
                query="SAME_UID_QUERY",
                top_k=5,
                storage_client=storage,
                vector_store=same_uid_vs,
                model_gateway=gw,
                settings=settings,
            )

    res_same = asyncio.run(_run_same_uid())
    assert len(res_same["evidences"]) == 1
    assert res_same["evidences"][0]["kb_id"] == "kb-alpha"
    assert res_same["evidences"][0]["doc_uid"] == same_uid
    assert all(not ev["is_amendment"] for ev in res_same["evidences"])


def test_pr36_ac04_mid_request_version_switch_and_credential_revocation_blocked_at_delivery(isolated_db: Path) -> None:
    """PR36-AC04: 请求期间发生文档换版/删除或凭证吊销时，阶段 7 最终复核必须准确拦截，零陈旧/越权证据交付。"""
    del isolated_db
    tenant_id = "tenant-pr36-midflight"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)
    fake_vs = InMemoryHybridVectorStore()

    async def _seed() -> tuple[str, str, str, str]:
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("kb-a", "kb-b"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id)
            doc_a, build_a, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-a",
                title="A 库活跃规范 v1",
                chunks_text=["MIDFLIGHT_TOKEN Alpha 版本一原始内容。"],
            )
            doc_b, _, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-b",
                title="B 库待删规范",
                chunks_text=["MIDFLIGHT_TOKEN Bravo 待删除内容。"],
            )
            cred = await create_api_credential(
                session,
                tenant_id=tenant_id,
                name="midflight-cred",
                scope="retrieve_only",
                authorized_kb_ids=["kb-a", "kb-b"],
            )
            await session.commit()
            return (doc_a, build_a, doc_b, str(cred["credential_uid"]))

    doc_a_uid, build_a_v1, doc_b_uid, cred_uid = asyncio.run(_seed())

    # 1. 请求期（阶段 6 精排执行中）发生 doc_a 换版至 v2 且 doc_b 软删除 -> 阶段 7 全部拦截，零陈旧构建交付
    async def _mutate_versions_mid_request(_payload: dict[str, Any]) -> None:
        new_build_v2 = generate_uuid7()
        async with db_session.AsyncSessionLocal() as other_session:
            await other_session.execute(
                update(KbDocument)
                .where(KbDocument.tenant_id == tenant_id, KbDocument.kb_id == "kb-a", KbDocument.doc_uid == doc_a_uid)
                .values(active_version=2, active_build_uid=new_build_v2),
            )
            await other_session.execute(
                update(KbActivePointer)
                .where(KbActivePointer.tenant_id == tenant_id, KbActivePointer.kb_id == "kb-a", KbActivePointer.doc_uid == doc_a_uid)
                .values(active_doc_version=2, active_build_uid=new_build_v2),
            )
            await other_session.execute(
                update(KbDocument)
                .where(KbDocument.tenant_id == tenant_id, KbDocument.kb_id == "kb-b", KbDocument.doc_uid == doc_b_uid)
                .values(lifecycle_status=DocumentLifecycleStatus.DELETED.value),
            )
            await other_session.commit()

    gw_version_switch = _CountingGateway(on_rerank_hook=_mutate_versions_mid_request)

    async def _run_version_switch() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-a", "kb-b"],
                query="MIDFLIGHT_TOKEN",
                top_k=5,
                principal_id=cred_uid,
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=gw_version_switch,
                settings=settings,
            )

    res_switched = asyncio.run(_run_version_switch())
    assert len(gw_version_switch.rerank_calls) == 1
    assert res_switched["evidences"] == []
    assert all(cit.get("build_uid") != build_a_v1 for cit in res_switched["_meta"]["citations"])

    # 2. 重新写入可用文档并在请求期间吊销凭证 -> 阶段 7 抛出 403 / 40301
    async def _reseed_for_revoke() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-a",
                title="A 库活跃规范新文档",
                chunks_text=["REVOKE_CHECK_TOKEN 需在交付前校验凭证吊销。"],
            )
            await session.commit()

    asyncio.run(_reseed_for_revoke())

    async def _revoke_mid_request(_payload: dict[str, Any]) -> None:
        async with db_session.AsyncSessionLocal() as other_session:
            await revoke_api_credential(other_session, tenant_id=tenant_id, cred_id=cred_uid, reason="mid-flight revoke")

    gw_revoke = _CountingGateway(on_rerank_hook=_revoke_mid_request)

    async def _run_revoked() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-a", "kb-b"],
                query="REVOKE_CHECK_TOKEN",
                top_k=5,
                principal_id=cred_uid,
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=gw_revoke,
                settings=settings,
            )

    with pytest.raises(CustomException) as rev_exc:
        asyncio.run(_run_revoked())
    assert rev_exc.value.status_code == 403
    assert rev_exc.value.custom_code == 40301


def test_pr36_ac04_async_session_concurrent_reentrancy_guard(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR36-AC04(4): 并发重入守卫探针验证跨库 7 阶段全程零并发共用同一 SQLAlchemy AsyncSession。"""
    del isolated_db
    tenant_id = "tenant-pr36-session-guard"
    settings = _make_settings(RETRIEVE_MULTI_KB_MAX_CONCURRENCY=4)
    storage = RustFSClient.from_settings(settings)
    delayed_vs = _AffineDenseOverrideVectorStore(search_delay_seconds=0.015)

    async def _seed() -> None:
        async with db_session.AsyncSessionLocal() as session:
            for idx, emb_model in enumerate(("emb-g1", "emb-g2", "emb-g1", "emb-g2"), start=1):
                kb_id = f"kb-guard-{idx}"
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id, embedding_model=emb_model, embedding_dim=1024)
                await _seed_doc_with_chunks(
                    session,
                    storage=storage,
                    vector_store=delayed_vs,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title=f"并发守卫文档 {idx}",
                    chunks_text=[f"SESSION_GUARD_TOKEN 第 {idx} 库并发隔离测试内容。"],
                    embedding_model=emb_model,
                    embedding_dim=1024,
                )
            await session.commit()

    asyncio.run(_seed())

    gw = _CountingGateway(embed_delay_seconds=0.015, rerank_delay_seconds=0.01)
    active_db_calls = 0
    max_concurrent_db_calls = 0
    total_db_calls = 0
    orig_execute = AsyncSession.execute

    async def _guarded_execute(self: AsyncSession, *args: Any, **kwargs: Any) -> Any:
        nonlocal active_db_calls, max_concurrent_db_calls, total_db_calls
        active_db_calls += 1
        total_db_calls += 1
        max_concurrent_db_calls = max(max_concurrent_db_calls, active_db_calls)
        assert active_db_calls == 1, f"检测到同一 AsyncSession 并发重入执行: in_flight={active_db_calls}"
        try:
            await asyncio.sleep(0.005)
            return await orig_execute(self, *args, **kwargs)
        finally:
            active_db_calls -= 1

    monkeypatch.setattr(AsyncSession, "execute", _guarded_execute)

    async def _run_guarded() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-guard-1", "kb-guard-2", "kb-guard-3", "kb-guard-4"],
                query="SESSION_GUARD_TOKEN",
                top_k=8,
                storage_client=storage,
                vector_store=delayed_vs,
                model_gateway=gw,
                settings=settings,
            )

    res = asyncio.run(_run_guarded())
    assert total_db_calls > 0
    assert max_concurrent_db_calls == 1
    assert len(gw.embed_calls) == 2
    assert len(gw.rerank_calls) == 1
    assert len(res["evidences"]) == 4


def test_pr36_ac04_direct_invalid_params_exception_contract() -> None:
    """确认直接调用 resolve_mcp_request_kb_scope 与 McpInvalidParamsError 异常契约干净无冗余。"""
    with pytest.raises(CustomException) as conflict_exc:
        resolve_mcp_request_kb_scope(
            default_kb_id="kb-a",
            authorized_kb_ids=frozenset({"kb-a", "kb-b"}),
            auth_mode=AuthMode.DEV_PASSTHROUGH,
            has_explicit_authorized_header=True,
            query_kb_id="kb-a",
            query_kb_ids="kb-b",
        )
    assert conflict_exc.value.status_code == 400
    assert conflict_exc.value.custom_code == 40001

    err = McpInvalidParamsError("bad", error_code="INVALID_KB_IDS")
    assert err.error_code == "INVALID_KB_IDS"


# ---------------------------------------------------------------------------
# Carbon Audit Remediation: P0-1, P0-2, P1-1, P1-2, P2-1 Independent Counterexamples
# ---------------------------------------------------------------------------


def test_pr36_p0_1_non_wildcard_credential_rejects_url_wildcard_and_preserves_single_kb_binding(isolated_db: Path) -> None:
    """[P0-1] 非通配凭据（含单库显式绑定与多库集合）请求 /mcp?kb_id=* 或 /mcp?kb_ids=* 均必须返回 HTTP 403/40301。"""
    del isolated_db
    tenant_id = "tenant-pr36-p0-1"
    svc_creds = json.dumps(
        {
            "tok-single-bound": {
                "tenant_id": tenant_id,
                "kb_id": "hr_kb",
                "authorized_kb_ids": ["hr_kb", "legal_kb"],
                "allow_historical": False,
            },
            "tok-multi-unbound": {
                "tenant_id": tenant_id,
                "authorized_kb_ids": ["hr_kb", "legal_kb"],
                "allow_historical": False,
            },
            "tok-wildcard": {
                "tenant_id": tenant_id,
                "authorized_kb_ids": ["*"],
                "allow_historical": False,
            },
        },
    )
    settings = _make_settings(
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_SERVICE_CREDENTIALS_JSON=svc_creds,
    )
    fake_vs = InMemoryHybridVectorStore()
    gw = _CountingGateway()

    async def _seed() -> None:
        storage = RustFSClient.from_settings(settings)
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("hr_kb", "legal_kb"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id)
                await _seed_doc_with_chunks(
                    session,
                    storage=storage,
                    vector_store=fake_vs,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title=f"{kb_id} 文档",
                    chunks_text=[f"P01_TOKEN {kb_id} 正文内容"],
                )
            await session.commit()

    asyncio.run(_seed())

    app = create_app(settings)
    with TestClient(app) as client:
        app.state.vector_store = fake_vs
        app.state.model_gateway = gw

        # 非通配凭据（单库显式绑定 & 多库非通配）请求 ?kb_id=* 与 ?kb_ids=* 一律 HTTP 403/40301
        for tok in ("tok-single-bound", "tok-multi-unbound"):
            for wild_path in ("/mcp?kb_id=*", "/mcp?kb_ids=*"):
                resp = _rpc_post(
                    client,
                    path=wild_path,
                    headers={"Authorization": f"Bearer {tok}"},
                    params={"name": "kb_search", "arguments": {"query": "P01_TOKEN"}},
                    req_id=901,
                )
                assert resp.status_code == 403, f"Expected 403 for {tok} on {wild_path}, got {resp.status_code}"
                assert resp.json()["code"] == 40301

        # 合法通配凭据请求 ?kb_id=* 与 ?kb_ids=* 正常 200 并检索全库
        for wild_path in ("/mcp?kb_id=*", "/mcp?kb_ids=*"):
            ok_resp = _rpc_post(
                client,
                path=wild_path,
                headers={"Authorization": "Bearer tok-wildcard"},
                params={"name": "kb_search", "arguments": {"query": "P01_TOKEN"}},
                req_id=902,
            )
            assert ok_resp.status_code == 200, ok_resp.text
            assert ok_resp.json()["result"]["structuredContent"]["kb_ids"] == ["hr_kb", "legal_kb"]

    # DEV_PASSTHROUGH 带显式非通配 X-Authorized-KB-IDs 请求 ?kb_id=* 同样必须 403/40301
    dev_app = create_app(_make_settings(AUTH_MODE=AuthMode.DEV_PASSTHROUGH))
    with TestClient(dev_app) as client:
        dev_app.state.vector_store = fake_vs
        dev_app.state.model_gateway = gw
        dev_forbid = _rpc_post(
            client,
            path="/mcp?kb_id=*",
            headers={"X-Tenant-ID": tenant_id, "X-KB-ID": "hr_kb", "X-Authorized-KB-IDs": "hr_kb,legal_kb"},
            params={"name": "kb_search", "arguments": {"query": "P01_TOKEN"}},
            req_id=903,
        )
        assert dev_forbid.status_code == 403
        assert dev_forbid.json()["code"] == 40301


def test_pr36_p0_2_single_kb_fast_path_enforces_egress_require_profile_budget_and_revocation(isolated_db: Path) -> None:
    """[P0-2] 单目标快路径 (|T|=1) 强制执行 allow_remote_rerank=False 零外发、强制精排 fail-closed、显式 profile 校验、max_tokens 与凭证吊销复核。"""
    del isolated_db
    tenant_id = "tenant-pr36-p0-2"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)
    fake_vs = InMemoryHybridVectorStore()

    async def _seed() -> str:
        async with db_session.AsyncSessionLocal() as session:
            # 1. kb-secret: 禁止正文外发远端精排（顶层字段与正式策略常量分别测试）
            secret_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            secret_def["allow_remote_rerank"] = False
            await _seed_kb_release(session, tenant_id=tenant_id, kb_id="kb-secret", definition_json=secret_def)
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-secret",
                title="涉密单库规范",
                chunks_text=[
                    "P02_SECRET_TOKEN 涉密正文禁止外发远端精排服务 " + ("补充详尽条款内容说明文字 " * 20),
                    "P02_SECRET_TOKEN 第二条涉密补充细则 " + ("更多详细规定条款文字 " * 20),
                ],
            )

            # 2. kb-secret-policy: 通过正式策略常量 POLICY_FORBID_REMOTE_RERANK 禁止外发（即便顶层 allow_remote_rerank=True）
            pol_forbid_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            pol_forbid_def["allow_remote_rerank"] = True
            pol_forbid_def["policies"] = [*list(pol_forbid_def["policies"]), POLICY_FORBID_REMOTE_RERANK]
            await _seed_kb_release(session, tenant_id=tenant_id, kb_id="kb-secret-policy", definition_json=pol_forbid_def)
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-secret-policy",
                title="策略常量禁外发规范",
                chunks_text=["P02_SECRET_TOKEN 策略常量单调禁止远端精排外发。"],
            )

            # 3. kb-strict: 通过正式策略常量 POLICY_REQUIRE_REMOTE_RERANK 强制远端精排
            strict_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            strict_def["policies"] = [*list(strict_def["policies"]), POLICY_REQUIRE_REMOTE_RERANK]
            await _seed_kb_release(session, tenant_id=tenant_id, kb_id="kb-strict", definition_json=strict_def)
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-strict",
                title="强制精排单库规范",
                chunks_text=[
                    "P02_STRICT_TOKEN 单库强制要求远端精排通过条款一。",
                    "P02_STRICT_TOKEN 单库强制要求远端精排通过条款二。",
                ],
            )

            # 4. kb-normal: 常规单库用于测试单库中段吊销凭证与 max_tokens
            await _seed_kb_release(session, tenant_id=tenant_id, kb_id="kb-normal")
            await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-normal",
                title="单库撤权与预算规范",
                chunks_text=["P02_REVOKE_TOKEN 常规单库检索期吊销与预算验证条款。"],
            )

            cred = await create_api_credential(
                session,
                tenant_id=tenant_id,
                name="single-kb-cred",
                scope="retrieve_only",
                authorized_kb_ids=["kb-normal", "kb-secret", "kb-strict"],
            )
            await session.commit()
            return str(cred["credential_uid"])

    cred_uid = asyncio.run(_seed())

    # 1. 单库 allow_remote_rerank=False 与 POLICY_FORBID_REMOTE_RERANK -> 零 /v1/rerank 外发调用
    for secret_kb in ("kb-secret", "kb-secret-policy"):
        gw_secret = _CountingGateway()

        async def _run_secret(target_kb: str = secret_kb, gw_ref: _CountingGateway = gw_secret) -> dict[str, Any]:
            async with db_session.AsyncSessionLocal() as session:
                return await execute_multi_kb_retrieval(
                    session,
                    tenant_id=tenant_id,
                    kb_ids=[target_kb],
                    query="P02_SECRET_TOKEN",
                    top_k=5,
                    max_tokens=40,
                    storage_client=storage,
                    vector_store=fake_vs,
                    model_gateway=gw_ref,
                    settings=settings,
                )

        res_secret = asyncio.run(_run_secret())
        assert len(gw_secret.rerank_calls) == 0, f"{secret_kb} 禁止外发远端精排却触发了 {len(gw_secret.rerank_calls)} 次 /v1/rerank"
        assert res_secret["_meta"]["remote_rerank_skipped_by_policy"] is True
        assert len(res_secret["evidences"]) >= 1
        assert sum(int(ev["token_count"]) for ev in res_secret["evidences"]) <= 40
        if secret_kb == "kb-secret":
            assert len(res_secret["evidences"]) == 1
            assert res_secret["_meta"]["validation"]["dropped_by_budget"] >= 1

    # 2. 单库显式传入不存在 profile="no-such-profile" -> 400 / 40020
    async def _run_single_bad_profile() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-secret"],
                query="P02_SECRET_TOKEN",
                profile="no-such-profile",
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=_CountingGateway(),
                settings=settings,
            )

    with pytest.raises(CustomException) as prof_exc:
        asyncio.run(_run_single_bad_profile())
    assert prof_exc.value.status_code == 400
    assert prof_exc.value.custom_code == 40020

    # 3. 单库 require_remote_rerank=True：网关未就绪 -> 503/50312；精排降级/畸形 -> 503/50312；lexical-fast -> 400/40024
    async def _run_strict_no_gw() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-strict"],
                query="P02_STRICT_TOKEN",
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=None,
                settings=settings,
            )

    with pytest.raises(CustomException) as no_gw_exc:
        asyncio.run(_run_strict_no_gw())
    assert no_gw_exc.value.status_code == 503
    assert no_gw_exc.value.custom_code == 50312

    async def _run_strict_malformed() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-strict"],
                query="P02_STRICT_TOKEN",
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=_CountingGateway(malformed_rerank=True),
                settings=settings,
            )

    with pytest.raises(CustomException) as mal_exc:
        asyncio.run(_run_strict_malformed())
    assert mal_exc.value.status_code == 503
    assert mal_exc.value.custom_code == 50312

    async def _run_strict_lexical() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-strict"],
                query="P02_STRICT_TOKEN",
                profile="lexical-fast",
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=_CountingGateway(),
                settings=settings,
            )

    with pytest.raises(CustomException) as lex_exc:
        asyncio.run(_run_strict_lexical())
    assert lex_exc.value.status_code == 400
    assert lex_exc.value.custom_code == 40024

    # 4. 单库检索期吊销 principal_id 凭据 -> 交付前拦截 403 / 40301
    async def _revoke_during_single_rerank(_payload: dict[str, Any]) -> None:
        async with db_session.AsyncSessionLocal() as other_session:
            await revoke_api_credential(other_session, tenant_id=tenant_id, cred_id=cred_uid, reason="single-kb mid-flight revoke")

    async def _run_single_revoked() -> None:
        async with db_session.AsyncSessionLocal() as session:
            await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-normal"],
                query="P02_REVOKE_TOKEN",
                principal_id=cred_uid,
                storage_client=storage,
                vector_store=fake_vs,
                model_gateway=_CountingGateway(on_rerank_hook=_revoke_during_single_rerank),
                settings=settings,
            )

    with pytest.raises(CustomException) as single_rev_exc:
        asyncio.run(_run_single_revoked())
    assert single_rev_exc.value.status_code == 403
    assert single_rev_exc.value.custom_code == 40301


def test_pr36_p1_1_negative_cosine_noise_never_outranks_sparse_bm25_hit_and_preserves_iia(isolated_db: Path) -> None:
    """[P1-1] 负余弦噪声 [-0.10, -0.90] 固定下界 0.0（d_global == 0.0），绝不反超 kb-a 稀疏 BM25 命中且保持 IIA。"""
    del isolated_db
    tenant_id = "tenant-pr36-p1-1"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)
    store = _AffineDenseOverrideVectorStore()

    a_points: list[str] = []
    b_points: list[str] = []

    async def _seed() -> None:
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("kb-a", "kb-b"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id, embedding_model="shared-embed-v1")
            _, _, pa = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=store,
                tenant_id=tenant_id,
                kb_id="kb-a",
                title="核心网关容错规范",
                chunks_text=["ERR_CIRCUIT_42901 限流降级熔断处置标准操作条款。"],
            )
            a_points.extend(pa)
            _, _, pb = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=store,
                tenant_id=tenant_id,
                kb_id="kb-b",
                title="无关园区后勤公告",
                chunks_text=[
                    "秋季花卉盆栽养护与绿地喷灌时间表。",
                    "员工班车停靠站点调整与候车区指引。",
                ],
            )
            b_points.extend(pb)
            await session.commit()

    asyncio.run(_seed())

    # kb-a 仅由稀疏 BM25 召回（raw_dense=None）；kb-b 仅有反相关负余弦噪声 [-0.10, -0.90] 且零词法重叠
    store.dense_overrides = {
        "kb-a": [],
        "kb-b": [(b_points[0], -0.10), (b_points[1], -0.90)],
    }
    store.sparse_overrides = {
        "kb-a": [(a_points[0], 5.2)],
        "kb-b": [],
    }

    async def _run() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as session:
            return await execute_multi_kb_retrieval(
                session,
                tenant_id=tenant_id,
                kb_ids=["kb-a", "kb-b"],
                query="ERR_CIRCUIT_42901 限流降级",
                top_k=3,
                storage_client=storage,
                vector_store=store,
                model_gateway=_CountingGateway(malformed_rerank=True),
                settings=settings,
            )

    res = asyncio.run(_run())
    assert res["_meta"]["ranking_mode"] == "global_hybrid_base"
    assert res["_meta"]["degraded"] is True
    assert len(res["evidences"]) == 3
    assert res["evidences"][0]["kb_id"] == "kb-a"
    assert res["evidences"][0]["score"] > 0.0
    # 负余弦噪声在零下界截断下 d_global == 0.0 且零词法重叠 -> 最终 S_base 严格等于 0.0
    noise_evidences = [ev for ev in res["evidences"] if ev["kb_id"] == "kb-b"]
    assert len(noise_evidences) == 2
    assert all(ev["score"] == 0.0 for ev in noise_evidences)


def test_pr36_p1_2_partial_kb_revocation_mid_request_fails_atomically_with_zero_ontology_leak(isolated_db: Path) -> None:
    """[P1-2] 初始授权 [kb-a, kb-b]，检索中途仅撤权 kb-b -> 整次 MCP kb_search 原子拒绝 403/40301 且零泄露 kb-b 术语与流程卡。"""
    del isolated_db
    tenant_id = "tenant-pr36-p1-2"
    settings = _make_settings(
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_GATEWAY_TOKEN="gw-secret-pr36-p1-2",
    )
    storage = RustFSClient.from_settings(settings)
    fake_vs = InMemoryHybridVectorStore()

    async def _seed() -> tuple[str, str]:
        async with db_session.AsyncSessionLocal() as session:
            for kb_id in ("kb-a", "kb-b"):
                await _seed_kb_release(session, tenant_id=tenant_id, kb_id=kb_id)
            doc_a, _, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-a",
                title="A 库业务规程",
                chunks_text=["PARTIAL_REVOKE_TOKEN Alpha 公开条款说明。"],
            )
            doc_b, _, _ = await _seed_doc_with_chunks(
                session,
                storage=storage,
                vector_store=fake_vs,
                tenant_id=tenant_id,
                kb_id="kb-b",
                title="B 库涉密规程",
                chunks_text=["PARTIAL_REVOKE_TOKEN Bravo 涉密术语与审批流程。"],
            )
            # 在 kb-b 植入已认证术语与流程契约卡，验证部分撤权后绝不泄露
            session.add(
                KbConcept(
                    concept_uid=generate_uuid7(),
                    tenant_id=tenant_id,
                    kb_id="kb-b",
                    concept_code="TERM_BRAVO_SECRET",
                    canonical_label="PARTIAL_REVOKE_TOKEN",
                    aliases_json=["BRAVO_SECRET_ALIAS"],
                    dimension="lexicon_term",
                    attributes_schema_json={"definition": "绝密流程术语定义，撤权后禁止泄露"},
                    source_doc_uid=doc_b,
                    review_status=OntologyReviewStatus.ENFORCED.value,
                    is_deleted=0,
                    status=1,
                ),
            )
            session.add(
                KbOntologyProcess(
                    process_uid=generate_uuid7(),
                    tenant_id=tenant_id,
                    kb_id="kb-b",
                    module_code="default",
                    process_code="proc_bravo_secret",
                    name="PARTIAL_REVOKE_TOKEN 绝密审批流程",
                    stages_json=[{"code": "init", "name": "发起"}],
                    transitions_json=[],
                    actor_roles_json=["security_officer"],
                    required_slots_json=["clearance"],
                    sub_process_refs_json=[],
                    source_doc_uid=doc_b,
                    review_status=OntologyReviewStatus.ENFORCED.value,
                    revision=1,
                    is_deleted=0,
                    status=1,
                ),
            )
            del doc_a
            cred = await create_api_credential(
                session,
                tenant_id=tenant_id,
                name="partial-revoke-cred",
                scope="retrieve_only",
                authorized_kb_ids=["kb-a", "kb-b"],
            )
            await session.commit()
            return (str(cred["credential_uid"]), str(cred["secret_once"]))

    cred_uid, raw_token = asyncio.run(_seed())

    async def _narrow_to_kb_a_only(_payload: dict[str, Any]) -> None:
        async with db_session.AsyncSessionLocal() as other_session:
            await other_session.execute(
                update(KbCredential)
                .where(KbCredential.tenant_id == tenant_id, KbCredential.credential_uid == cred_uid)
                .values(authorized_kb_ids_json=["kb-a"]),
            )
            await other_session.commit()

    gw = _CountingGateway(on_rerank_hook=_narrow_to_kb_a_only)
    app = create_app(settings)
    with TestClient(app) as client:
        app.state.vector_store = fake_vs
        app.state.model_gateway = gw

        resp = _rpc_post(
            client,
            headers={"Authorization": f"Bearer {raw_token}"},
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "PARTIAL_REVOKE_TOKEN",
                    "kb_ids": ["kb-a", "kb-b"],
                    "top_k": 5,
                },
            },
            req_id=912,
        )
        assert resp.status_code == 200
        result = resp.json()["result"]
        assert result["isError"] is True
        sc = result["structuredContent"]
        assert sc["status_code"] == 403
        assert sc["custom_code"] == 40301
        raw_text = json.dumps(result, ensure_ascii=False)
        assert "TERM_BRAVO_SECRET" not in raw_text
        assert "proc_bravo_secret" not in raw_text
        assert "certified_terms" not in sc
        assert "matched_processes" not in sc


def test_pr36_p2_1_authoritative_policy_constants_and_zero_dead_params() -> None:
    """[P2-1] 校验权威策略常量单调语义、拒绝未登记嵌套/别名键，并确认多库用例零死参数。"""
    sig = inspect.signature(execute_multi_kb_retrieval)
    assert "debug_trace" not in sig.parameters
    assert "query_facts" not in sig.parameters

    assert POLICY_FORBID_REMOTE_RERANK == "forbid-remote-rerank@1"
    assert POLICY_REQUIRE_REMOTE_RERANK == "require-remote-rerank@1"

    from app.pipelines.compiler import compile_pipeline
    from app.pipelines.templates import DEFAULT_HYBRID_RETRIEVE_PIPELINE

    compiled = compile_pipeline(DEFAULT_HYBRID_RETRIEVE_PIPELINE)

    # 未登记的嵌套字典与臆造别名一律不生效
    allow_u, req_u, _, _, _ = evidence_search_module._resolve_kb_rerank_flags(
        release_definition={"rerank_policy": {"allow_remote_rerank": False}, "security": {"require_remote_rerank": True}},
        compiled=compiled,
        active_policies=("no-remote-rerank@1", "strict-remote-rerank@1"),
    )
    assert allow_u is True
    assert req_u is False

    # 正式策略常量与顶层布尔单调组合：allow 取逻辑与，require 取逻辑或
    allow_m, req_m, _, _, _ = evidence_search_module._resolve_kb_rerank_flags(
        release_definition={"allow_remote_rerank": True, "require_remote_rerank": False},
        compiled=compiled,
        active_policies=(POLICY_FORBID_REMOTE_RERANK, POLICY_REQUIRE_REMOTE_RERANK),
    )
    assert allow_m is False
    assert req_m is True
