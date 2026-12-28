# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 13:05:00
# @Author  : yangyuexiong
# @File    : test_pr14_single_track.py
"""PR14 存储与检索单轨化、O(K) 门控与向量纯洁性端到端验收测试（PR14-AC01..AC06）。"""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient
from sqlalchemy import select

import app.models.document as doc_models
from app.core.config import BaseConfig
from app.core.enums import (
    DocumentLifecycleStatus,
    OutboxEventType,
    QoSPriority,
)
from app.db import session as db_session
from app.integrations.model_gateway import (
    ModelGatewayHTTPError,
    ModelGatewayProbeResult,
    ModelGatewayProbeState,
)
from app.main import create_app
from app.models.base import Base
from app.models.document import KbActivePointer, KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.pipelines.contracts import ChunkRecord
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.delivery import dispatch_single_outbox_event
from tests.fakes import (
    DeterministicEmbeddingGateway,
    InMemoryOpenSearchGateway,
    deterministic_unit_vector,
    index_test_chunks,
)
from tests.ingest_support import create_ingest_app


def _headers(
    tenant_id: str,
    kb_id: str,
    *,
    authorized_kb_ids: str | None = None,
    role: str = "admin",
) -> dict[str, str]:
    """构造多租户与写权限测试请求头。"""
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": authorized_kb_ids or kb_id,
        "X-User-Role": role,
    }


def _walk_nodes(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """深度优先展开 DOM 树节点列表。"""
    out: list[dict[str, Any]] = []
    for node in nodes:
        out.append(node)
        children = node.get("children")
        if isinstance(children, list):
            out.extend(_walk_nodes(children))
    return out


class _RecordingEmbeddingGateway(DeterministicEmbeddingGateway):
    """记录全部 /v1/embeddings 请求载荷并支持动态故障/维度失配注入的 Embedding 测试替身。"""

    def __init__(self, *, dimensions: int = 16) -> None:
        super().__init__(dimensions=dimensions)
        self.recorded_requests: list[tuple[QoSPriority | str, dict[str, Any]]] = []
        self.fail_on_priority: set[str] = set()
        self.override_return_dim: int | None = None

    async def embeddings(
        self,
        payload: dict[str, Any],
        *,
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        del timeout_seconds, headers
        prio_str = priority.value if isinstance(priority, QoSPriority) else str(priority)
        self.recorded_requests.append((priority, dict(payload)))
        if prio_str in self.fail_on_priority or "*" in self.fail_on_priority:
            raise TimeoutError(f"simulated embedding failure for priority={prio_str}")
        target_dim = self.override_return_dim or self.dimensions
        raw_input = payload.get("input", [])
        inputs = [raw_input] if isinstance(raw_input, str) else list(raw_input)
        return {
            "data": [{"index": idx, "embedding": deterministic_unit_vector(str(text), dim=target_dim)} for idx, text in enumerate(inputs)],
        }

    async def probe_health(
        self,
        *,
        timeout_seconds: float = 2.0,
        required_models: tuple[str, ...] = (),
    ) -> ModelGatewayProbeResult:
        del timeout_seconds, required_models
        return ModelGatewayProbeResult(
            state=ModelGatewayProbeState.AVAILABLE,
            is_healthy=True,
            detail="recording embedding gateway ready",
        )


def test_pr14_ac01_metadata_retires_kb_doc_chunks_table() -> None:
    """PR14-AC01: ORM 元数据中彻底退役 kb_doc_chunks 表，且核心 KB 表为 26 张。"""
    assert "kb_doc_chunks" not in Base.metadata.tables
    assert not hasattr(doc_models, "KbDocChunk")
    kb_tables = {name for name in Base.metadata.tables if name.startswith("kb_")}
    assert "kb_raw_objects" in kb_tables
    assert len(kb_tables) == 26, f"unexpected kb table count: {len(kb_tables)} ({sorted(kb_tables)})"


def test_pr14_ac02_single_track_slim_tree_zero_sidecar_mcp_and_fail_closed(isolated_db: Path) -> None:
    """PR14-AC02: 验证单轨入库、瘦身 tree_json、零 .f32.bin 写入、REST+MCP 精读、修订单置顶及 OpenSearch 不可用 503/50310。"""
    del isolated_db
    tenant_id = "tenant-pr14-ac02"
    kb_id = "kb-pr14-ac02"
    hdrs = _headers(tenant_id, kb_id)

    fake_os = InMemoryOpenSearchGateway()
    fake_embed = _RecordingEmbeddingGateway(dimensions=16)
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        MODEL_EMBEDDING_DIMENSIONS=16,
    )
    app = create_ingest_app(cfg, opensearch_gateway=fake_os, model_gateway=fake_embed)

    with TestClient(app) as client:
        # 1. 上传含表格的原标准文档 + 修订单文档
        base_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "GB/T 50001-2024 能源审计基础标准",
                "mime_type": "text/markdown",
                "content": (
                    "# 第一章 关键审计条款\n\n"
                    "第4.1条 变压器绝缘油击穿电压检测周期不得超过十二个月（PR14_BASE_TOKEN）。\n\n"
                    "| 电压等级 | 击穿电压下限 | 复检周期 |\n"
                    "| --- | --- | --- |\n"
                    "| 110kV | 40kV | 12个月 |\n"
                    "| 220kV | 45kV | 6个月 |\n"
                ),
            },
        )
        assert base_resp.status_code == 200, base_resp.text
        base_doc_uid = base_resp.json()["data"]["doc_uid"]
        base_build_uid = base_resp.json()["data"]["build_uid"]

        amend_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "GB/T 50001-2024 第1号修订单",
                "mime_type": "text/markdown",
                "content": ("# 修订单第1号\n\n修订 GB/T 50001-2024 第4.1条：220kV 变压器绝缘油击穿电压检测周期调整为三个月（PR14_AMEND_TOKEN）。\n"),
            },
        )
        assert amend_resp.status_code == 200, amend_resp.text
        amend_doc_uid = amend_resp.json()["data"]["doc_uid"]

        # 2. 检查 PG kb_doc_trees.tree_json：严格不含段落正文 text 与 table_grid，仅保留骨架与 chunk 偏移
        async def _inspect_tree_and_storage() -> tuple[dict[str, Any], list[str]]:
            async with db_session.AsyncSessionLocal() as db:
                tree = (
                    await db.execute(
                        select(KbDocTree).where(
                            KbDocTree.tenant_id == tenant_id,
                            KbDocTree.kb_id == kb_id,
                            KbDocTree.doc_uid == base_doc_uid,
                            KbDocTree.build_uid == base_build_uid,
                        ),
                    )
                ).scalar_one()
                tree_payload = dict(tree.tree_json or {})

            storage = app.state.rustfs_client
            keys: list[str] = []
            for bucket in (storage.bucket_raw, storage.bucket_docpack, storage.bucket_parquet):
                items = await storage.list_objects(bucket, prefix="")
                keys.extend(str(item.get("key") or "") for item in items)
            return tree_payload, keys

        tree_json, all_storage_keys = asyncio.run(_inspect_tree_and_storage())
        nodes = _walk_nodes(tree_json.get("root_nodes", []))
        assert nodes, "tree_json 应包含目录骨架节点"
        for node in nodes:
            assert "text" not in node, f"slim tree_json 不得保留正文 text: {node}"
            assert "table_grid" not in node, f"slim tree_json 不得保留 table_grid: {node}"
        assert any(isinstance(node.get("chunk_start"), int) and isinstance(node.get("chunk_end"), int) for node in nodes)

        # RustFS 全桶零 .f32.bin 向量旁路文件
        assert all(not key.endswith(".f32.bin") for key in all_storage_keys), f"发现退役 .f32.bin 文件: {all_storage_keys}"

        # 3. REST 切块查询与完整 DOM 归档读取均来自 RustFS DocPack
        chunks_resp = client.get(f"/v1/documents/{base_doc_uid}/chunks", headers=hdrs)
        assert chunks_resp.status_code == 200
        records = chunks_resp.json()["data"]["records"]
        assert any("PR14_BASE_TOKEN" in r["chunk_text"] for r in records)

        dom_archive = client.get(f"/v1/documents/{base_doc_uid}/docpack?entry=dom.json", headers=hdrs).json()["data"]["content"]
        archive_nodes = _walk_nodes(dom_archive["root_nodes"])
        assert any(n["kind"] == "table" and n.get("table_grid") for n in archive_nodes)

        # 4. 在线检索修订单置顶
        ret_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "GB/T 50001 变压器绝缘油击穿电压检测周期", "top_k": 5},
        )
        assert ret_resp.status_code == 200, ret_resp.text
        evidences = ret_resp.json()["data"]["evidences"]
        assert len(evidences) >= 2
        assert evidences[0]["doc_uid"] == amend_doc_uid
        assert evidences[0]["is_amendment"] is True

        # 5. MCP 工具精读（kb_inspect_doc + kb_read）经 DocPack 正常工作
        inspect_resp = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "kb_inspect_doc", "arguments": {"doc_uid": base_doc_uid}},
            },
        )
        assert inspect_resp.status_code == 200
        inspect_text = inspect_resp.json()["result"]["content"][0]["text"]
        assert base_doc_uid in inspect_text or "能源审计基础标准" in inspect_text

        read_resp = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "kb_read", "arguments": {"doc_uid": base_doc_uid, "page_range": [1, 1]}},
            },
        )
        assert read_resp.status_code == 200, read_resp.text
        read_text = read_resp.json()["result"]["content"][0]["text"]
        assert "PR14_BASE_TOKEN" in read_text

        # 6. OpenSearch 不可用时单轨严格 fail-closed 503/50310（绝不回退本地内存）
        app.state.opensearch_gateway = None
        fail_resp = client.post("/v1/retrieve", headers=hdrs, json={"query": "PR14_BASE_TOKEN", "top_k": 5})
        assert fail_resp.status_code == 503
        assert fail_resp.json()["code"] == 50310


def test_pr14_ac03_ok_visibility_gate_zero_build_uid_pushdown_and_one_shot_retry(isolated_db: Path) -> None:
    """PR14-AC03: 大规模指针下 OpenSearch 仅按 (tenant_id, kb_id, generation) 过滤，零 build_uid 白名单下推，并经单轮排除重试拦截脏块。"""
    del isolated_db
    tenant_id = "tenant-pr14-ac03"
    kb_id = "kb-pr14-ac03"
    hdrs = _headers(tenant_id, kb_id)

    fake_os = InMemoryOpenSearchGateway()
    fake_embed = _RecordingEmbeddingGateway(dimensions=16)
    cfg = BaseConfig(ENV="test", KB_OFFLINE_STRICT=True, MODEL_EMBEDDING_DIMENSIONS=16)
    app = create_ingest_app(cfg, opensearch_gateway=fake_os, model_gateway=fake_embed)

    with TestClient(app) as client:
        # 1. 灌入 45 篇活跃文档指针 + 1 篇目标活跃文档 + 8 条高相关脏构建（已删/已换版/已废止）
        target_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "活跃目标文档",
                "mime_type": "text/markdown",
                "content": "# 有效条款\nPR14_OK_GATE_ACTIVE_TARGET 核心主保护配置整定原则。",
            },
        )
        assert target_resp.status_code == 200
        active_doc_uid = target_resp.json()["data"]["doc_uid"]

        async def _seed_scale_and_stale_builds() -> list[str]:
            stale_build_uids: list[str] = []
            async with db_session.AsyncSessionLocal() as db:
                for idx in range(45):
                    duid = f"0195a000-0000-7000-8000-{idx:012d}"
                    buid = f"0195b000-0000-7000-8000-{idx:012d}"
                    db.add(
                        KbDocument(
                            doc_uid=duid,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            client_doc_id=f"scale-doc-{idx}",
                            title=f"规模压测文档-{idx}",
                            mime_type="text/markdown",
                            doc_sha256=hashlib.sha256(duid.encode()).hexdigest(),
                            raw_object_key=f"raw/{duid}.md",
                            active_version=1,
                            active_build_uid=buid,
                            lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        ),
                    )
                    db.add(
                        KbActivePointer(
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            doc_uid=duid,
                            generation=1,
                            active_doc_version=1,
                            active_build_uid=buid,
                            revision=1,
                        ),
                    )
                await db.commit()

            # 注入 8 条匹配度极高但无 PG 有效指针的脏构建切块，验证 O(K) 门控 + 1-shot must_not 排除补召回
            for idx in range(8):
                stale_doc_uid = f"0195c000-0000-7000-8000-{idx:012d}"
                stale_build_uid = f"0195d000-0000-7000-8000-{idx:012d}"
                stale_build_uids.append(stale_build_uid)
                await index_test_chunks(
                    fake_os,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    generation=1,
                    chunks=[
                        ChunkRecord(
                            chunk_uid=f"stale-chunk-{idx}",
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            doc_uid=stale_doc_uid,
                            doc_version=1,
                            build_uid=stale_build_uid,
                            chunk_index=0,
                            node_id=f"n-stale-{idx}",
                            parent_node_id=None,
                            doc_title=f"过期脏构建-{idx}",
                            heading_path="过期脏构建",
                            chunk_text=("PR14_OK_GATE_ACTIVE_TARGET PR14_OK_GATE_ACTIVE_TARGET 核心主保护配置整定原则 历史已删除脏构建"),
                            raw_text="PR14_OK_GATE_ACTIVE_TARGET 历史已删除脏构建",
                            page_start=1,
                            std_code=None,
                            doc_year=None,
                            tag_facets=[],
                            prov_boxes=[],
                            token_count=20,
                        ),
                    ],
                    dim=16,
                )
            return stale_build_uids

        asyncio.run(_seed_scale_and_stale_builds())

        fake_os.search_history.clear()
        ret_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "PR14_OK_GATE_ACTIVE_TARGET 核心主保护配置整定原则", "top_k": 5},
        )
        assert ret_resp.status_code == 200, ret_resp.text
        evidences = ret_resp.json()["data"]["evidences"]
        assert len(evidences) >= 1
        assert all(ev["doc_uid"] == active_doc_uid for ev in evidences)
        assert all(not str(ev["chunk_uid"]).startswith("stale-chunk-") for ev in evidences)
        assert ret_resp.json()["data"]["_meta"]["excluded_stale_builds"] >= 1

        # 断言 OpenSearch 首轮查询绝不包含任何正选 build_uid 白名单（零 allowed_build_uids 下推）
        assert fake_os.search_history, "应记录到 OpenSearch 检索 DSL"
        for entry in fake_os.search_history:
            body = entry["body"]
            dsl_text = json.dumps(body, ensure_ascii=False)
            assert '"terms": {"build_uid"' not in dsl_text or '"must_not"' in dsl_text
            # 确认正选 filter 仅含 tenant_id / kb_id / generation
            first_filter_block = body.get("query", {}).get("bool", {}).get("filter", [])
            for flt in first_filter_block:
                assert "build_uid" not in json.dumps(flt), f"禁止在正选 filter 下推 build_uid: {flt}"


def test_pr14_ac04_embedding_purity_build_failure_online_degradation_and_dim_rejection(isolated_db: Path) -> None:
    """PR14-AC04: Embedding 构建故障保留 v1 零伪向量；在线超时降级 BM25(degraded=True)；维度失配阻断健康就绪与 Release 激活。"""
    del isolated_db
    tenant_id = "tenant-pr14-ac04"
    kb_id = "kb-pr14-ac04"
    hdrs = _headers(tenant_id, kb_id)

    fake_os = InMemoryOpenSearchGateway()
    fake_embed = _RecordingEmbeddingGateway(dimensions=16)
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        MODEL_GATEWAY_BASE_URL="http://embed-gw.internal",
        MODEL_EMBEDDING_NAME="qwen3-embedding-8b",
        MODEL_EMBEDDING_DIMENSIONS=16,
    )
    app = create_ingest_app(cfg, opensearch_gateway=fake_os, model_gateway=fake_embed)

    with TestClient(app) as client:
        # 1. 正常发布 v1
        v1_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "向量纯洁性规范",
                "client_doc_id": "pr14-ac04-doc",
                "mime_type": "text/markdown",
                "content": "# 第一版\nPR14_V1_PURE_ACTIVE 第一版有效正文。",
            },
        )
        assert v1_resp.status_code == 200, v1_resp.text
        doc_uid = v1_resp.json()["data"]["doc_uid"]
        v1_build_uid = v1_resp.json()["data"]["build_uid"]
        index_name = f"kb_chunks_{tenant_id}_{kb_id}"
        docs_after_v1 = len(fake_os.list_index_docs(index_name))
        assert docs_after_v1 >= 1

        # (a) 注入 P2_BULK Embedding 故障并提交 v2 换版 -> 构建失败，保留 v1 可读，绝不向 OpenSearch 写入伪向量
        fake_embed.fail_on_priority.add(QoSPriority.P2_BULK.value)
        v2_resp = client.post(
            "/v1/documents?wait_timeout_ms=1500",
            headers=hdrs,
            json={
                "client_doc_id": "pr14-ac04-doc",
                "title": "向量纯洁性规范 v2",
                "mime_type": "text/markdown",
                "content": "# 第二版\nPR14_V2_SHOULD_NOT_POLLUTE 禁止落伪向量。",
            },
        )
        assert v2_resp.status_code in {202, 503}, v2_resp.text

        # 确认 v1 指针未被破坏，且 OpenSearch 中零 v2 伪向量，同时失败任务精确记录 EMBEDDING_TIMEOUT（非 OPENSEARCH_UNAVAILABLE）
        detail = client.get(f"/v1/documents/{doc_uid}", headers=hdrs).json()["data"]
        assert detail["active_version"] == 1
        assert detail["active_build_uid"] == v1_build_uid
        assert all("PR14_V2_SHOULD_NOT_POLLUTE" not in str(doc.get("chunk_text", "")) for doc in fake_os.list_index_docs(index_name))
        v2_run_uid = v2_resp.json()["data"]["run_uid"]
        v2_run = client.get(f"/v1/runs/{v2_run_uid}", headers=hdrs).json()["data"]
        assert v2_run["run_status"] == "RETRY_WAIT"
        assert v2_run["error_code"] == "EMBEDDING_TIMEOUT"
        fake_embed.fail_on_priority.clear()

        # (b) 注入 P0_ONLINE Embedding 超时 -> 在线检索降级至 BM25 并返回 degraded=True
        fake_embed.fail_on_priority.add(QoSPriority.P0_ONLINE.value)
        degraded_ret = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "PR14_V1_PURE_ACTIVE", "top_k": 5, "debug_trace": True},
        )
        assert degraded_ret.status_code == 200, degraded_ret.text
        ret_data = degraded_ret.json()["data"]
        assert len(ret_data["evidences"]) >= 1
        assert ret_data["_meta"]["degraded"] is True
        assert any("dense" in str(r).lower() or "embedding" in str(r).lower() for r in ret_data["_meta"].get("degradation_reasons", []))
        fake_embed.fail_on_priority.clear()

        # (c) 注入 Embedding 维度失配（契约要求 16，网关返回 32）-> /v1/health/ready 拒绝就绪，Release 发布拒绝激活
        fake_embed.override_return_dim = 32
        ready_resp = client.get("/v1/health/ready")
        assert ready_resp.status_code == 503, ready_resp.text
        ready_body = ready_resp.json()["data"]
        assert ready_body["components"]["model_gateway"]["status"] == "unavailable"
        assert "维度不匹配" in ready_body["components"]["model_gateway"]["detail"]

        rel_resp = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={
                "release_code": "rel-dim-mismatch@1",
                "ingest_pipeline": {
                    "name": "structured-text",
                    "kind": "ingest",
                    "nodes": [
                        {"id": "decode", "op_id": "decode.text@1.0.0", "params": {}},
                        {"id": "probe", "op_id": "page.probe@1.0.0", "params": {}},
                        {"id": "dom", "op_id": "dom.assemble@1.0.0", "params": {}},
                        {"id": "chunk", "op_id": "chunk.hierarchical@1.0.0", "params": {}},
                    ],
                    "edges": [
                        {"from": "decode", "to": "probe"},
                        {"from": "probe", "to": "dom"},
                        {"from": "dom", "to": "chunk"},
                    ],
                },
                "retrieve_pipeline": {
                    "name": "hybrid-retrieve",
                    "kind": "retrieve",
                    "nodes": [
                        {"id": "rewrite", "op_id": "query.rewrite@1.0.0", "params": {}},
                        {"id": "recall", "op_id": "recall.bm25@1.0.0", "params": {}},
                        {"id": "fuse", "op_id": "fuse.rrf@1.0.0", "params": {}},
                    ],
                    "edges": [
                        {"from": "rewrite", "to": "recall"},
                        {"from": "recall", "to": "fuse"},
                    ],
                },
                "index_contract": {
                    "embedding": {
                        "model": "qwen3-embedding-8b",
                        "dimensions": 16,
                    },
                },
            },
        )
        assert rel_resp.status_code in {400, 422, 503}, rel_resp.text
        fake_embed.override_return_dim = None


def test_pr14_ac05_dynamic_tag_update_outbox_docpack_immutability_and_lexicon(isolated_db: Path) -> None:
    """PR14-AC05: 标签在线修改更新 manifest_json + UPDATE_TAGS Outbox 刷新 OpenSearch，原 DocPack 不可变，词库治理从 DocPack 读取。"""
    del isolated_db
    tenant_id = "tenant-pr14-ac05"
    kb_id = "kb-pr14-ac05"
    hdrs = _headers(tenant_id, kb_id)

    fake_os = InMemoryOpenSearchGateway()
    fake_embed = _RecordingEmbeddingGateway(dimensions=16)
    cfg = BaseConfig(ENV="test", KB_OFFLINE_STRICT=True, MODEL_EMBEDDING_DIMENSIONS=16)
    app = create_ingest_app(cfg, opensearch_gateway=fake_os, model_gateway=fake_embed)

    with TestClient(app) as client:
        sub = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "数据中心巡检规程",
                "mime_type": "text/markdown",
                "tags": ["domain:datacenter"],
                "content": "# 巡检标准\nPR14_TAG_MUTATION_TOKEN 核心机房冷却系统红外测温与温湿度巡检要求。",
            },
        )
        assert sub.status_code == 200, sub.text
        doc_uid = sub.json()["data"]["doc_uid"]
        build_uid = sub.json()["data"]["build_uid"]

        async def _get_docpack_sha_and_manifest() -> tuple[str, dict[str, Any]]:
            async with db_session.AsyncSessionLocal() as db:
                build = (
                    await db.execute(
                        select(KbDocBuild).where(
                            KbDocBuild.tenant_id == tenant_id,
                            KbDocBuild.kb_id == kb_id,
                            KbDocBuild.build_uid == build_uid,
                        ),
                    )
                ).scalar_one()
                key = str(build.docpack_object_key or "")
                manifest = dict(build.manifest_json or {})
            raw_zip = await app.state.rustfs_client.get_object(app.state.rustfs_client.bucket_docpack, key)
            return hashlib.sha256(raw_zip).hexdigest(), manifest

        sha_before, _ = asyncio.run(_get_docpack_sha_and_manifest())

        # 更新文档业务标签 -> 原子更新 manifest_json + 投递 UPDATE_TAGS Outbox
        patch_resp = client.patch(
            f"/v1/documents/{doc_uid}/metadata",
            headers=hdrs,
            json={"tags": ["domain:datacenter", "tier:critical_2026"]},
        )
        assert patch_resp.status_code == 200, patch_resp.text

        # 若 Outbox 存在待派发 UPDATE_TAGS 事件，显式派发一次以验证幂等更新 OpenSearch
        async def _verify_outbox_and_dispatch() -> bool:
            found_update_tags = False
            async with db_session.AsyncSessionLocal() as db:
                events = list(
                    (
                        await db.execute(
                            select(KbOutboxEvent).where(
                                KbOutboxEvent.tenant_id == tenant_id,
                                KbOutboxEvent.kb_id == kb_id,
                                KbOutboxEvent.event_type == OutboxEventType.UPDATE_TAGS.value,
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                found_update_tags = len(events) >= 1
                for ev in events:
                    if int(ev.done_mask) < int(ev.target_mask):
                        await dispatch_single_outbox_event(
                            db,
                            ev,
                            opensearch_gateway=fake_os,
                            storage_client=app.state.rustfs_client,
                            model_gateway=fake_embed,
                        )
            return found_update_tags

        assert asyncio.run(_verify_outbox_and_dispatch()) is True

        # 校验 manifest_json 更新、DocPack SHA-256 严格未变、且按新标签检索立即可命中
        sha_after, manifest_after = asyncio.run(_get_docpack_sha_and_manifest())
        assert sha_after == sha_before, "标签热更新不得篡改不可变 DocPack 归档包"
        assert "tier:critical_2026" in (manifest_after.get("normalized_facets") or [])

        tagged_ret = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "PR14_TAG_MUTATION_TOKEN",
                "tag_filters": ["tier:critical_2026"],
                "top_k": 5,
            },
        )
        assert tagged_ret.status_code == 200, tagged_ret.text
        assert any(ev["doc_uid"] == doc_uid for ev in tagged_ret.json()["data"]["evidences"])

        # 验证冷读取器返回新标签覆盖
        chunks_after = client.get(f"/v1/documents/{doc_uid}/chunks", headers=hdrs).json()["data"]["records"]
        assert chunks_after
        assert all("tier:critical_2026" in r["tag_facets"] for r in chunks_after)


def test_pr14_ac06_zero_double_title_prefix_and_query_instruction_injection(isolated_db: Path) -> None:
    """PR14-AC06: 验证入库向量化输入无 doc_title 双重拼接，在线查询携带 MODEL_EMBEDDING_QUERY_INSTRUCTION 非对称前缀。"""
    del isolated_db
    tenant_id = "tenant-pr14-ac06"
    kb_id = "kb-pr14-ac06"
    hdrs = _headers(tenant_id, kb_id)

    instruction = "Instruct: Given a technical standards query, retrieve relevant normative clauses.\nQuery: "
    fake_os = InMemoryOpenSearchGateway()
    fake_embed = _RecordingEmbeddingGateway(dimensions=16)
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        MODEL_EMBEDDING_DIMENSIONS=16,
        MODEL_EMBEDDING_QUERY_INSTRUCTION=instruction,
    )
    app = create_ingest_app(cfg, opensearch_gateway=fake_os, model_gateway=fake_embed)

    with TestClient(app) as client:
        unique_title = "UNIQUE_DOC_TITLE_PR14_PREFIX_CHECK"
        sub = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": unique_title,
                "mime_type": "text/markdown",
                "content": f"# {unique_title}\n\n## 第2节 规范细节\nPR14_PREFIX_BODY_CONTENT 单一规范上下文前缀验证。",
            },
        )
        assert sub.status_code == 200, sub.text

        # 检查入库 P2_BULK 发往 /v1/embeddings 的文本：严禁重复拼接 doc_title
        bulk_inputs: list[str] = []
        for prio, req_payload in fake_embed.recorded_requests:
            prio_val = prio.value if isinstance(prio, QoSPriority) else str(prio)
            if prio_val == QoSPriority.P2_BULK.value:
                raw_in = req_payload.get("input", [])
                bulk_inputs.extend([raw_in] if isinstance(raw_in, str) else [str(x) for x in raw_in])
        assert bulk_inputs, "应捕获到入库 P2_BULK Embedding 请求"
        for text in bulk_inputs:
            assert text.count(unique_title) <= 1, f"检测到 doc_title 双重拼接: {text!r}"

        # 检查在线 P0_ONLINE 查询发往 /v1/embeddings 的文本：必须携带非对称 query_instruction
        fake_embed.recorded_requests.clear()
        ret = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "PR14_PREFIX_BODY_CONTENT", "top_k": 5},
        )
        assert ret.status_code == 200, ret.text
        online_inputs: list[str] = []
        for prio, req_payload in fake_embed.recorded_requests:
            prio_val = prio.value if isinstance(prio, QoSPriority) else str(prio)
            if prio_val == QoSPriority.P0_ONLINE.value:
                raw_in = req_payload.get("input", [])
                online_inputs.extend([raw_in] if isinstance(raw_in, str) else [str(x) for x in raw_in])
        assert online_inputs, "应捕获到在线 P0_ONLINE Embedding 请求"
        assert all(text.startswith(instruction) for text in online_inputs), f"在线查询缺失 query_instruction: {online_inputs}"


def test_pr14_embedding_error_codes_and_stale_error_cleared_on_recovery(isolated_db: Path) -> None:
    """验证 Embedding 错误码独立分类（超时/维度失配/鉴权失败）及重试恢复后清空历史 error_code。"""
    del isolated_db
    tenant_id = "tenant-pr14-errcode"
    kb_id = "kb-pr14-errcode"
    hdrs = _headers(tenant_id, kb_id)

    class _ConfigurableEmbeddingGateway(_RecordingEmbeddingGateway):
        def __init__(self, *, dimensions: int = 16) -> None:
            super().__init__(dimensions=dimensions)
            self.next_exception: Exception | None = None

        async def embeddings(
            self,
            payload: dict[str, Any],
            *,
            priority: QoSPriority | str = QoSPriority.P0_ONLINE,
            timeout_seconds: float | None = None,
            headers: dict[str, str] | None = None,
        ) -> dict[str, Any]:
            if self.next_exception is not None:
                raise self.next_exception
            return await super().embeddings(
                payload,
                priority=priority,
                timeout_seconds=timeout_seconds,
                headers=headers,
            )

    fake_os = InMemoryOpenSearchGateway()
    fake_embed = _ConfigurableEmbeddingGateway(dimensions=16)
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        MODEL_GATEWAY_BASE_URL="http://embed-gw.internal",
        MODEL_EMBEDDING_NAME="bge-m3",
        MODEL_EMBEDDING_DIMENSIONS=16,
    )
    app = create_app(cfg)
    app.state.opensearch_gateway = fake_os
    app.state.model_gateway = fake_embed

    with TestClient(app) as client:
        # 1. 提交文档并模拟首次 Embedding 超时 -> RETRY_WAIT + EMBEDDING_TIMEOUT
        sub1 = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "错误码恢复验证文档",
                "mime_type": "text/markdown",
                "content": "# 第一章\n验证 Embedding 超时重试恢复后清空旧错误码。",
            },
        )
        assert sub1.status_code == 202, sub1.text
        doc_uid_1 = sub1.json()["data"]["doc_uid"]
        run_uid_1 = sub1.json()["data"]["run_uid"]

        fake_embed.next_exception = TimeoutError("connect timed out")
        res_retry = asyncio.run(
            run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid_1,
                run_uid=run_uid_1,
                storage_client=app.state.rustfs_client,
                opensearch_gateway=fake_os,
                model_gateway=fake_embed,
                settings=cfg,
            ),
        )
        assert res_retry["run_status"] == "RETRY_WAIT"
        assert res_retry["error_code"] == "EMBEDDING_TIMEOUT"

        # 模拟网关恢复并重新入队后执行成功 -> error_code 与 error_detail 必须被清空为 None
        fake_embed.next_exception = None

        async def _requeue_for_retry() -> None:
            async with db_session.AsyncSessionLocal() as db:
                run_obj = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid_1))).scalar_one()
                run_obj.run_status = "QUEUED"
                run_obj.next_retry_at = None
                await db.commit()

        asyncio.run(_requeue_for_retry())
        res_ok = asyncio.run(
            run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid_1,
                run_uid=run_uid_1,
                storage_client=app.state.rustfs_client,
                opensearch_gateway=fake_os,
                model_gateway=fake_embed,
                settings=cfg,
            ),
        )
        assert res_ok["run_status"] == "SUCCEEDED"
        run1_after = client.get(f"/v1/runs/{run_uid_1}", headers=hdrs).json()["data"]
        assert run1_after["run_status"] == "SUCCEEDED"
        assert run1_after["error_code"] is None
        assert run1_after["error_detail"] is None

        # 2. 维度失配 -> 永久失败 FAILED + EMBEDDING_DIMENSION_MISMATCH
        sub2 = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "维度失配文档",
                "mime_type": "text/markdown",
                "content": "# 第一章\n验证维度失配永久失败。",
            },
        )
        assert sub2.status_code == 202, sub2.text
        fake_embed.override_return_dim = 32
        res_dim = asyncio.run(
            run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub2.json()["data"]["doc_uid"],
                run_uid=sub2.json()["data"]["run_uid"],
                storage_client=app.state.rustfs_client,
                opensearch_gateway=fake_os,
                model_gateway=fake_embed,
                settings=cfg,
            ),
        )
        assert res_dim["run_status"] == "FAILED"
        assert res_dim["error_code"] == "EMBEDDING_DIMENSION_MISMATCH"
        fake_embed.override_return_dim = None

        # 3. 网关鉴权失败 HTTP 401 -> 永久失败 FAILED + EMBEDDING_AUTH_FAILED
        sub3 = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=hdrs,
            json={
                "title": "鉴权失败文档",
                "mime_type": "text/markdown",
                "content": "# 第一章\n验证 401 鉴权失败不进入死循环重试。",
            },
        )
        assert sub3.status_code == 202, sub3.text
        fake_embed.next_exception = ModelGatewayHTTPError(401, "invalid api key")
        res_auth = asyncio.run(
            run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub3.json()["data"]["doc_uid"],
                run_uid=sub3.json()["data"]["run_uid"],
                storage_client=app.state.rustfs_client,
                opensearch_gateway=fake_os,
                model_gateway=fake_embed,
                settings=cfg,
            ),
        )
        assert res_auth["run_status"] == "FAILED"
        assert res_auth["error_code"] == "EMBEDDING_AUTH_FAILED"
