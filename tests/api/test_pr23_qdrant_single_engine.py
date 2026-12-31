# -*- coding: utf-8 -*-
"""PR23 Qdrant 单引擎收口与 OpenSearch 彻底退役端到端 API 验收测试（PR23-AC01..AC07）。"""

from __future__ import annotations

import asyncio
import copy
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient
from sqlalchemy import delete, func, select

from app.core.config import BaseConfig
from app.core.enums import BuildStatus, QoSPriority
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayProbeResult, ModelGatewayProbeState
from app.integrations.vector_store import ALLOWED_PAYLOAD_SCALAR_KEYS, VectorCollectionTarget
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocBuild, KbIngestRun
from app.pipelines.contracts import ChunkRecord
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.services.publication.cleanup import cleanup_build_artifacts
from app.services.publication.indexer import build_chunk_doc_id, index_and_verify_build
from app.services.publication.transitions import publish_verified_build, verify_build_index
from app.services.releases.backfill_lease import reserve_backfill_dispatch_slot
from app.services.releases.evolution import run_backfill_batch
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore, deterministic_unit_vector
from tests.fixtures.pr01_baseline import load_baseline_markdown_v1, load_baseline_native_chinese_pdf_bytes
from tests.ingest_support import create_ingest_app


def _headers(
    tenant_id: str,
    kb_id: str,
    *,
    authorized_kb_ids: str | None = None,
    role: str = "admin",
) -> dict[str, str]:
    """构造多租户、授权范围与角色请求头。"""
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": authorized_kb_ids or kb_id,
        "X-User-Role": role,
    }


class _SwitchableEmbeddingGateway(DeterministicEmbeddingGateway):
    """支持按优先级注入故障的确定性 Embedding 测试替身。"""

    def __init__(self, *, dimensions: int = 1024) -> None:
        super().__init__(dimensions=dimensions)
        self.fail_on_priority: set[str] = set()

    async def embeddings(
        self,
        payload: dict[str, Any],
        *,
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        del timeout_seconds, headers
        prio = priority.value if isinstance(priority, QoSPriority) else str(priority)
        if prio in self.fail_on_priority or "*" in self.fail_on_priority:
            raise TimeoutError(f"simulated embedding outage ({prio})")
        raw_input = payload.get("input", [])
        inputs = [raw_input] if isinstance(raw_input, str) else list(raw_input)
        return {
            "data": [{"index": idx, "embedding": deterministic_unit_vector(str(text), dim=self.dimensions)} for idx, text in enumerate(inputs)],
        }

    async def probe_health(
        self,
        *,
        timeout_seconds: float = 2.0,
        required_models: tuple[str, ...] = (),
    ) -> ModelGatewayProbeResult:
        del timeout_seconds, required_models
        if "*" in self.fail_on_priority:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail="simulated embedding outage",
            )
        return ModelGatewayProbeResult(
            state=ModelGatewayProbeState.AVAILABLE,
            is_healthy=True,
            detail="embedding ready",
        )


def test_pr23_ac01_single_engine_ingest_protocols_and_zero_text_payload(isolated_db: Path) -> None:
    """PR23-AC01: 零 OpenSearch 端到端上传 Markdown/PDF/含表文档，校验 REST/Dify/MCP/DocPack 与 Qdrant 零正文 Payload。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac01"
    kb_id = "kb-pr23-ac01"
    hdrs = _headers(tenant_id, kb_id)

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        MODEL_EMBEDDING_DIMENSIONS=1024,
    )
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        # 1. 就绪探针必须汇报 qdrant，严禁残留 opensearch 组件
        ready_resp = client.get("/v1/health/ready")
        assert ready_resp.status_code == 200, ready_resp.text
        components = ready_resp.json()["data"]["components"]
        assert "qdrant" in components
        assert "opensearch" not in components

        # 2. 上传基线 Markdown、含表 Markdown、原生中文 PDF
        md_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "PR23 基线规程文档",
                "mime_type": "text/markdown",
                "content": load_baseline_markdown_v1(),
            },
        )
        assert md_resp.status_code == 200, md_resp.text
        md_doc_uid = md_resp.json()["data"]["doc_uid"]

        table_rows = "\n".join(
            [
                "| 110kV | 200kV | 60s |",
                "| 220kV | 395kV | 60s |",
                *(f"| {10 + idx}kV | {35 + idx * 5}kV | 60s |" for idx in range(20)),
            ]
        )
        tbl_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "变电站主变耐压试验参数表",
                "mime_type": "text/markdown",
                "content": (
                    "# 第一章 试验标准\n\n"
                    "第3.1条 主变压器交接试验耐压标准见下表（PR23_TABLE_TOKEN）。\n\n"
                    "| 电压等级 | 工频耐压 | 持续时间 |\n"
                    "| --- | --- | --- |\n"
                    f"{table_rows}\n"
                ),
            },
        )
        assert tbl_resp.status_code == 200, tbl_resp.text
        tbl_doc_uid = tbl_resp.json()["data"]["doc_uid"]

        pdf_bytes = load_baseline_native_chinese_pdf_bytes()
        pdf_resp = client.post(
            "/v1/documents/upload?wait_timeout_ms=10000",
            headers=hdrs,
            files={"file": ("native_chinese.pdf", pdf_bytes, "application/pdf")},
        )
        assert pdf_resp.status_code == 200, pdf_resp.text
        pdf_doc_uid = pdf_resp.json()["data"]["doc_uid"]

        # 3. 逐点核查 Qdrant 存储：严禁正文/标题/坐标，仅允许白名单标量，且 dense+sparse 同时存在
        all_points = store.all_points()
        assert len(all_points) >= 3
        for pt in all_points:
            payload = pt["payload"]
            assert set(payload.keys()) <= ALLOWED_PAYLOAD_SCALAR_KEYS
            for forbidden in ("chunk_text", "raw_text", "doc_title", "heading_path", "prov_boxes", "text"):
                assert forbidden not in payload
            assert len(pt["dense_vector"]) == 1024
            assert len(pt["sparse_vector"]) > 0

        # 4. REST /v1/retrieve、Dify、MCP (kb_search / kb_read / kb_query_table) 与 DocPack 精读全通
        ret_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "220kV 工频耐压 395kV PR23_TABLE_TOKEN", "top_k": 5},
        )
        assert ret_resp.status_code == 200, ret_resp.text
        evidences = ret_resp.json()["data"]["evidences"]
        assert any(ev["doc_uid"] == tbl_doc_uid for ev in evidences)

        dify_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": kb_id,
                "query": "主变压器交接试验耐压标准",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
            },
        )
        assert dify_resp.status_code == 200, dify_resp.text
        assert len(dify_resp.json()["records"]) >= 1

        mcp_search = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "kb_search", "arguments": {"query": "PR23_TABLE_TOKEN", "top_k": 3}},
            },
        )
        assert mcp_search.status_code == 200
        assert not mcp_search.json()["result"].get("isError")

        mcp_read = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "kb_read", "arguments": {"doc_uid": md_doc_uid, "page_range": [1, 1]}},
            },
        )
        assert mcp_read.status_code == 200
        assert not mcp_read.json()["result"].get("isError")

        tables_resp = client.get(f"/v1/tables?doc_uid={tbl_doc_uid}", headers=hdrs)
        assert tables_resp.status_code == 200
        tables = tables_resp.json()["data"]
        assert isinstance(tables, list)
        assert len(tables) >= 1
        table_uid = tables[0]["table_uid"]

        mcp_table = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "kb_query_table",
                    "arguments": {"table_uid": table_uid, "filters": [{"column": "电压等级", "op": "eq", "value": "220kV"}]},
                },
            },
        )
        assert mcp_table.status_code == 200
        assert "395kV" in mcp_table.json()["result"]["content"][0]["text"]

        pdf_dom = client.get(f"/v1/documents/{pdf_doc_uid}/dom", headers=hdrs)
        assert pdf_dom.status_code == 200
        pdf_preview = client.get(f"/v1/documents/{pdf_doc_uid}/pages/1/preview", headers=hdrs)
        assert pdf_preview.status_code == 200
        pdf_docpack = client.get(f"/v1/documents/{pdf_doc_uid}/docpack?entry=manifest.json", headers=hdrs)
        assert pdf_docpack.status_code == 200


def test_pr23_ac02_five_chinese_query_types_and_instant_synonym_effect(isolated_db: Path) -> None:
    """PR23-AC02: 5 类中文查询（语义、精确文号+条款、ASCII设备型号、免重建同义词、标题全拼防正文同音污染）。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac02"
    kb_id = "kb-pr23-ac02"
    hdrs = _headers(tenant_id, kb_id)

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(ENV="test", MODEL_EMBEDDING_DIMENSIONS=1024)
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        # 1. 文档 A：标准文号 + 条款 + 型号 + 目标标题
        doc_a = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "主变压器油色谱在线监测规程",
                "mime_type": "text/markdown",
                "content": (
                    "# 第四章 巡视与诊断\n\n"
                    "GB/T 50001-2024 第4.2条 规定全封闭组合电器配用 SF6-252kV-LW30 型断路器，"
                    "其乙炔注意值不得超过 5uL/L，微水含量须按季度复测。\n"
                ),
            },
        )
        assert doc_a.status_code == 200, doc_a.text
        doc_a_uid = doc_a.json()["data"]["doc_uid"]

        # 2. 文档 B（干扰文档）：标题无关，但正文放同音干扰词“朱边压器”
        doc_b = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "后勤办公用品申领记录",
                "mime_type": "text/markdown",
                "content": ("# 采购明细\n\n办公室普通耗材记录，注：文本中出现同音干扰词朱边压器、朱边压器、朱边压器，与变电设备无关。\n"),
            },
        )
        assert doc_b.status_code == 200, doc_b.text
        doc_b_uid = doc_b.json()["data"]["doc_uid"]

        # 查询 ① 语义问句
        q1 = client.post("/v1/retrieve", headers=hdrs, json={"query": "全封闭组合电器断路器乙炔注意值与微水复测", "top_k": 3})
        assert q1.status_code == 200
        assert q1.json()["data"]["evidences"][0]["doc_uid"] == doc_a_uid

        # 查询 ② 精确标准文号与条款号（走 PG 精确锚点 Protected Pool 置顶）
        q2 = client.post("/v1/retrieve", headers=hdrs, json={"query": "GB/T 50001-2024 第4.2条", "top_k": 3})
        assert q2.status_code == 200
        assert q2.json()["data"]["evidences"][0]["doc_uid"] == doc_a_uid

        # 查询 ③ 英文数字设备型号
        q3 = client.post("/v1/retrieve", headers=hdrs, json={"query": "SF6-252kV-LW30", "top_k": 3})
        assert q3.status_code == 200
        assert q3.json()["data"]["evidences"][0]["doc_uid"] == doc_a_uid

        # 查询 ④ 通过公开标签池 API 登记受控同义词（不重传、不重建索引）后，用新别名立即命中
        tag_attach = client.patch(
            f"/v1/documents/{doc_a_uid}/metadata",
            headers=hdrs,
            json={"tags": ["equipment:全封闭组合电器"]},
        )
        assert tag_attach.status_code == 200, tag_attach.text

        pool_resp = client.get("/v1/admin/tags/pool", headers=hdrs)
        assert pool_resp.status_code == 200, pool_resp.text
        pool_items = pool_resp.json()["data"]["tags"]
        target_tag = next(item for item in pool_items if item["canonical_name"] == "全封闭组合电器")
        patch_resp = client.patch(
            f"/v1/admin/tags/{target_tag['id']}",
            headers=hdrs,
            json={"aliases": ["GIS组合开关柜", "气绝缘母线舱"]},
        )
        assert patch_resp.status_code == 200, patch_resp.text

        syn_resp = client.get("/v1/lexicon/synonyms", headers=hdrs)
        assert syn_resp.status_code == 200, syn_resp.text
        assert "全封闭组合电器" in syn_resp.json()["data"]["synonyms"].get("GIS组合开关柜", [])

        # 关闭向量回退使测试严格验证稀疏同义词注入链路（使用仅含别名的查询词）
        embed.fail_on_priority.add(QoSPriority.P0_ONLINE.value)
        q4_rest = client.post("/v1/retrieve", headers=hdrs, json={"query": "GIS组合开关柜", "top_k": 3})
        assert q4_rest.status_code == 200, q4_rest.text
        q4_evidences = q4_rest.json()["data"]["evidences"]
        assert q4_evidences
        assert q4_evidences[0]["doc_uid"] == doc_a_uid

        q4_mcp = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "kb_search", "arguments": {"query": "GIS组合开关柜", "top_k": 3}},
            },
        )
        assert q4_mcp.status_code == 200
        assert doc_a_uid in q4_mcp.json()["result"]["content"][0]["text"] or "SF6-252kV-LW30" in q4_mcp.json()["result"]["content"][0]["text"]

        # 查询 ⑤ 文档标题全拼查询（纯稀疏模式验证标题全拼命中 doc_a，且正文同音干扰 doc_b 不污染前列）
        q5 = client.post("/v1/retrieve", headers=hdrs, json={"query": "zhubianyaqi", "top_k": 3})
        assert q5.status_code == 200, q5.text
        q5_evidences = q5.json()["data"]["evidences"]
        assert q5_evidences
        assert q5_evidences[0]["doc_uid"] == doc_a_uid
        assert all(ev["doc_uid"] != doc_b_uid for ev in q5_evidences)


def test_pr23_ac03_dual_target_verify_blocks_half_publish_and_fences_stale_epoch(isolated_db: Path) -> None:
    """PR23-AC03: Qdrant 缺 1 点、PG 缺 1 行、过期 epoch 重放与 v2 向量模型故障均阻断发布，v1 始终可读。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac03"
    kb_id = "kb-pr23-ac03"
    hdrs = _headers(tenant_id, kb_id)

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(ENV="test", MODEL_EMBEDDING_DIMENSIONS=1024)
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        v1 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "client_doc_id": "ac03-doc",
                "title": "主网保护定值单",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\nV1_STABLE_TOKEN 距离保护一段定值为 0.85 欧姆。\n",
            },
        )
        assert v1.status_code == 200, v1.text
        doc_uid = v1.json()["data"]["doc_uid"]
        v1_build_uid = v1.json()["data"]["build_uid"]

        # 场景 ④：v2 向量模型失败 -> 阻断换版，v1 持续可读
        embed.fail_on_priority.add(QoSPriority.P1_FASTTRACK.value)
        embed.fail_on_priority.add(QoSPriority.P2_BULK.value)
        v2_fail = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "client_doc_id": "ac03-doc",
                "title": "主网保护定值单",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\nV2_FAILED_TOKEN 距离保护一段定值为 0.99 欧姆。\n",
            },
        )
        assert v2_fail.status_code in (200, 202)
        embed.fail_on_priority.clear()

        ret_v1 = client.post("/v1/retrieve", headers=hdrs, json={"query": "V1_STABLE_TOKEN", "top_k": 3})
        assert ret_v1.status_code == 200
        assert any("V1_STABLE_TOKEN" in ev["content"] for ev in ret_v1.json()["data"]["evidences"])

    # 场景 ①②③：直接用双目标写入与发布状态机注入 Qdrant 缺 1 点、PG 缺 1 行、过期 epoch 重放
    async def _verify_half_failure_and_stale_epoch() -> None:
        target = VectorCollectionTarget(
            tenant_id=tenant_id,
            kb_id=kb_id,
            generation=1,
            dimensions=1024,
            model="embedding-default",
            allow_lexical_fallback=True,
        )
        b_qdrant_missing = "build-ac03-qdrant-missing"
        b_pg_missing = "build-ac03-pg-missing"
        chunks_a = [
            ChunkRecord(
                chunk_uid=f"{b_qdrant_missing}-c0",
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=3,
                build_uid=b_qdrant_missing,
                chunk_index=0,
                node_id="n0",
                parent_node_id=None,
                doc_title="主网保护定值单",
                heading_path="第一章",
                chunk_text="缺失测试第一段",
                raw_text="缺失测试第一段",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=8,
            ),
            ChunkRecord(
                chunk_uid=f"{b_qdrant_missing}-c1",
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=3,
                build_uid=b_qdrant_missing,
                chunk_index=1,
                node_id="n1",
                parent_node_id=None,
                doc_title="主网保护定值单",
                heading_path="第二章",
                chunk_text="缺失测试第二段",
                raw_text="缺失测试第二段",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=8,
            ),
        ]
        # 写入双目标后删除 Qdrant 1 个点 -> verify_build 必须返回 False
        res = await index_and_verify_build(
            store,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=3,
            generation=1,
            build_uid=b_qdrant_missing,
            chunks=chunks_a,
            target=target,
            model_gateway=embed,
            embedding_dim=1024,
        )
        assert res.verified is True
        pid0 = build_chunk_doc_id(b_qdrant_missing, 0)
        assert store.delete_single_point_for_test(target.collection, pid0) is True
        assert (
            await store.verify_build(
                target,
                build_uid=b_qdrant_missing,
                doc_uid=doc_uid,
                doc_version=3,
                expected_chunks={pid0: 0, build_chunk_doc_id(b_qdrant_missing, 1): 1},
                non_empty_sparse_ids={pid0, build_chunk_doc_id(b_qdrant_missing, 1)},
            )
            is False
        )

        # 写入双目标后删除 PG kb_chunk_evidences 1 行 -> verify_build_index 必须阻断
        chunks_b = [
            ChunkRecord(
                chunk_uid=f"{b_pg_missing}-c0",
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=4,
                build_uid=b_pg_missing,
                chunk_index=0,
                node_id="n0",
                parent_node_id=None,
                doc_title="主网保护定值单",
                heading_path="第一章",
                chunk_text="PG缺失第一段",
                raw_text="PG缺失第一段",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=8,
            ),
            ChunkRecord(
                chunk_uid=f"{b_pg_missing}-c1",
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=4,
                build_uid=b_pg_missing,
                chunk_index=1,
                node_id="n1",
                parent_node_id=None,
                doc_title="主网保护定值单",
                heading_path="第二章",
                chunk_text="PG缺失第二段",
                raw_text="PG缺失第二段",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=8,
            ),
        ]
        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocBuild(
                    build_uid=b_pg_missing,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=4,
                    generation=1,
                    run_uid="run-ac03-pg-missing",
                    run_epoch=2,
                    release_code="default-enterprise@1",
                    build_status=BuildStatus.INDEXING.value,
                    raw_object_key="raw/ac03-v4.md",
                    chunk_count=2,
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid="run-ac03-pg-missing",
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=4,
                    generation=1,
                    release_code="default-enterprise@1",
                    build_uid=b_pg_missing,
                    run_status="RUNNING",
                    current_stage="indexing",
                    worker_owner="worker-new",
                    run_epoch=2,
                ),
            )
            await db.commit()

        res_b = await index_and_verify_build(
            store,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=4,
            generation=1,
            build_uid=b_pg_missing,
            chunks=chunks_b,
            target=target,
            model_gateway=embed,
            embedding_dim=1024,
        )
        assert res_b.verified is True
        assert res_b.proof is not None

        # 删除 PG 中 1 行证据，再用不完整 proof 调用 verify_build_index 应拒绝；过期 epoch=1 调用也应被围栏拒绝
        async with db_session.AsyncSessionLocal() as db:
            await db.execute(
                delete(KbChunkEvidence).where(
                    KbChunkEvidence.build_uid == b_pg_missing,
                    KbChunkEvidence.chunk_index == 0,
                ),
            )
            await db.commit()

            pg_left = int(
                (
                    await db.execute(
                        select(func.count(KbChunkEvidence.id)).where(KbChunkEvidence.build_uid == b_pg_missing),
                    )
                ).scalar_one()
            )
            assert pg_left == 1

            stale_res = await verify_build_index(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid="run-ac03-pg-missing",
                build_uid=b_pg_missing,
                worker_owner="worker-old",
                expected_epoch=1,
                proof=res_b.proof,
            )
            assert stale_res.applied is False

            # 用当前持有者 epoch=2 但因 PG 仅剩 1 行证据，verify_build_index 也必须拒绝推进 VERIFIED
            pg_mismatch_res = await verify_build_index(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid="run-ac03-pg-missing",
                build_uid=b_pg_missing,
                worker_owner="worker-new",
                expected_epoch=2,
                proof=res_b.proof,
            )
            assert pg_mismatch_res.applied is False

            # 尝试用过期 epoch=1 直接发布也必须被围栏拒绝
            pub_stale = await publish_verified_build(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                run_uid="run-ac03-pg-missing",
                build_uid=b_pg_missing,
                worker_owner="worker-old",
                expected_epoch=1,
            )
            assert pub_stale.applied is False

            # 生效指针必须仍指向 v1
            ptr = (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.doc_uid == doc_uid,
                        KbActivePointer.generation == 1,
                    ),
                )
            ).scalar_one()
            assert ptr.active_build_uid == v1_build_uid
            assert int(ptr.active_doc_version) == 1

    asyncio.run(_verify_half_failure_and_stale_epoch())


def test_pr23_ac04_docpack_backfill_resume_concurrent_writes_and_cas_switch(isolated_db: Path) -> None:
    """PR23-AC04: 从 DocPack 续跑回填存量代际 + 并发增删改追平 + 并发 CAS 切代仅唯一胜者成功。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac04"
    kb_id = "kb-pr23-ac04"
    hdrs = _headers(tenant_id, kb_id)

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(ENV="test", MODEL_EMBEDDING_DIMENSIONS=1024)
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        # 1. 先上传 2 篇文档作为 generation=1 存量数据（具备真实 RustFS DocPack）
        d1 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "client_doc_id": "ac04-keep",
                "title": "保留规程文档",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\nAC04_KEEP_V1 变压器本体巡视要点。\n",
            },
        )
        assert d1.status_code == 200, d1.text
        keep_uid = d1.json()["data"]["doc_uid"]

        d2 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "client_doc_id": "ac04-del",
                "title": "待删除旧规程",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\nAC04_DELETED_TOKEN 已废止文档内容。\n",
            },
        )
        assert d2.status_code == 200, d2.text
        del_uid = d2.json()["data"]["doc_uid"]

        # 2. 创建 generation=2 的新 Qdrant 方案（activate=false）
        gen2_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
        gen2_def["index_contract"]["vector_provider"] = "qdrant"
        gen2_def["index_contract"]["embedding"]["dimensions"] = 1024
        gen2_def["index_contract"]["allow_lexical_fallback"] = True
        rel_resp = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={
                "release_code": "rel-pr23-g2",
                "definition": gen2_def,
                "activate": False,
            },
        )
        assert rel_resp.status_code in (200, 201), rel_resp.text

        # 获取当前绑定 revision
        rel_list = client.get(f"/v1/admin/kbs/{kb_id}/releases", headers=hdrs).json()["data"]
        rev = int(rel_list["revision"])

        # 3. 启动回填
        bf_start = client.post(
            "/v1/releases/backfill",
            headers=hdrs,
            json={
                "kb_id": kb_id,
                "target_release_code": "rel-pr23-g2",
                "expected_revision": rev,
            },
        )
        assert bf_start.status_code == 200, bf_start.text
        target_gen = int(bf_start.json()["data"]["backfill_generation"])
        rev_after_start = int(bf_start.json()["data"]["revision"])

        # 4. 模拟中途执行一轮（batch_size=1）后中断，再并发上传 v2、修改标签、删除 d2
        async def _tick(limit: int = 1) -> Any:
            async with db_session.AsyncSessionLocal() as db:
                reserved, _, _ = await reserve_backfill_dispatch_slot(db)
                if reserved is None:
                    return None
                bid, tok = reserved
                return await run_backfill_batch(
                    db,
                    storage=app.state.rustfs_client,
                    vector_store=store,
                    model_gateway=embed,
                    binding_id=bid,
                    dispatch_token=tok,
                    batch_size=limit,
                )

        first_tick = asyncio.run(_tick(1))
        assert first_tick is not None
        assert len(first_tick.synced_doc_uids) >= 1

        # 回填期间并发操作：换版 keep_uid -> v2、改标、删除 del_uid
        d1_v2 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "client_doc_id": "ac04-keep",
                "title": "保留规程文档",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\nAC04_KEEP_V2 升级版主变巡视条款。\n",
            },
        )
        assert d1_v2.status_code == 200, d1_v2.text

        tag_resp = client.patch(
            f"/v1/documents/{keep_uid}/metadata",
            headers=hdrs,
            json={"tags": ["doc_kind:安规"]},
        )
        assert tag_resp.status_code == 200, tag_resp.text

        del_resp = client.delete(f"/v1/documents/{del_uid}", headers=hdrs)
        assert del_resp.status_code == 200, del_resp.text

        # 5. 重启续跑至全部就绪
        for _ in range(5):
            prog = client.get(f"/v1/releases/backfill?kb_id={kb_id}", headers=hdrs).json()["data"]
            if (prog.get("watermark") or {}).get("status") == "ready":
                break
            asyncio.run(_tick(16))

        prog_final = client.get(f"/v1/releases/backfill?kb_id={kb_id}", headers=hdrs).json()["data"]
        assert (prog_final.get("watermark") or {}).get("status") == "ready", prog_final

        # 6. 两次相同 expected_revision 的切代请求：仅首次成功，第二次返回 CAS 冲突
        sw1 = client.post(
            "/v1/releases/switch",
            headers=hdrs,
            json={
                "kb_id": kb_id,
                "target_generation": target_gen,
                "target_release_code": "rel-pr23-g2",
                "expected_revision": rev_after_start,
            },
        )
        assert sw1.status_code == 200, sw1.text

        sw2 = client.post(
            "/v1/releases/switch",
            headers=hdrs,
            json={
                "kb_id": kb_id,
                "target_generation": target_gen,
                "target_release_code": "rel-pr23-g2",
                "expected_revision": rev_after_start,
            },
        )
        assert sw2.status_code == 409, sw2.text

        # 7. 切代后校验：v2 与新标签生效，已删文档零复活
        q_keep = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "AC04_KEEP_V2", "top_k": 5, "tag_filters": ["doc_kind:安规"]},
        )
        assert q_keep.status_code == 200, q_keep.text
        assert any("AC04_KEEP_V2" in ev["content"] for ev in q_keep.json()["data"]["evidences"])

        q_del = client.post("/v1/retrieve", headers=hdrs, json={"query": "AC04_DELETED_TOKEN", "top_k": 5})
        assert q_del.status_code == 200
        assert all(ev["doc_uid"] != del_uid for ev in q_del.json()["data"]["evidences"])


def test_pr23_ac05_cross_kb_isolation_revocation_deletion_and_symmetric_cleanup(isolated_db: Path) -> None:
    """PR23-AC05: 跨库越权零命中、删除即时不可见，以及 Qdrant + PG kb_chunk_evidences 对称清理。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac05"
    hdr_alpha = _headers(tenant_id, "kb-alpha", authorized_kb_ids="kb-alpha")
    hdr_bravo = _headers(tenant_id, "kb-bravo", authorized_kb_ids="kb-bravo")
    hdr_dual_bravo = _headers(tenant_id, "kb-bravo", authorized_kb_ids="kb-alpha,kb-bravo")
    hdr_alpha_try_bravo = _headers(tenant_id, "kb-bravo", authorized_kb_ids="kb-alpha")

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(ENV="test", MODEL_EMBEDDING_DIMENSIONS=1024)
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        r_a = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdr_alpha,
            json={
                "title": "Alpha 规程",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\n第1.1条 ALPHA_SENTINEL 通用条款。\n",
            },
        )
        assert r_a.status_code == 200
        r_a.json()["data"]["doc_uid"]
        alpha_build_uid = r_a.json()["data"]["build_uid"]

        r_b = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdr_bravo,
            json={
                "title": "Bravo 涉密规程",
                "mime_type": "text/markdown",
                "content": "# 第一章\n\n第1.1条 BRAVO_SECRET_SENTINEL 机密调度参数。\n",
            },
        )
        assert r_b.status_code == 200
        bravo_doc_uid = r_b.json()["data"]["doc_uid"]
        bravo_build_uid = r_b.json()["data"]["build_uid"]

        # 1. 双库凭证确认 Bravo 目标真实存在
        dual_q = client.post("/v1/retrieve", headers=hdr_dual_bravo, json={"query": "BRAVO_SECRET_SENTINEL", "top_k": 3})
        assert dual_q.status_code == 200
        assert any(ev["doc_uid"] == bravo_doc_uid for ev in dual_q.json()["data"]["evidences"])

        # 2. 仅 kb-alpha 凭证越权查 kb-bravo 返回 403/40301，在 kb-alpha 下查询哨兵零命中
        denied = client.post("/v1/retrieve", headers=hdr_alpha_try_bravo, json={"query": "BRAVO_SECRET_SENTINEL", "top_k": 3})
        assert denied.status_code == 403
        assert denied.json()["code"] == 40301

        isolated_q = client.post("/v1/retrieve", headers=hdr_alpha, json={"query": "BRAVO_SECRET_SENTINEL", "top_k": 3})
        assert isolated_q.status_code == 200
        assert all(ev["doc_uid"] != bravo_doc_uid for ev in isolated_q.json()["data"]["evidences"])

        denied_read = client.get(f"/v1/documents/{bravo_doc_uid}/chunks", headers=hdr_alpha_try_bravo)
        assert denied_read.status_code == 403
        assert denied_read.json()["code"] == 40301

        # 3. 删除 Bravo 文档 -> 下一请求即刻零可见
        del_b = client.delete(f"/v1/documents/{bravo_doc_uid}", headers=hdr_bravo)
        assert del_b.status_code == 200
        after_del = client.post("/v1/retrieve", headers=hdr_bravo, json={"query": "BRAVO_SECRET_SENTINEL", "top_k": 3})
        assert after_del.status_code == 200
        assert all(ev["doc_uid"] != bravo_doc_uid for ev in after_del.json()["data"]["evidences"])

    # 4. 清理退役构建 -> 同步删除 Qdrant 点与 PG kb_chunk_evidences 行，同时 Alpha 活跃构建零误删
    async def _run_cleanup_and_assert() -> None:
        async with db_session.AsyncSessionLocal() as db:
            b_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == bravo_build_uid))).scalar_one()
            b_row.build_status = BuildStatus.RETIRED.value
            await db.commit()

            report = await cleanup_build_artifacts(
                db,
                tenant_id=tenant_id,
                kb_id="kb-bravo",
                doc_uid=bravo_doc_uid,
                build_uid=bravo_build_uid,
                vector_store=store,
                storage=app.state.rustfs_client,
                retention_seconds=0,
            )
            assert report.cleaned is True
            assert report.deleted_pg_evidences >= 1

            pg_bravo = int((await db.execute(select(func.count(KbChunkEvidence.id)).where(KbChunkEvidence.build_uid == bravo_build_uid))).scalar_one())
            pg_alpha = int((await db.execute(select(func.count(KbChunkEvidence.id)).where(KbChunkEvidence.build_uid == alpha_build_uid))).scalar_one())
            assert pg_bravo == 0
            assert pg_alpha >= 1

            bravo_target = VectorCollectionTarget(
                tenant_id=tenant_id,
                kb_id="kb-bravo",
                generation=1,
                dimensions=32,
                model="embedding-default",
                allow_lexical_fallback=True,
            )
            alpha_target = VectorCollectionTarget(
                tenant_id=tenant_id,
                kb_id="kb-alpha",
                generation=1,
                dimensions=32,
                model="embedding-default",
                allow_lexical_fallback=True,
            )
            assert await store.count_points(bravo_target, build_uid=bravo_build_uid) == 0
            assert await store.count_points(alpha_target, build_uid=alpha_build_uid) >= 1

    asyncio.run(_run_cleanup_and_assert())


def test_pr23_ac06_fault_injection_embedding_fallback_vs_strict_and_qdrant_outage(isolated_db: Path) -> None:
    """PR23-AC06: Embedding 故障在 allow_lexical_fallback=true/false 下的显式降级与严拒，及 Qdrant 宕机 503。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac06"
    kb_fallback = "kb-ac06-fallback"
    kb_strict = "kb-ac06-strict"
    hdr_fb = _headers(tenant_id, kb_fallback)
    hdr_st = _headers(tenant_id, kb_strict)

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(
        ENV="test",
        MODEL_EMBEDDING_DIMENSIONS=1024,
    )
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        # 1. kb_strict 显式绑定 allow_lexical_fallback=False 方案
        strict_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
        strict_def["index_contract"]["vector_provider"] = "qdrant"
        strict_def["index_contract"]["embedding"]["dimensions"] = 1024
        strict_def["index_contract"]["allow_lexical_fallback"] = False
        r_rel = client.post(
            f"/v1/admin/kbs/{kb_strict}/releases",
            headers=hdr_st,
            json={"release_code": "rel-strict-semantic", "definition": strict_def, "activate": True},
        )
        assert r_rel.status_code in (200, 201), r_rel.text

        # 上传样本到两个库
        for hdr, tok in ((hdr_fb, "AC06_FALLBACK_TOKEN"), (hdr_st, "AC06_STRICT_TOKEN")):
            up = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdr,
                json={"title": f"故障测试 {tok}", "mime_type": "text/markdown", "content": f"# 第一章\n\n{tok} 测试正文。\n"},
            )
            assert up.status_code == 200, up.text

        # 2. 注入在线 Embedding 故障
        embed.fail_on_priority.add(QoSPriority.P0_ONLINE.value)

        # allow_lexical_fallback=True -> 走 Qdrant sparse + PG 锚点显式降级返回 200 且带降级标记
        fb_resp = client.post("/v1/retrieve", headers=hdr_fb, json={"query": "AC06_FALLBACK_TOKEN", "top_k": 3})
        assert fb_resp.status_code == 200, fb_resp.text
        fb_data = fb_resp.json()["data"]
        assert any("AC06_FALLBACK_TOKEN" in ev["content"] for ev in fb_data["evidences"])
        assert fb_data["_meta"]["degraded"] is True
        assert fb_data["_meta"]["degradation_reasons"]

        # allow_lexical_fallback=False -> 严格返回 503，严禁静默降级或伪空 200
        st_resp = client.post("/v1/retrieve", headers=hdr_st, json={"query": "AC06_STRICT_TOKEN", "top_k": 3})
        assert st_resp.status_code == 503, st_resp.text

        embed.fail_on_priority.clear()

        # 3. 注入 Qdrant 停服 -> /v1/health/ready 返回 503，/v1/retrieve 返回 503
        app.state.settings.QDRANT_ENABLED = True
        app.state.settings.QDRANT_URL = "http://fake-qdrant.local:6333"
        store.healthy = False
        ready_down = client.get("/v1/health/ready")
        assert ready_down.status_code == 503, ready_down.text
        assert ready_down.json()["data"]["components"]["qdrant"]["status"] != "ok"

        ret_down = client.post("/v1/retrieve", headers=hdr_fb, json={"query": "AC06_FALLBACK_TOKEN", "top_k": 3})
        assert ret_down.status_code == 503, ret_down.text

        # 4. 恢复 Qdrant -> /v1/health/ready 与 /v1/retrieve 均恢复 200
        store.healthy = True
        assert client.get("/v1/health/ready").status_code == 200
        assert client.post("/v1/retrieve", headers=hdr_fb, json={"query": "AC06_FALLBACK_TOKEN", "top_k": 3}).status_code == 200


def test_pr23_ac07_rejects_retired_opensearch_provider_and_ik_ext_dict(isolated_db: Path) -> None:
    """PR23-AC07: 创建/绑定 opensearch 或未启用提供方返回 422/42214，GET /v1/lexicon/ik-ext-dict 返回 404。"""
    del isolated_db
    tenant_id = "tenant-pr23-ac07"
    kb_id = "kb-pr23-ac07"
    hdrs = _headers(tenant_id, kb_id)

    store = InMemoryHybridVectorStore()
    embed = _SwitchableEmbeddingGateway(dimensions=1024)
    cfg = BaseConfig(ENV="test", MODEL_EMBEDDING_DIMENSIONS=1024)
    app = create_ingest_app(cfg, vector_store=store, model_gateway=embed)

    with TestClient(app) as client:
        # 1. 尝试创建 vector_provider="opensearch" 方案 -> 422 / 42214
        bad_os_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
        bad_os_def["index_contract"]["vector_provider"] = "opensearch"
        resp_os = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={"release_code": "rel-bad-os", "definition": bad_os_def, "activate": True},
        )
        assert resp_os.status_code == 422, resp_os.text
        assert resp_os.json()["code"] == 42214

        # 2. 尝试创建未启用提供方 milvus -> 422 / 42214
        bad_milvus_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
        bad_milvus_def["index_contract"]["vector_provider"] = "milvus"
        resp_milvus = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={"release_code": "rel-bad-milvus", "definition": bad_milvus_def, "activate": True},
        )
        assert resp_milvus.status_code == 422, resp_milvus.text
        assert resp_milvus.json()["code"] == 42214

        # 3. 请求已退役的 /v1/lexicon/ik-ext-dict -> 404
        ik_resp = client.get("/v1/lexicon/ik-ext-dict", headers=hdrs)
        assert ik_resp.status_code == 404

        # 4. 正常 Qdrant 写入与检索零受影响
        ok_up = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={"title": "正常 Qdrant 文档", "mime_type": "text/markdown", "content": "# 第一章\n\nAC07_QDRANT_OK 正常入库。\n"},
        )
        assert ok_up.status_code == 200, ok_up.text
        ok_ret = client.post("/v1/retrieve", headers=hdrs, json={"query": "AC07_QDRANT_OK", "top_k": 3})
        assert ok_ret.status_code == 200
        assert any("AC07_QDRANT_OK" in ev["content"] for ev in ok_ret.json()["data"]["evidences"])
