# -*- coding: utf-8 -*-
"""PR24 零硬编码业务标签分类、受控词库闭环与智能体分面发现 API/MCP 验收测试（PR24-AC01 至 PR24-AC07）。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import yaml
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app.core.config import BaseConfig
from app.core.enums import (
    AuthMode,
    BuildStatus,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    OutboxEventType,
)
from app.db import session as db_session
from app.documents.tagging import estimate_token_count
from app.integrations.storage import RustFSClient
from app.models.access import KbAuditLog
from app.models.document import KbActivePointer, KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.models.ontology import KbConcept
from app.models.outbox import KbOutboxEvent
from app.pipelines.contracts import ChunkRecord
from app.services.document_service import submit_document
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.delivery import dispatch_single_outbox_event
from app.services.vocabulary.lexicon import extract_document_synonym_candidates
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore, index_test_chunks, write_test_docpack
from tests.ingest_support import create_ingest_app

REPO_ROOT = Path(__file__).resolve().parents[2]
POWER_GRID_SAMPLE_PATH = REPO_ROOT / "examples" / "lexicon_packages" / "power_grid_om.yaml"

_FABRICATED_IT_TAGS: frozenset[str] = frozenset(
    {
        "信息安全",
        "数据合规",
        "通用业务",
        "技术文档",
        "研发工程",
        "运维管理",
        "操作手册",
        "管理制度",
        "安全审计员",
        "运维工程师",
        "研发工程师",
        "监控审计",
        "运行维护",
        "身份认证与访问控制",
        "备份与容灾恢复",
    },
)


def _headers(
    tenant_id: str,
    kb_id: str,
    *,
    authorized_kb_ids: str | None = None,
    bearer_token: str | None = None,
    principal_role: str | None = None,
) -> dict[str, str]:
    """构造测试多租户与鉴权请求头。"""
    hdrs: dict[str, str] = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        hdrs["X-Authorized-KB-IDs"] = authorized_kb_ids
    if bearer_token is not None:
        hdrs["Authorization"] = f"Bearer {bearer_token}"
    if principal_role is not None:
        hdrs["X-Principal-Role"] = principal_role
    return hdrs


def _make_settings(rustfs_dir: Path, **overrides: Any) -> BaseConfig:
    """构造 PR24 离线 API/MCP 测试配置。"""
    defaults: dict[str, Any] = {
        "ENV": "test",
        "QDRANT_ENABLED": False,
        "REDIS_ENABLED": False,
        "MODEL_GATEWAY_BASE_URL": "",
        "RUSTFS_LOCAL_DIR": str(rustfs_dir),
        "MCP_CURSOR_SECRET": "pr24-test-cursor-secret",
    }
    defaults.update(overrides)
    return BaseConfig(**defaults)


def _mcp_rpc(
    client: TestClient,
    *,
    headers: dict[str, str],
    method: str,
    params: dict[str, Any] | None = None,
    req_id: int = 1,
    path: str = "/mcp",
) -> dict[str, Any]:
    """发送标准 MCP JSON-RPC 2.0 请求并返回响应字典。"""
    payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method, "id": req_id}
    if params is not None:
        payload["params"] = params
    resp = client.post(path, headers=headers, json=payload)
    assert resp.status_code == 200, resp.text
    return resp.json()


def _seed_indexed_doc(
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    content: str,
    tags: list[str],
    vector_store: InMemoryHybridVectorStore,
    embed_gateway: DeterministicEmbeddingGateway,
    settings: BaseConfig,
    lifecycle_status: str = DocumentLifecycleStatus.ACTIVE.value,
    is_deleted: int = 0,
    std_series_key: str | None = None,
    std_year: int | None = None,
) -> tuple[str, str]:
    """快速写入完整活跃/废止/已删文档及其 PG 证据与内存 Qdrant 点（用于大规模分面与可见性测试）。"""
    doc_uid = generate_uuid7()
    build_uid = generate_uuid7()

    async def _seed() -> None:
        chunk = ChunkRecord(
            chunk_uid=deterministic_uuid5("pr24-chunk", doc_uid, build_uid, 0),
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunk_index=0,
            node_id="n-0",
            parent_node_id=None,
            doc_title=title,
            heading_path=title,
            chunk_text=content,
            raw_text=content,
            page_start=1,
            std_code=std_series_key,
            doc_year=std_year,
            tag_facets=list(tags),
            prov_boxes=[],
            token_count=max(10, estimate_token_count(content)),
        )
        storage = RustFSClient.from_settings(settings)
        try:
            docpack_key = await write_test_docpack(
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                chunks=[chunk],
            )
        finally:
            await storage.close()
        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocument(
                    doc_uid=doc_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title=title,
                    mime_type="text/markdown",
                    doc_sha256=deterministic_uuid5("sha", doc_uid),
                    raw_object_key=f"raw/{doc_uid}.md",
                    active_version=1,
                    latest_version=1,
                    active_build_uid=build_uid,
                    lifecycle_status=lifecycle_status,
                    ingest_status=DocumentIngestStatus.COMPLETED.value,
                    std_series_key=std_series_key,
                    std_year=std_year,
                    is_deleted=is_deleted,
                    status=0 if is_deleted else 1,
                ),
            )
            db.add(
                KbDocBuild(
                    build_uid=build_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    generation=1,
                    release_code="default-v1",
                    build_status=BuildStatus.PUBLISHED.value,
                    raw_object_key=f"raw/{doc_uid}.md",
                    docpack_object_key=docpack_key,
                    chunk_count=1,
                ),
            )
            db.add(
                KbActivePointer(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    generation=1,
                    active_doc_version=1,
                    active_build_uid=build_uid,
                ),
            )
            db.add(
                KbDocTree(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=build_uid,
                    tree_json={"doc_title": title, "root_nodes": [{"node_id": "n-0", "title": title, "text": content, "level": 1, "page_no": 1}]},
                    total_tokens=chunk.token_count,
                ),
            )
            await index_test_chunks(
                vector_store,
                tenant_id=tenant_id,
                kb_id=kb_id,
                chunks=[chunk],
                generation=1,
                dim=embed_gateway.dimensions,
                db=db,
            )
            await db.commit()

    asyncio.run(_seed())
    return (doc_uid, build_uid)


def test_pr24_ac01_zero_config_empty_kb_and_universal_doc_codes(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC01: 零配置空库上传多行业文档零臆造 IT 标签，保留显式标签与结构文号/年份，跨行业标准与红头发文字号均经 ExactAnchor 精准命中。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    cfg = _make_settings(isolated_rustfs_local_dir)
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)
    hdrs = _headers("tenant-ac01", "kb-ac01-empty")

    corpus_specs: list[dict[str, Any]] = [
        {
            "query_code": "GB/T 50001-2024",
            "expected_series": "GB/T_50001",
            "expected_year": 2024,
            "title": "GB/T 50001-2024 房屋建筑制图统一标准",
            "content": "# 1 总则\n依据 GB/T 50001-2024 规定，建筑工程图纸线宽与比例尺应统一标注。",
            "caller_tags": [],
        },
        {
            "query_code": "Q/GDW 1168-2013",
            "expected_series": "Q/GDW_1168",
            "expected_year": 2013,
            "title": "Q/GDW 1168-2013 输变电设备状态检修试验规程",
            "content": "# 1 状态评价\n依据 Q/GDW 1168-2013 要求，组合电器断路器应结合带电检测数据实施状态检修。",
            "caller_tags": [],
        },
        {
            "query_code": "SH/T 3005-2016",
            "expected_series": "SH/T_3005",
            "expected_year": 2016,
            "title": "SH/T 3005-2016 石油化工自动化仪表选型设计规范",
            "content": "# 1 温度仪表\n依据 SH/T 3005-2016 要求，炼化装置反应釜测温热电偶套管应满足防腐蚀等级。",
            "caller_tags": [],
        },
        {
            "query_code": "YY/T 0287-2017",
            "expected_series": "YY/T_0287",
            "expected_year": 2017,
            "title": "YY/T 0287-2017 医疗器械质量管理体系用于法规的要求",
            "content": "# 1 灭菌确认\n依据 YY/T 0287-2017 规定，无菌医疗器械生产批次须留存灭菌过程确认记录。",
            "caller_tags": [],
        },
        {
            "query_code": "ISO/IEC 27001-2022",
            "expected_series": "ISO/IEC_27001",
            "expected_year": 2022,
            "title": "ISO/IEC 27001-2022 国际体系风险控制通用框架",
            "content": "# 1 组织环境\n依据 ISO/IEC 27001-2022 规定，跨国企业应建立周期性内审与管理评审机制。",
            "caller_tags": [],
        },
        {
            "query_code": "国网运检〔2025〕18号",
            "expected_series": "国网运检_18",
            "expected_year": 2025,
            "title": "国网运检〔2025〕18号 关于强化迎峰度夏特高压设备巡视的通知",
            "content": "# 1 工作部署\n各省公司须严格落实 国网运检〔2025〕18号 要求，强化主变压器油色谱与红外测温频次。",
            "caller_tags": [],
        },
        {
            "query_code": "DL/T 596-2021",
            "expected_series": "DL/T_596",
            "expected_year": 2021,
            "title": "DL/T 596-2021 电力设备预防性试验规程",
            "content": "# 1 变压器试验\n依据 DL/T 596-2021 规定，油浸式电力变压器应定期开展绝缘电阻与介质损耗因数试验。",
            "caller_tags": ["specialty:变电"],
        },
    ]

    with TestClient(app) as client:
        doc_uids_by_code: dict[str, str] = {}
        for spec in corpus_specs:
            resp = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdrs,
                json={
                    "title": spec["title"],
                    "content": spec["content"],
                    "mime_type": "text/markdown",
                    "caller_tags": spec["caller_tags"],
                },
            )
            assert resp.status_code == 200, resp.text
            doc_uid = resp.json()["data"]["doc_uid"]
            doc_uids_by_code[spec["query_code"]] = doc_uid

            # 检查文档热状态结构属性（std_series_key / std_year）准确保留
            detail_resp = client.get(f"/v1/documents/{doc_uid}", headers=hdrs)
            assert detail_resp.status_code == 200, detail_resp.text
            detail = detail_resp.json()["data"]
            assert detail["std_series_key"] == spec["expected_series"]
            assert detail["std_year"] == spec["expected_year"]

            # 检查切块标签：零臆造 IT 行业标签；仅保留调用方显式标签
            chunks_resp = client.get(f"/v1/documents/{doc_uid}/chunks?size=50", headers=hdrs)
            assert chunks_resp.status_code == 200
            records = chunks_resp.json()["data"]["records"]
            assert records
            for chunk in records:
                facets = list(chunk["tag_facets"] or [])
                for facet in facets:
                    val = facet.split(":", 1)[-1]
                    assert val not in _FABRICATED_IT_TAGS, f"零配置空库严禁臆造 IT 标签: {facet}"
                if spec["caller_tags"]:
                    assert set(facets) == set(spec["caller_tags"])
                else:
                    assert facets == [], f"无显式标签的零配置空库文档不应生成任何业务标签: {facets}"

        # 逐个查询全部跨行业标准文号与中文红头发文字号，验证无特权锚点通道下经统一混合检索稳拿对应目标文档 Top-1
        for spec in corpus_specs:
            code = spec["query_code"]
            ret_resp = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": code, "top_k": 5},
            )
            assert ret_resp.status_code == 200, ret_resp.text
            ret_data = ret_resp.json()["data"]
            assert ret_data["intent"] == "StandardHybrid", f"文号 {code} 应走 StandardHybrid，实际为 {ret_data['intent']}"
            assert ret_data["evidences"], f"文号 {code} 检索结果不应为空"
            assert ret_data["evidences"][0]["doc_uid"] == doc_uids_by_code[code], (
                f"文号 {code} Top-1 应命中 {doc_uids_by_code[code]}，实际命中 {ret_data['evidences'][0]['doc_uid']}"
            )
            # 确认返回的 facets 中也不存在任何臆造的 IT 标签
            for facet_key in ret_data.get("facets") or {}:
                assert facet_key.split(":", 1)[-1] not in _FABRICATED_IT_TAGS


def test_pr24_ac02_template_inheritance_isolation_and_zero_reparse_tag_sync(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC02: 公共模板继承与本地覆盖、跨库/跨租户隔离、免重解析改标同步及 Qdrant 临时故障下 PG 门控零越界与 Outbox 最终一致。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    cfg = _make_settings(isolated_rustfs_local_dir)
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)

    hdr_a_base = _headers("tenant-a", "kb-base", authorized_kb_ids="kb-base,kb-1,kb-2")
    hdr_a_kb1 = _headers("tenant-a", "kb-1", authorized_kb_ids="kb-base,kb-1")
    hdr_a_kb2 = _headers("tenant-a", "kb-2", authorized_kb_ids="kb-2")
    hdr_b_kb3 = _headers("tenant-b", "kb-3", authorized_kb_ids="kb-3")

    base_yaml = """
version: 1
tags:
  - dimension: doc_type
    canonical_name: 安全规程
    description: 公共安全规程
    match_hints: [安全规程, 现场安规]
  - dimension: org_domain
    canonical_name: 公共专业
    description: 公共基础专业域
    match_hints: [公共巡检]
  - dimension: org_domain
    canonical_name: 变电
    description: 公共模板变电定义
    match_hints: [变电基础]
"""
    kb1_override_yaml = """
version: 1
tags:
  - dimension: org_domain
    canonical_name: 变电
    description: 本地覆盖特高压变电定义
    match_hints: [特高压变电]
  - dimension: equipment_type
    canonical_name: 主变压器
    description: 本地主变设备标签
    match_hints: [主变压器]
"""
    kb2_pkg_b_yaml = """
version: 1
tags:
  - dimension: doc_type
    canonical_name: 临床指南
    match_hints: [临床指南]
  - dimension: org_domain
    canonical_name: 影像科
    match_hints: [影像科]
"""
    kb3_tenant_b_yaml = """
version: 1
tags:
  - dimension: doc_type
    canonical_name: 财务制度
    match_hints: [财务制度]
"""

    with TestClient(app) as client:
        # 1. 创建租户 A 公共模板库、库 1、库 2 与租户 B 库 3
        for hdr, kid, name in (
            (hdr_a_base, "kb-base", "公共基础模板库"),
            (hdr_a_kb1, "kb-1", "变电业务库"),
            (hdr_a_kb2, "kb-2", "医疗业务库"),
            (hdr_b_kb3, "kb-3", "租户B财务库"),
        ):
            cr = client.post("/v1/admin/kbs", headers=hdr, json={"kb_id": kid, "name": name})
            assert cr.status_code == 201, cr.text

        assert client.post("/v1/lexicon/packages/import", headers=hdr_a_base, json={"format": "yaml", "content": base_yaml}).status_code == 200
        inh = client.put("/v1/lexicon/inheritance", headers=hdr_a_kb1, json={"inherited_kb_ids": ["kb-base"]})
        assert inh.status_code == 200, inh.text
        assert inh.json()["data"]["inherited_kb_ids"] == ["kb-base"]
        assert client.post("/v1/lexicon/packages/import", headers=hdr_a_kb1, json={"format": "yaml", "content": kb1_override_yaml}).status_code == 200
        assert client.post("/v1/lexicon/packages/import", headers=hdr_a_kb2, json={"format": "yaml", "content": kb2_pkg_b_yaml}).status_code == 200
        assert client.post("/v1/lexicon/packages/import", headers=hdr_b_kb3, json={"format": "yaml", "content": kb3_tenant_b_yaml}).status_code == 200

        # 2. 验证本地覆盖不污染公共模板库
        exp_kb1 = client.get("/v1/lexicon/packages/export?format=yaml&include_inherited=true", headers=hdr_a_kb1)
        assert exp_kb1.status_code == 200
        kb1_tags = {(t["dimension"], t["canonical_name"]): t for t in yaml.safe_load(exp_kb1.json()["data"]["content"])["tags"]}
        assert ("doc_type", "安全规程") in kb1_tags
        assert ("org_domain", "公共专业") in kb1_tags
        assert kb1_tags[("org_domain", "变电")]["description"] == "本地覆盖特高压变电定义"
        assert ("equipment_type", "主变压器") in kb1_tags

        exp_base = client.get("/v1/lexicon/packages/export?format=yaml", headers=hdr_a_base)
        assert exp_base.status_code == 200
        base_tags = {(t["dimension"], t["canonical_name"]): t for t in yaml.safe_load(exp_base.json()["data"]["content"])["tags"]}
        assert base_tags[("org_domain", "变电")]["description"] == "公共模板变电定义"
        assert ("equipment_type", "主变压器") not in base_tags

        # 3. 跨库与跨租户 403 越权隔离校验
        unauth_import = client.post(
            "/v1/lexicon/packages/import?kb_id=kb-2",
            headers=hdr_a_kb1,
            json={"format": "yaml", "content": kb2_pkg_b_yaml},
        )
        assert unauth_import.status_code == 403

        unauth_retrieve = client.post(
            "/v1/retrieve",
            headers=_headers("tenant-a", "kb-2", authorized_kb_ids="kb-1"),
            json={"query": "主变压器"},
        )
        assert unauth_retrieve.status_code == 403

        cross_tenant_inherit = client.put(
            "/v1/lexicon/inheritance",
            headers=_headers("tenant-a", "kb-1"),
            json={"inherited_kb_ids": ["kb-3"]},
        )
        assert cross_tenant_inherit.status_code == 403

        # 4. 上传文档至 kb-1：自动继承 base + 应用本地覆盖标签，且对 kb-2 / tenant-b 严格不可见
        upload_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdr_a_kb1,
            json={
                "title": "特高压变电主变压器安全规程",
                "content": "# 1 现场安规\n特高压变电巡视人员开展公共巡检，检查主变压器绕组温升指标。",
                "mime_type": "text/markdown",
            },
        )
        assert upload_resp.status_code == 200, upload_resp.text
        doc_uid = upload_resp.json()["data"]["doc_uid"]

        chunks_before = client.get(f"/v1/documents/{doc_uid}/chunks?size=20", headers=hdr_a_kb1).json()["data"]["records"]
        all_initial_facets = {f for c in chunks_before for f in c["tag_facets"]}
        assert "doc_type:安全规程" in all_initial_facets
        assert "org_domain:公共专业" in all_initial_facets
        assert "org_domain:变电" in all_initial_facets
        assert "equipment_type:主变压器" in all_initial_facets

        assert client.post("/v1/retrieve", headers=hdr_a_kb2, json={"query": "主变压器绕组温升"}).json()["data"]["evidences"] == []
        assert client.post("/v1/retrieve", headers=hdr_b_kb3, json={"query": "主变压器绕组温升"}).json()["data"]["evidences"] == []

        # 5. 免重解析改标与标准标签重命名归并：断言零新增 KbIngestRun 与零新增 Embedding 调用
        async def _count_ingest_runs() -> int:
            async with db_session.AsyncSessionLocal() as db:
                return int((await db.execute(select(func.count(KbIngestRun.id)))).scalar_one())

        runs_before = asyncio.run(_count_ingest_runs())
        embed_calls_before = len([c for c in embed.calls if c.get("path", "").endswith("/embeddings")])

        patch_meta = client.patch(
            f"/v1/documents/{doc_uid}/metadata",
            headers=hdr_a_kb1,
            json={"tags": ["doc_type:安全规程", "org_domain:变电"]},
        )
        assert patch_meta.status_code == 200, patch_meta.text

        # 导入一个本地标签后经 PATCH /v1/admin/tags/{tag_id} 重命名归并
        pool_resp = client.get("/v1/admin/tags/pool", headers=hdr_a_kb1)
        assert pool_resp.status_code == 200
        kb1_pool_tags = pool_resp.json()["data"]["tags"]
        substation_tag = next(t for t in kb1_pool_tags if t["dimension"] == "org_domain" and t["canonical_name"] == "变电")
        rename_resp = client.patch(
            f"/v1/admin/tags/{substation_tag['id']}",
            headers=hdr_a_kb1,
            json={"canonical_name": "变电运检", "dimension": "org_domain", "aliases": ["变电"]},
        )
        assert rename_resp.status_code == 200, rename_resp.text

        runs_after = asyncio.run(_count_ingest_runs())
        embed_calls_after = len([c for c in embed.calls if c.get("path", "").endswith("/embeddings")])
        assert runs_after == runs_before, "改标与标准标签归并严禁触发重新入库（零新 KbIngestRun）"
        assert embed_calls_after == embed_calls_before, "改标与标准标签归并严禁触发重新向量化（零新 Embedding 调用）"

        # 归并后的新标签立即在检索过滤生效，旧标签不再命中
        hit_renamed = client.post(
            "/v1/retrieve",
            headers=hdr_a_kb1,
            json={"query": "主变压器绕组温升", "tag_filters": ["org_domain:变电运检"]},
        )
        assert hit_renamed.status_code == 200
        assert any(ev["doc_uid"] == doc_uid for ev in hit_renamed.json()["data"]["evidences"])

        # 6. 故障注入 Qdrant 临时 update_tags 失败：API 返回 200，旧标签立即可被 PG 二次门控阻断（0 命中），重试 Outbox 后新标签两端一致
        store.fail_update_tags_error = RuntimeError("transient_qdrant_down")
        patch_under_fault = client.patch(
            f"/v1/documents/{doc_uid}/metadata",
            headers=hdr_a_kb1,
            json={"tags": ["doc_type:应急预案", "org_domain:调度运行"]},
        )
        assert patch_under_fault.status_code == 200, patch_under_fault.text

        # 此时 Qdrant 中仍残留旧标签 org_domain:变电运检，但 PG 二次门控必须立即阻断旧标签越界
        old_tag_search = client.post(
            "/v1/retrieve",
            headers=hdr_a_kb1,
            json={"query": "主变压器绕组温升", "tag_filters": ["org_domain:变电运检"]},
        )
        assert old_tag_search.status_code == 200
        assert old_tag_search.json()["data"]["evidences"] == [], "Qdrant 写入临时失败时 PG 二次可见性门控必须立即拦截旧标签越界"

        # 恢复 Qdrant 并重放待投递的 UPDATE_TAGS Outbox 事件
        store.fail_update_tags_error = None

        async def _replay_update_tags_outbox() -> int:
            replayed = 0
            async with db_session.AsyncSessionLocal() as db:
                events = list(
                    (
                        await db.execute(
                            select(KbOutboxEvent).where(
                                KbOutboxEvent.tenant_id == "tenant-a",
                                KbOutboxEvent.kb_id == "kb-1",
                                KbOutboxEvent.doc_uid == doc_uid,
                                KbOutboxEvent.event_type == OutboxEventType.UPDATE_TAGS.value,
                                KbOutboxEvent.status != "DELIVERED",
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                for ev in events:
                    res = await dispatch_single_outbox_event(db, ev, vector_store=store, settings=cfg)
                    assert res["acked"] is True
                    replayed += 1
            return replayed

        replayed_count = asyncio.run(_replay_update_tags_outbox())
        assert replayed_count >= 1

        # 校验 Qdrant 载荷与在线检索两端均已一致切换为新标签
        qdrant_points = [pt for pt in store.all_points() if pt["payload"].get("doc_uid") == doc_uid]
        assert qdrant_points
        for pt in qdrant_points:
            assert "doc_type:应急预案" in pt["payload"]["tags"]
            assert "org_domain:调度运行" in pt["payload"]["tags"]
            assert "org_domain:变电运检" not in pt["payload"]["tags"]

        new_tag_search = client.post(
            "/v1/retrieve",
            headers=hdr_a_kb1,
            json={"query": "主变压器绕组温升", "tag_filters": ["doc_type:应急预案", "org_domain:调度运行"]},
        )
        assert new_tag_search.status_code == 200
        assert any(ev["doc_uid"] == doc_uid for ev in new_tag_search.json()["data"]["evidences"])


def test_pr24_ac03_yaml_csv_package_import_export_idempotency_and_atomic_rollback(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC03: YAML/CSV 词包导入导出、重复导入幂等、错行与 Spec-Diff Veto 冲突原子回滚及跨库完整还原。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    cfg = _make_settings(isolated_rustfs_local_dir)
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)

    hdr_yaml_a = _headers("tenant-ac03", "kb-yaml-a")
    hdr_yaml_b = _headers("tenant-ac03", "kb-yaml-b")
    hdr_csv_a = _headers("tenant-ac03", "kb-csv-a")
    hdr_csv_b = _headers("tenant-ac03", "kb-csv-b")

    sample_yaml = POWER_GRID_SAMPLE_PATH.read_text(encoding="utf-8")
    sample_csv = "\n".join(
        [
            "dimension,canonical_name,aliases,description,match_hints,parent",
            "doc_type,安全规程,安规|安全工作规程,电力安全红线,安全规程|安规,",
            "doc_type,技术标准,行标,电力技术规范,技术标准|规范,",
            "org_domain,变电,变电运维,变电站运检专业,变电|变电站,",
            "lexicon_synonym,全封闭组合电器,GIS|气体绝缘组合电器,金属封闭开关设备,,",
        ],
    )

    async def _count_kb_concepts(kb_id: str) -> int:
        async with db_session.AsyncSessionLocal() as db:
            return int(
                (
                    await db.execute(
                        select(func.count(KbConcept.id)).where(
                            KbConcept.tenant_id == "tenant-ac03",
                            KbConcept.kb_id == kb_id,
                        ),
                    )
                ).scalar_one(),
            )

    with TestClient(app) as client:
        # ① 合法 YAML（含示例包 power_grid_om.yaml）与合法 CSV 导入成功
        imp_yaml_1 = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_yaml_a,
            json={"format": "yaml", "content": sample_yaml},
        )
        assert imp_yaml_1.status_code == 200, imp_yaml_1.text
        y1 = imp_yaml_1.json()["data"]
        assert y1["created"] > 0
        assert y1["total"] == y1["created"]
        yaml_rows_after_1 = asyncio.run(_count_kb_concepts("kb-yaml-a"))
        assert yaml_rows_after_1 == y1["total"]

        imp_csv_1 = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_csv_a,
            json={"format": "csv", "content": sample_csv},
        )
        assert imp_csv_1.status_code == 200, imp_csv_1.text
        c1 = imp_csv_1.json()["data"]
        assert c1["created"] == 4
        csv_rows_after_1 = asyncio.run(_count_kb_concepts("kb-csv-a"))
        assert csv_rows_after_1 == 4

        # ② 重复导入完全幂等（0 新建、0 更新、0 重复行）
        imp_yaml_2 = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_yaml_a,
            json={"format": "yaml", "content": sample_yaml},
        )
        assert imp_yaml_2.status_code == 200
        y2 = imp_yaml_2.json()["data"]
        assert y2["created"] == 0
        assert y2["updated"] == 0
        assert y2["unchanged"] == y1["total"]
        assert asyncio.run(_count_kb_concepts("kb-yaml-a")) == yaml_rows_after_1

        imp_csv_2 = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_csv_a,
            json={"format": "csv", "content": sample_csv},
        )
        assert imp_csv_2.status_code == 200
        c2 = imp_csv_2.json()["data"]
        assert c2["created"] == 0
        assert c2["updated"] == 0
        assert c2["unchanged"] == 4
        assert asyncio.run(_count_kb_concepts("kb-csv-a")) == csv_rows_after_1

        # ③ 错行批次与 Spec-Diff Veto 冲突批次均返回 422 / 42215、逐行诊断且整批原子回滚（零脏数据）
        veto_yaml = """
version: 1
tags:
  - dimension: doc_type
    canonical_name: 绝不应落库的合法新标签
    description: 应随整批回滚撤销
synonyms:
  - canonical_name: 110kV主变
    aliases: [220kV主变]
  - canonical_name: "#1主变"
    aliases: ["#2主变"]
  - canonical_name: 合闸
    aliases: [分闸]
"""
        bad_yaml_resp = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_yaml_a,
            json={"format": "yaml", "content": veto_yaml},
        )
        assert bad_yaml_resp.status_code == 422
        bad_yaml_body = bad_yaml_resp.json()
        assert bad_yaml_body["code"] == 42215
        yaml_errors = bad_yaml_body["data"]["errors"]
        assert len(yaml_errors) >= 3
        assert all(isinstance(err.get("line"), int) and err["line"] >= 1 and err.get("reason") for err in yaml_errors)
        assert asyncio.run(_count_kb_concepts("kb-yaml-a")) == yaml_rows_after_1

        malformed_csv = "\n".join(
            [
                "dimension,canonical_name,aliases,description,match_hints,parent",
                "doc_type,不应落库的CSV新标签,,测试回滚,,",
                "doc_type,,缺少规范名,格式错行,,",
                "lexicon_synonym,110kV开关,220kV开关,电压等级冲突,,",
            ],
        )
        bad_csv_resp = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_csv_a,
            json={"format": "csv", "content": malformed_csv},
        )
        assert bad_csv_resp.status_code == 422
        bad_csv_body = bad_csv_resp.json()
        assert bad_csv_body["code"] == 42215
        csv_errors = bad_csv_body["data"]["errors"]
        assert len(csv_errors) >= 2
        assert {err["line"] for err in csv_errors} >= {3, 4}
        assert asyncio.run(_count_kb_concepts("kb-csv-a")) == csv_rows_after_1

        # ④ 导出 YAML 与 CSV 并分别导入空白库 B，再次导出核验分类标签与同义词完全一致
        exp_yaml_a = client.get("/v1/lexicon/packages/export?format=yaml", headers=hdr_yaml_a)
        assert exp_yaml_a.status_code == 200
        exp_yaml_a_data = exp_yaml_a.json()["data"]
        assert exp_yaml_a_data["tag_count"] > 0
        assert exp_yaml_a_data["synonym_count"] > 0

        imp_yaml_b = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_yaml_b,
            json={"format": "yaml", "content": exp_yaml_a_data["content"]},
        )
        assert imp_yaml_b.status_code == 200, imp_yaml_b.text
        exp_yaml_b = client.get("/v1/lexicon/packages/export?format=yaml", headers=hdr_yaml_b)
        assert exp_yaml_b.status_code == 200
        assert yaml.safe_load(exp_yaml_b.json()["data"]["content"]) == yaml.safe_load(exp_yaml_a_data["content"])

        exp_csv_a = client.get("/v1/lexicon/packages/export?format=csv", headers=hdr_csv_a)
        assert exp_csv_a.status_code == 200
        imp_csv_b = client.post(
            "/v1/lexicon/packages/import",
            headers=hdr_csv_b,
            json={"format": "csv", "content": exp_csv_a.json()["data"]["content"]},
        )
        assert imp_csv_b.status_code == 200, imp_csv_b.text
        exp_csv_b = client.get("/v1/lexicon/packages/export?format=csv", headers=hdr_csv_b)
        assert exp_csv_b.status_code == 200
        assert exp_csv_b.json()["data"]["content"] == exp_csv_a.json()["data"]["content"]


def test_pr24_ac04_non_blocking_p2_extraction_veto_review_and_negative_fingerprint(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC04: P2 抽词故障不阻塞 ACTIVE 发布、三源通用抽取、Spec-Diff Veto 拦截、审核转正免重建生效与驳回负例指纹防换版复发。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    cfg = _make_settings(isolated_rustfs_local_dir)
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)
    tenant_id = "tenant-ac04"
    kb_id = "kb-ac04"
    hdrs = _headers(tenant_id, kb_id)

    table_lines = [
        "| 序号 | 额定电压(Un) | 设备型式 |",
        "| --- | --- | --- |",
        *[f"| {idx} | {110 + (idx % 3) * 110}kV | 变压器单元-{idx} |" for idx in range(1, 22)],
    ]
    glossary_doc_v1 = (
        "# 1 术语和定义\n\n"
        "全封闭组合电器（GIS）：采用六氟化硫气体绝缘的金属封闭开关设备。\n\n"
        "# 2 诊断规范与铭牌参数\n\n"
        "变压器油检应定期开展溶解气体分析（简称 DGA）以识别潜伏性过热。\n"
        "运行中严禁混淆110kV主变（简称 220kV主变）参数，并严禁误将合闸操作（又称 分闸操作）混为一谈。\n\n" + "\n".join(table_lines) + "\n"
    )
    target_doc_only_canonical = "# 1 油色谱诊断条款\n\n主变压器绝缘油溶解气体分析用于识别绕组过热与局部放电缺陷，发现乙炔异常须立即停电复测。\n"

    hook_invocations: list[tuple[str, str, str, str]] = []

    def _failing_p2_lexicon_hook(t_id: str, k_id: str, d_uid: str, b_uid: str) -> None:
        hook_invocations.append((t_id, k_id, d_uid, b_uid))
        raise RuntimeError("simulated_p2_lexicon_broker_failure")

    # 1. 使用显式失败的 post_publish_lexicon_hook 驱动 Worker 入库：绝不阻塞或回滚 ACTIVE 发布！
    async def _ingest_with_failing_p2_hook() -> tuple[str, str]:
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        try:
            async with db_session.AsyncSessionLocal() as db:
                receipt = await submit_document(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title="高压设备术语与诊断标准",
                    content=glossary_doc_v1,
                    mime_type="text/markdown",
                    client_doc_id="ac04-glossary-doc",
                    wait_timeout_ms=0,
                    settings=cfg,
                    storage_client=storage,
                )
            worker_res = await run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=receipt["doc_uid"],
                run_uid=receipt["run_uid"],
                worker_id="ac04-worker",
                storage_client=storage,
                vector_store=store,
                model_gateway=embed,
                settings=cfg,
                post_publish_lexicon_hook=_failing_p2_lexicon_hook,
            )
            assert worker_res["status"] == "completed"
            return (str(receipt["doc_uid"]), str(worker_res["build_uid"]))
        finally:
            await storage.close()

    doc1_uid, doc1_build_uid = asyncio.run(_ingest_with_failing_p2_hook())
    assert len(hook_invocations) == 1

    with TestClient(app) as client:
        # 文档已立即 ACTIVE 且可检索
        doc1_detail = client.get(f"/v1/documents/{doc1_uid}", headers=hdrs).json()["data"]
        assert doc1_detail["lifecycle_status"] == DocumentLifecycleStatus.ACTIVE.value
        assert doc1_detail["active_version"] == 1

        immediate_ret = client.post("/v1/retrieve", headers=hdrs, json={"query": "六氟化硫气体绝缘"})
        assert immediate_ret.status_code == 200
        assert any(ev["doc_uid"] == doc1_uid for ev in immediate_ret.json()["data"]["evidences"])

        # 上传第二篇仅出现规范词“溶解气体分析”、绝不出现“DGA”的目标文档
        target_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "主变绝缘油色谱分析细则",
                "content": target_doc_only_canonical,
                "mime_type": "text/markdown",
            },
        )
        assert target_resp.status_code == 200, target_resp.text
        target_doc_uid = target_resp.json()["data"]["doc_uid"]

        # 2. 执行 P2 通用结构候选同义词抽取
        async def _extract(d_uid: str, b_uid: str | None = None) -> dict[str, Any]:
            async with db_session.AsyncSessionLocal() as db:
                return await extract_document_synonym_candidates(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=d_uid,
                    build_uid=b_uid,
                    settings=cfg,
                )

        ext_res = asyncio.run(_extract(doc1_uid, doc1_build_uid))
        assert ext_res["scanned_tables"] >= 1
        assert ext_res["vetoed_count"] >= 2
        vetoed_pairs = {(item["canonical_name"], item["alias"]) for item in ext_res["vetoed_items"]}
        assert any("110kV" in c and "220kV" in a for c, a in vetoed_pairs)
        assert any("合闸" in c and "分闸" in a for c, a in vetoed_pairs)

        cand_resp = client.get("/v1/lexicon/candidates?review_status=ADVISORY", headers=hdrs)
        assert cand_resp.status_code == 200
        candidates = {item["canonical_name"]: item for item in cand_resp.json()["data"]["items"]}
        assert "全封闭组合电器" in candidates
        assert "GIS" in candidates["全封闭组合电器"]["aliases"]
        assert "六氟化硫" in candidates["全封闭组合电器"]["description"]
        assert "溶解气体分析" in candidates
        assert "DGA" in candidates["溶解气体分析"]["aliases"]
        assert "额定电压" in candidates
        assert "Un" in candidates["额定电压"]["aliases"]
        # 违规规格对绝不进入待审池
        assert all("220kV" not in item["aliases"] and "分闸操作" not in item["aliases"] for item in candidates.values())

        # 3. 未审批前：关闭 P0 稠密路以验证纯稀疏查询“DGA”不受 ADVISORY 候选影响
        embed.fail_with = RuntimeError("disable_dense_for_sparse_proof")
        before_approve_ret = client.post("/v1/retrieve", headers=hdrs, json={"query": "DGA", "top_k": 5})
        assert before_approve_ret.status_code == 200
        before_data = before_approve_ret.json()["data"]
        before_hit_docs = [ev["doc_uid"] for ev in before_data["evidences"]]
        assert target_doc_uid not in before_hit_docs, "ADVISORY 候选同义词未转正前严禁影响默认在线检索"
        assert all(t["canonical_name"] != "溶解气体分析" for t in before_data["_meta"]["certified_terms"])

        # 4. 审核转正“溶解气体分析”与“全封闭组合电器” -> 免重传/免重建索引即刻生效并下发 certified_terms 释义
        dga_uid = candidates["溶解气体分析"]["concept_uid"]
        approve_dga = client.post(
            f"/v1/lexicon/candidates/{dga_uid}/review",
            headers=hdrs,
            json={
                "action": "APPROVE",
                "description": "变压器绝缘油中溶解气体色谱分析诊断方法",
            },
        )
        assert approve_dga.status_code == 200, approve_dga.text
        assert approve_dga.json()["data"]["review_status"] == "ENFORCED"

        gis_uid = candidates["全封闭组合电器"]["concept_uid"]
        approve_gis = client.post(
            f"/v1/lexicon/candidates/{gis_uid}/review",
            headers=hdrs,
            json={"action": "APPROVE"},
        )
        assert approve_gis.status_code == 200
        assert approve_gis.json()["data"]["review_status"] == "ENFORCED"

        after_approve_ret = client.post("/v1/retrieve", headers=hdrs, json={"query": "DGA", "top_k": 5})
        assert after_approve_ret.status_code == 200
        after_data = after_approve_ret.json()["data"]
        after_hit_docs = [ev["doc_uid"] for ev in after_data["evidences"]]
        assert target_doc_uid in after_hit_docs, "转正 ENFORCED 后免重建索引应立即经稀疏向量召回规范词目标文档"
        cert_by_name = {item["canonical_name"]: item for item in after_data["_meta"]["certified_terms"]}
        assert "溶解气体分析" in cert_by_name
        assert "色谱分析" in cert_by_name["溶解气体分析"]["definition"]

        gis_ret = client.post("/v1/retrieve", headers=hdrs, json={"query": "GIS", "top_k": 5})
        assert gis_ret.status_code == 200
        gis_cert = {item["canonical_name"]: item for item in gis_ret.json()["data"]["_meta"]["certified_terms"]}
        assert "全封闭组合电器" in gis_cert
        assert "六氟化硫" in gis_cert["全封闭组合电器"]["definition"]

        # 恢复 embedding 以供 v2 换版上传
        embed.fail_with = None

        # 5. 驳回“额定电压(Un)”写入负例指纹 -> 上传文档 v2 并重新抽取，验证被负例指纹持续拦截不复发
        un_uid = candidates["额定电压"]["concept_uid"]
        reject_un = client.post(
            f"/v1/lexicon/candidates/{un_uid}/review",
            headers=hdrs,
            json={"action": "REJECT"},
        )
        assert reject_un.status_code == 200, reject_un.text
        reject_data = reject_un.json()["data"]
        assert reject_data["review_status"] == "REJECTED"
        assert reject_data["rejected_fingerprints"]

        glossary_doc_v2 = glossary_doc_v1 + "\n# 3 修订说明\n本版补充了2025年度巡检记录要求。\n"
        v2_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "高压设备术语与诊断标准",
                "content": glossary_doc_v2,
                "mime_type": "text/markdown",
                "client_doc_id": "ac04-glossary-doc",
            },
        )
        assert v2_resp.status_code == 200, v2_resp.text
        v2_data = v2_resp.json()["data"]
        assert v2_data["active_version"] == 2

        ext_v2 = asyncio.run(_extract(v2_data["doc_uid"], v2_data["build_uid"]))
        assert ext_v2["suppressed_rejected_count"] >= 1

        advisory_after_v2 = client.get("/v1/lexicon/candidates?review_status=ADVISORY", headers=hdrs).json()["data"]["items"]
        assert all(item["canonical_name"] != "额定电压" for item in advisory_after_v2), "已驳回候选在换版复抽后严禁重新弹出至 ADVISORY"


def test_pr24_ac05_mcp_six_tools_bounded_taxonomy_summary_and_visibility(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC05: MCP 严格维持 6 工具、kb_list_kbs 与 REST taxonomy 零越权/零已删/零废止泄露且超高基数标签受 Top-N 与 Token 防爆预算保护。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    cfg = _make_settings(isolated_rustfs_local_dir)
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)
    tenant_id = "tenant-ac05"

    with TestClient(app) as client:
        for kid, name in (
            ("kb-main", "主运行库"),
            ("kb-big", "大词表库"),
            ("kb-secret", "未授权保密库"),
        ):
            cr = client.post(
                "/v1/admin/kbs",
                headers=_headers(tenant_id, kid, authorized_kb_ids="kb-main,kb-big,kb-secret"),
                json={"kb_id": kid, "name": name},
            )
            assert cr.status_code == 201, cr.text

        # 在 kb-big 导入 15 维度 x 16 值 = 240 个标签（> 220 个跨维度标签）
        big_tags: list[dict[str, Any]] = [
            {
                "dimension": f"dim_{dim_idx:02d}",
                "canonical_name": f"标签值_{dim_idx:02d}_{val_idx:02d}",
                "description": f"大词表维度 {dim_idx} 第 {val_idx} 项",
            }
            for dim_idx in range(1, 16)
            for val_idx in range(1, 17)
        ]
        big_yaml = yaml.safe_dump({"version": 1, "tags": big_tags}, allow_unicode=True)
        imp_big = client.post(
            "/v1/lexicon/packages/import",
            headers=_headers(tenant_id, "kb-big", authorized_kb_ids="kb-big"),
            json={"format": "yaml", "content": big_yaml},
        )
        assert imp_big.status_code == 200, imp_big.text
        assert imp_big.json()["data"]["total"] == 240

        # 写入生效文档、已删文档、已废止文档与未授权库文档
        _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id="kb-main",
            title="主库有效安规",
            content="变电站倒闸操作安全规程正文。",
            tags=["doc_type:安全规程", "org_domain:变电"],
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
        )
        _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id="kb-main",
            title="主库已删文档",
            content="软删除文档正文。",
            tags=["doc_type:已删泄露标签"],
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
            lifecycle_status=DocumentLifecycleStatus.DELETED.value,
            is_deleted=1,
        )
        _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id="kb-main",
            title="主库已废止文档",
            content="废止旧版文档正文。",
            tags=["doc_type:已废止泄露标签"],
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
            lifecycle_status=DocumentLifecycleStatus.ABOLISHED.value,
        )
        _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id="kb-big",
            title="大词表活跃文档",
            content="覆盖多个大词表维度的运行文档。",
            tags=[f"dim_01:标签值_01_{idx:02d}" for idx in range(1, 13)],
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
        )
        _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id="kb-secret",
            title="保密库有效文档",
            content="保密业务内容。",
            tags=["doc_type:未授权机密标签"],
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
        )

        scoped_hdrs = _headers(tenant_id, "kb-main", authorized_kb_ids="kb-main,kb-big")

        # 1. MCP tools/list 严格 6 个工具封顶
        tools_res = _mcp_rpc(client, headers=scoped_hdrs, method="tools/list", req_id=1)
        tool_names = [t["name"] for t in tools_res["result"]["tools"]]
        assert len(tool_names) == 6
        assert "kb_list_kbs" in tool_names
        assert "kb_search" in tool_names

        # 2. MCP kb_list_kbs：零越权/零已删/零废止泄露、Top-N 截断与溢出计数、严格 Token/字符预算上限
        list_res = _mcp_rpc(
            client,
            headers=scoped_hdrs,
            method="tools/call",
            params={"name": "kb_list_kbs", "arguments": {}},
            req_id=2,
        )
        structured = list_res["result"]["structuredContent"]
        raw_serialized = json.dumps(structured["knowledge_bases"], ensure_ascii=False, separators=(",", ":"))
        assert len(raw_serialized) <= 12000
        assert estimate_token_count(raw_serialized) <= 3000

        for leaked_marker in ("kb-secret", "未授权机密标签", "已删泄露标签", "已废止泄露标签"):
            assert leaked_marker not in raw_serialized
            assert leaked_marker not in list_res["result"]["content"][0]["text"]

        kb_by_id = {item["kb_id"]: item for item in structured["knowledge_bases"]}
        assert set(kb_by_id.keys()) == {"kb-main", "kb-big"}

        main_tax = kb_by_id["kb-main"]["taxonomy_summary"]
        assert main_tax["active_doc_count"] == 1
        main_facets = {val["facet"]: val["doc_count"] for dim in main_tax["dimensions"] for val in dim["values"]}
        assert main_facets.get("doc_type:安全规程") == 1
        assert main_facets.get("org_domain:变电") == 1

        big_tax = kb_by_id["kb-big"]["taxonomy_summary"]
        assert big_tax["total_dimensions"] == 15
        assert big_tax["overflow_dimension_count"] > 0
        assert any(dim["overflow_value_count"] > 0 for dim in big_tax["dimensions"])

        # 3. REST GET /v1/lexicon/taxonomy 校验同等截断与越权 403
        rest_big = client.get("/v1/lexicon/taxonomy?kb_id=kb-big&top_values_per_dim=5&max_dimensions=6", headers=scoped_hdrs)
        assert rest_big.status_code == 200
        rest_big_data = rest_big.json()["data"]
        assert len(rest_big_data["dimensions"]) == 6
        assert rest_big_data["overflow_dimension_count"] == 9
        assert all(len(d["values"]) <= 5 and d["overflow_value_count"] >= 11 for d in rest_big_data["dimensions"])

        rest_secret = client.get("/v1/lexicon/taxonomy?kb_id=kb-secret", headers=scoped_hdrs)
        assert rest_secret.status_code == 403


def test_pr24_ac06_mixed_corpus_boolean_facets_and_neutral_ranking(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC06: 同库混装 5 篇规程与 50 篇周报/试验报告，验证 REST 与 MCP 同维度 OR / 跨维度 AND、单值兼容、不存在标签零命中及中立排序+真实 facets。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    cfg = _make_settings(isolated_rustfs_local_dir)
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)
    tenant_id = "tenant-ac06"
    kb_id = "kb-mixed"
    hdrs = _headers(tenant_id, kb_id)

    reg_substation_uids: set[str] = set()
    reg_transmission_uids: set[str] = set()
    report_uids: set[str] = set()

    # 5 篇规程类文档（3 篇变电安全规程 + 1 篇变电技术标准 + 1 篇输电安全规程）
    reg_specs = [
        ("变电安全工作规程第1册", ["doc_type:安全规程", "org_domain:变电"], True),
        ("变电安全工作规程第2册", ["doc_type:安全规程", "org_domain:变电"], True),
        ("变电倒闸安全红线规程", ["doc_type:安全规程", "org_domain:变电"], True),
        ("变电主变油色谱技术标准", ["doc_type:技术标准", "org_domain:变电"], True),
        ("输电线路防雷安全规程", ["doc_type:安全规程", "org_domain:输电"], False),
    ]
    for title, tags, is_substation in reg_specs:
        uid, _ = _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id=kb_id,
            title=title,
            content=f"{title} 明确规定：主变油色谱乙炔超标时须立即核查气体增长速率并启动停电诊断流程。",
            tags=tags,
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
        )
        if is_substation:
            reg_substation_uids.add(uid)
        else:
            reg_transmission_uids.add(uid)

    # 50 篇周报与试验报告类文档（25 篇运行周报 + 25 篇试验报告，均含重叠关键词“主变油色谱乙炔超标”）
    exact_report_uid = ""
    for idx in range(1, 51):
        doc_type = "运行周报" if idx <= 25 else "试验报告"
        extra_focus = " 本周现场专项处置主变油色谱乙炔超标异常记录完整复盘。" if idx == 1 else ""
        uid, _ = _seed_indexed_doc(
            tenant_id=tenant_id,
            kb_id=kb_id,
            title=f"变电{doc_type}-第{idx:02d}期",
            content=f"第{idx:02d}期{doc_type}记录：变电站主变油色谱乙炔超标跟踪数据与采样分析结果。{extra_focus}",
            tags=[f"doc_type:{doc_type}", "org_domain:变电"],
            vector_store=store,
            embed_gateway=embed,
            settings=cfg,
        )
        report_uids.add(uid)
        if idx == 1:
            exact_report_uid = uid

    with TestClient(app) as client:
        combo_filters = ["doc_type:安全规程", "doc_type:技术标准", "org_domain:变电"]
        report_filters = ["doc_type:运行周报", "doc_type:试验报告"]

        # ① 同维度 OR + 跨维度 AND：仅返回变电规程（安全规程 ∪ 技术标准）∩ 变电，零周报、零输电
        rest_combo = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "主变油色谱乙炔超标", "top_k": 20, "tag_filters": combo_filters},
        )
        assert rest_combo.status_code == 200
        rest_combo_evs = rest_combo.json()["data"]["evidences"]
        rest_combo_uids = {ev["doc_uid"] for ev in rest_combo_evs}
        assert rest_combo_uids == reg_substation_uids
        assert not (rest_combo_uids & report_uids)
        assert not (rest_combo_uids & reg_transmission_uids)
        rest_combo_types = {f for ev in rest_combo_evs for f in ev["tag_facets"] if f.startswith("doc_type:")}
        assert rest_combo_types == {"doc_type:安全规程", "doc_type:技术标准"}

        mcp_combo = _mcp_rpc(
            client,
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "主变油色谱乙炔超标",
                    "top_k": 20,
                    "filters": {"tag_filters": combo_filters},
                },
            },
            req_id=11,
        )
        mcp_combo_uids = {h["doc_uid"] for h in mcp_combo["result"]["structuredContent"]["hits"]}
        assert mcp_combo_uids == reg_substation_uids

        # ② 仅查报告类：返回运行周报与试验报告，不被硬编码规程权重压制，零规程混入
        rest_reports = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "主变油色谱乙炔超标", "top_k": 20, "tag_filters": report_filters},
        )
        assert rest_reports.status_code == 200
        rest_report_evs = rest_reports.json()["data"]["evidences"]
        assert len(rest_report_evs) == 20
        assert all(ev["doc_uid"] in report_uids for ev in rest_report_evs)

        mcp_reports = _mcp_rpc(
            client,
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "主变油色谱乙炔超标",
                    "top_k": 20,
                    "tag_filters": report_filters,
                },
            },
            req_id=12,
        )
        mcp_report_hits = mcp_reports["result"]["structuredContent"]["hits"]
        assert len(mcp_report_hits) >= 10
        assert all(h["doc_uid"] in report_uids for h in mcp_report_hits)

        # ③ 单值过滤向后兼容 & 不存在的标签值严格返回 0 条命中（绝不静默丢弃过滤条件）
        rest_single = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "主变油色谱乙炔超标", "top_k": 15, "tag_filters": ["org_domain:变电"]},
        )
        assert rest_single.status_code == 200
        single_uids = {ev["doc_uid"] for ev in rest_single.json()["data"]["evidences"]}
        assert single_uids
        assert not (single_uids & reg_transmission_uids)

        rest_missing = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "主变油色谱乙炔超标", "top_k": 10, "tag_filters": ["doc_type:不存在的类别"]},
        )
        assert rest_missing.status_code == 200
        assert rest_missing.json()["data"]["evidences"] == []

        mcp_missing = _mcp_rpc(
            client,
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "主变油色谱乙炔超标",
                    "top_k": 10,
                    "tag_filters": ["doc_type:不存在的类别"],
                },
            },
            req_id=13,
        )
        assert mcp_missing["result"]["structuredContent"]["hits"] == []

        # ④ 无过滤宽泛查询：相关性中立排序（高相关报告不被硬编码规程权重压制）且返回真实多维 facets 分布
        broad_report_query = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "本周现场专项处置主变油色谱乙炔超标异常记录完整复盘", "top_k": 20},
        )
        assert broad_report_query.status_code == 200
        broad_data = broad_report_query.json()["data"]
        assert broad_data["evidences"]
        assert broad_data["evidences"][0]["doc_uid"] == exact_report_uid, "中立相关性排序不应因硬编码规程提权而压制高相关周报"
        facets = broad_data["facets"]
        assert facets.get("org_domain:变电", 0) > 0
        assert any(k in facets for k in ("doc_type:运行周报", "doc_type:试验报告"))

        # 宽泛主题查询（不含周报专有词）同时覆盖规程与报告多维 facets 分布
        broad_topic_query = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "主变油色谱乙炔超标", "top_k": 20},
        )
        assert broad_topic_query.status_code == 200
        topic_facets = broad_topic_query.json()["data"]["facets"]
        assert any(k in topic_facets for k in ("doc_type:运行周报", "doc_type:试验报告"))
        assert any(k in topic_facets for k in ("doc_type:安全规程", "doc_type:技术标准"))


def test_pr24_ac07_readonly_credential_403_and_audit_log(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """PR24-AC07: 只读检索凭证尝试导入词包、改标准标签、改文档标签或审批候选同义词一律返回 403 并写入 kb_audit_logs 拒绝审计。"""
    del isolated_db
    store = InMemoryHybridVectorStore()
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    gw_token = "pr24-ac07-admin-gateway-token"
    cfg = _make_settings(
        isolated_rustfs_local_dir,
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_GATEWAY_TOKEN=gw_token,
    )
    app = create_ingest_app(settings=cfg, vector_store=store, model_gateway=embed)
    tenant_id = "tenant-ac07"
    kb_id = "kb-rbac"
    admin_hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id, bearer_token=gw_token)

    with TestClient(app) as client:
        # 1. 管理员准备真实存在的资源（标签、文档、待审候选同义词）与 retrieve_only 凭证
        imp = client.post(
            "/v1/lexicon/packages/import",
            headers=admin_hdrs,
            json={
                "format": "yaml",
                "content": "version: 1\ntags:\n  - dimension: doc_type\n    canonical_name: 安全规程\n",
            },
        )
        assert imp.status_code == 200, imp.text
        tag_id = client.get("/v1/admin/tags/pool", headers=admin_hdrs).json()["data"]["tags"][0]["id"]

        up = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=admin_hdrs,
            json={
                "title": "权限校验测试文档",
                "content": "# 1 术语\n溶解气体分析（简称 DGA）用于监测变压器油状态。",
                "mime_type": "text/markdown",
            },
        )
        assert up.status_code == 200, up.text
        doc_uid = up.json()["data"]["doc_uid"]

        async def _seed_candidate() -> str:
            async with db_session.AsyncSessionLocal() as db:
                await extract_document_synonym_candidates(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    settings=cfg,
                )
            cands = client.get("/v1/lexicon/candidates?review_status=ADVISORY", headers=admin_hdrs).json()["data"]["items"]
            assert cands
            return str(cands[0]["concept_uid"])

        concept_uid = asyncio.run(_seed_candidate())

        cred_resp = client.post(
            "/v1/admin/credentials",
            headers=admin_hdrs,
            json={
                "name": "readonly-retriever",
                "scope": "retrieve_only",
                "authorized_kb_ids": [kb_id],
            },
        )
        assert cred_resp.status_code == 201, cred_resp.text
        readonly_token = cred_resp.json()["data"]["secret_once"]
        ro_hdrs = _headers(tenant_id, kb_id, bearer_token=readonly_token)

        # 验证只读凭证正常检索返回 200
        ok_ret = client.post("/v1/retrieve", headers=ro_hdrs, json={"query": "溶解气体分析"})
        assert ok_ret.status_code == 200

        # 2. 只读凭证尝试全部 4 类写操作，一律拒绝 403
        r_import = client.post(
            "/v1/lexicon/packages/import",
            headers=ro_hdrs,
            json={"format": "yaml", "content": "version: 1\ntags:\n  - dimension: doc_type\n    canonical_name: 越权标签\n"},
        )
        assert r_import.status_code == 403
        assert r_import.json()["code"] == 40302

        r_tag = client.patch(
            f"/v1/admin/tags/{tag_id}",
            headers=ro_hdrs,
            json={"canonical_name": "越权改名"},
        )
        assert r_tag.status_code == 403
        assert r_tag.json()["code"] == 40302

        r_meta = client.patch(
            f"/v1/documents/{doc_uid}/metadata",
            headers=ro_hdrs,
            json={"tags": ["doc_type:越权改标"]},
        )
        assert r_meta.status_code == 403
        assert r_meta.json()["code"] == 40302

        r_review = client.post(
            f"/v1/lexicon/candidates/{concept_uid}/review",
            headers=ro_hdrs,
            json={"action": "APPROVE"},
        )
        assert r_review.status_code == 403
        assert r_review.json()["code"] == 40302

        # 3. 核查 kb_audit_logs 已为全部 4 次越权写操作落盘拒绝审计记录
        async def _load_denied_audits() -> list[KbAuditLog]:
            async with db_session.AsyncSessionLocal() as db:
                return list(
                    (
                        await db.execute(
                            select(KbAuditLog).where(
                                KbAuditLog.tenant_id == tenant_id,
                                KbAuditLog.domain == "access",
                                KbAuditLog.reason == "permission_denied:40302",
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )

        denied_logs = asyncio.run(_load_denied_audits())
        denied_commands = {row.command for row in denied_logs}
        assert "denied:POST:/v1/lexicon/packages/import" in denied_commands
        assert f"denied:PATCH:/v1/admin/tags/{tag_id}" in denied_commands
        assert f"denied:PATCH:/v1/documents/{doc_uid}/metadata" in denied_commands
        assert f"denied:POST:/v1/lexicon/candidates/{concept_uid}/review" in denied_commands
