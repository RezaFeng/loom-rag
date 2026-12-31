# -*- coding: utf-8 -*-
"""PR24 真实四件套（PG19 + RustFS + Qdrant v1.21.0）可配置标签体系、布尔分面下推与同义词检索集成验收测试。"""

from __future__ import annotations

import asyncio
import os
import uuid
from pathlib import Path

import pytest
from qdrant_client import AsyncQdrantClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import BaseConfig
from app.core.enums import OutboxEventType
from app.db import session as db_session
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import VectorCollectionTarget
from app.models.outbox import KbOutboxEvent
from app.services.document_service import submit_document
from app.services.documents.mutations import update_document_metadata
from app.services.evidence.search import execute_retrieval
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.delivery import dispatch_single_outbox_event
from app.services.vocabulary.lexicon import (
    extract_document_synonym_candidates,
    list_lexicon_candidates,
    review_lexicon_candidate,
)
from app.services.vocabulary.packages import (
    import_lexicon_package,
    set_kb_inherited_ids,
)
from tests.fakes import DeterministicEmbeddingGateway

RUN_REAL = os.getenv("KB_RUN_REAL_INTEGRATION", "").strip().lower() in {"1", "true", "yes"}


def _real_settings(local_rustfs_dir: Path) -> BaseConfig:
    """读取当前真实 PG19 + RustFS + Qdrant 集成测试环境配置。"""
    rustfs_enabled = os.getenv("RUSTFS_ENABLED", "true").strip().lower() in {"1", "true", "yes"}
    return BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=os.getenv("POSTGRESQL_HOSTNAME", "127.0.0.1"),
        POSTGRESQL_PORT=int(os.getenv("POSTGRESQL_PORT", "25432")),
        POSTGRESQL_USERNAME=os.getenv("POSTGRESQL_USERNAME", "ragpro"),
        POSTGRESQL_PASSWORD=os.getenv("POSTGRESQL_PASSWORD", "ragpro_dev_password"),
        POSTGRESQL_DATABASE=os.getenv("POSTGRESQL_DATABASE", "loom_rag"),
        RUSTFS_ENABLED=rustfs_enabled,
        RUSTFS_ENDPOINT_URL=os.getenv("RUSTFS_ENDPOINT_URL", "http://127.0.0.1:29000"),
        RUSTFS_ACCESS_KEY=os.getenv("RUSTFS_ACCESS_KEY", "ragpro"),
        RUSTFS_SECRET_KEY=os.getenv("RUSTFS_SECRET_KEY", "ragpro_dev_password"),
        RUSTFS_LOCAL_DIR=str(local_rustfs_dir),
        QDRANT_ENABLED=True,
        QDRANT_URL=os.getenv("QDRANT_URL", "http://127.0.0.1:26333"),
        QDRANT_API_KEY=os.getenv("QDRANT_API_KEY", ""),
        QDRANT_TIMEOUT_SECONDS=15,
    )


@pytest.mark.skipif(not RUN_REAL, reason="设置 KB_RUN_REAL_INTEGRATION=1 后执行真实 PG19 + RustFS + Qdrant v1.21.0 集成验收")
def test_pr24_real_pg19_and_qdrant_boolean_facets_inheritance_tag_sync_and_anchors(tmp_path: Path) -> None:
    """在真实 PG19 + RustFS + Qdrant v1.21.0 上验证 PR24 全链路契约。

    1) Qdrant 原生 MatchAny + Filter.must 布尔分面下推（同维 OR / 跨维 AND / 不存在标签 0 命中）；
    2) YAML/CSV 导入、模板继承、文档上传与真实 Qdrant UPDATE_TAGS Outbox 同步；
    3) 红头发文字号（国网运检〔2025〕18号）与 DL/T 596-2021 真实 PG19 锚点命中 + ENFORCED 同义词查时扩展。
    """
    cfg = _real_settings(tmp_path / "rustfs_pr24")
    suffix = uuid.uuid4().hex[:8]
    tenant_id = f"tenant-real-pr24-{suffix}"
    base_kb_id = f"kb-base-{suffix}"
    app_kb_id = f"kb-app-{suffix}"
    csv_kb_id = f"kb-csv-{suffix}"

    store = QdrantHybridVectorStore.from_settings(cfg)
    embed = DeterministicEmbeddingGateway(dimensions=1024)
    storage = RustFSClient.from_settings(cfg)

    target_app = VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=app_kb_id,
        generation=1,
        dimensions=1024,
        model="embedding-default",
        allow_lexical_fallback=True,
    )

    base_yaml = """
version: 1
tags:
  - dimension: doc_type
    canonical_name: 安全规程
    match_hints: [安全规程]
  - dimension: doc_type
    canonical_name: 技术标准
    match_hints: [技术标准]
  - dimension: org_domain
    canonical_name: 变电
    match_hints: [变电]
  - dimension: org_domain
    canonical_name: 输电
    match_hints: [输电]
"""
    local_yaml = """
version: 1
tags:
  - dimension: doc_type
    canonical_name: 运行周报
    match_hints: [运行周报]
  - dimension: doc_type
    canonical_name: 应急预案
    match_hints: [应急预案]
"""
    sample_csv = "\n".join(
        [
            "dimension,canonical_name,aliases,description,match_hints,parent",
            "doc_type,试验报告,预试报告,高压预防性试验报告,试验报告,",
            "org_domain,变电,变电运检,变电站专业,变电,",
        ],
    )

    async def _run() -> None:
        engine = create_async_engine(cfg.database_url)
        old_engine = db_session.engine
        db_session.configure_engine(engine)
        qdrant_client = AsyncQdrantClient(url=cfg.QDRANT_URL, api_key=cfg.QDRANT_API_KEY or None, check_compatibility=False)
        try:
            assert (await store.ping())["status"] == "ok"
            assert await storage.ping() is True

            # 1) YAML/CSV 导入与模板继承
            async with db_session.AsyncSessionLocal() as db:
                res_base = await import_lexicon_package(
                    db,
                    tenant_id=tenant_id,
                    kb_id=base_kb_id,
                    fmt="yaml",
                    content=base_yaml,
                )
                assert res_base["created"] == 4

                inh = await set_kb_inherited_ids(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    inherited_kb_ids=[base_kb_id],
                )
                assert inh["inherited_kb_ids"] == [base_kb_id]

                res_local = await import_lexicon_package(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    fmt="yaml",
                    content=local_yaml,
                )
                assert res_local["created"] == 2

                res_csv = await import_lexicon_package(
                    db,
                    tenant_id=tenant_id,
                    kb_id=csv_kb_id,
                    fmt="csv",
                    content=sample_csv,
                )
                assert res_csv["created"] == 2

            # 2) 上传 4 篇覆盖规程/标准/周报/红头文件/术语定义的真实文档至真实 PG19 + RustFS + Qdrant v1.21.0
            async def _ingest_doc(title: str, content: str, caller_tags: list[str] | None = None) -> tuple[str, str]:
                async with db_session.AsyncSessionLocal() as db:
                    receipt = await submit_document(
                        db,
                        tenant_id=tenant_id,
                        kb_id=app_kb_id,
                        title=title,
                        content=content,
                        mime_type="text/markdown",
                        caller_tags=caller_tags or [],
                        wait_timeout_ms=0,
                        settings=cfg,
                        storage_client=storage,
                    )
                w_res = await run_ingest_worker_job(
                    db_session.AsyncSessionLocal,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    doc_uid=receipt["doc_uid"],
                    run_uid=receipt["run_uid"],
                    worker_id=f"pr24-real-worker-{suffix}",
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                assert w_res["status"] == "completed", w_res
                return (str(receipt["doc_uid"]), str(w_res["build_uid"]))

            doc_safety_uid, _ = await _ingest_doc(
                "国网运检〔2025〕18号 变电安全规程",
                "# 1 术语和定义\n全封闭组合电器（GIS）：采用六氟化硫气体绝缘的金属封闭开关设备。\n"
                "# 2 变电安全红线\n依据 国网运检〔2025〕18号 规定，主变油色谱乙炔超标须立即停运检查。",
            )
            doc_std_uid, _ = await _ingest_doc(
                "DL/T 596-2021 变电技术标准",
                "# 1 预防性试验\n依据 DL/T 596-2021 要求，变电主变油色谱乙炔超标时必须对全封闭组合电器与主变开展复测。",
            )
            doc_trans_uid, _ = await _ingest_doc(
                "输电线路安全规程",
                "# 1 输电巡视\n输电线路跨越区段出现主变油色谱乙炔超标关联告警时的联动处置要求。",
            )
            doc_weekly_uid, _ = await _ingest_doc(
                "变电运行周报第12期",
                "# 1 本周态势\n变电运行周报汇总：主变油色谱乙炔超标台账及缺陷闭环跟踪。",
            )

            # 3) 验证真实 Qdrant v1.21.0 MatchAny + Filter.must 布尔分面下推
            async with db_session.AsyncSessionLocal() as db:
                combo = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    query="主变油色谱乙炔超标",
                    top_k=10,
                    tag_filters=["doc_type:安全规程", "doc_type:技术标准", "org_domain:变电"],
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                combo_uids = {ev["doc_uid"] for ev in combo["evidences"]}
                assert combo_uids == {doc_safety_uid, doc_std_uid}
                assert doc_weekly_uid not in combo_uids
                assert doc_trans_uid not in combo_uids

                weekly = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    query="主变油色谱乙炔超标",
                    top_k=10,
                    tag_filters=["doc_type:运行周报"],
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                assert {ev["doc_uid"] for ev in weekly["evidences"]} == {doc_weekly_uid}

                missing = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    query="主变油色谱乙炔超标",
                    top_k=10,
                    tag_filters=["doc_type:不存在"],
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                assert missing["evidences"] == []

            # 4) 在真实 Qdrant v1.21.0 上验证 UPDATE_TAGS Outbox 改标同步
            async with db_session.AsyncSessionLocal() as db:
                await update_document_metadata(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    doc_uid=doc_weekly_uid,
                    tags=["doc_type:应急预案", "org_domain:变电"],
                    vector_store=store,
                    settings=cfg,
                )
                pending_events = list(
                    (
                        await db.execute(
                            select(KbOutboxEvent).where(
                                KbOutboxEvent.tenant_id == tenant_id,
                                KbOutboxEvent.kb_id == app_kb_id,
                                KbOutboxEvent.doc_uid == doc_weekly_uid,
                                KbOutboxEvent.event_type == OutboxEventType.UPDATE_TAGS.value,
                                KbOutboxEvent.target_status != "DELIVERED",
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                for ev in pending_events:
                    await dispatch_single_outbox_event(db, ev, vector_store=store, settings=cfg)

                after_sync = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    query="主变油色谱乙炔超标",
                    top_k=10,
                    tag_filters=["doc_type:应急预案"],
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                assert {ev["doc_uid"] for ev in after_sync["evidences"]} == {doc_weekly_uid}

            # 5) 红头文件 国网运检〔2025〕18号 与 DL/T 596-2021 真实 PG19 锚点命中 + ENFORCED 同义词查时扩展
            async with db_session.AsyncSessionLocal() as db:
                red_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    query="国网运检〔2025〕18号",
                    top_k=5,
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                assert red_ret["intent"] == "StandardHybrid"
                assert red_ret["evidences"][0]["doc_uid"] == doc_safety_uid

                dlt_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    query="DL/T 596-2021",
                    top_k=5,
                    storage_client=storage,
                    vector_store=store,
                    model_gateway=embed,
                    settings=cfg,
                )
                assert dlt_ret["intent"] == "StandardHybrid"
                assert dlt_ret["evidences"][0]["doc_uid"] == doc_std_uid

                # 抽取候选并转正“全封闭组合电器 <-> GIS”，不重建索引在真实 Qdrant 上经稀疏向量命中 doc_std_uid（正文仅含“全封闭组合电器”不含“GIS”）
                await extract_document_synonym_candidates(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    doc_uid=doc_safety_uid,
                    storage_client=storage,
                    settings=cfg,
                )
                cands = await list_lexicon_candidates(db, tenant_id=tenant_id, kb_id=app_kb_id, review_status="ADVISORY")
                gis_cand = next(item for item in cands["items"] if item["canonical_name"] == "全封闭组合电器")
                await review_lexicon_candidate(
                    db,
                    tenant_id=tenant_id,
                    kb_id=app_kb_id,
                    concept_uid=gis_cand["concept_uid"],
                    action="APPROVE",
                )

                embed.fail_with = RuntimeError("sparse_only_qdrant_proof")
                try:
                    gis_ret = await execute_retrieval(
                        db,
                        tenant_id=tenant_id,
                        kb_id=app_kb_id,
                        query="GIS",
                        top_k=5,
                        storage_client=storage,
                        vector_store=store,
                        model_gateway=embed,
                        settings=cfg,
                    )
                finally:
                    embed.fail_with = None
                hit_uids = [ev["doc_uid"] for ev in gis_ret["evidences"]]
                assert doc_std_uid in hit_uids
                cert_names = {item["canonical_name"] for item in gis_ret["_meta"]["certified_terms"]}
                assert "全封闭组合电器" in cert_names
        finally:
            if await qdrant_client.collection_exists(target_app.collection):
                await qdrant_client.delete_collection(collection_name=target_app.collection)
            await qdrant_client.close()
            await store.close()
            await storage.close()
            await engine.dispose()
            db_session.configure_engine(old_engine)

    asyncio.run(_run())
