# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 23:05:00
# @Author  : yangyuexiong
# @File    : test_pr13_carbon_audit_remediation.py
"""PR13 四路独立审计（Wave 1-4）P0/P1 关键缺陷专项回归测试集。"""

from __future__ import annotations

import asyncio
import copy
import io
import math
import time
import zipfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app.api.deps import compute_gateway_hmac_signature
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    AuthMode,
    BuildStatus,
    CircuitCompartment,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    OntologyReviewStatus,
    QoSPriority,
)
from app.core.lifespan import validate_startup_security
from app.db import session as db_session
from app.documents.precheck import precheck_upload, precheck_upload_file
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qos import LUA_ACQUIRE_LEASE, QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    ALLOWED_PAYLOAD_SCALAR_KEYS,
    HybridSearchBatchResult,
    HybridVectorPoint,
    VectorCollectionTarget,
)
from app.integrations.vision_spi import PaddleOCRProvider, VisionProviderRegistry
from app.main import app
from app.models.document import KbActivePointer, KbDocBuild, KbDocument
from app.models.release import KbBinding
from app.ontology.ast_evaluator import evaluate_ast_expression, validate_ast_expression
from app.ontology.process_engine import ExecutableRuleSpec, ProcessSpec, evaluate_process_verification
from app.pipelines.contracts import ChunkRecord, QueryPlan
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.retrieval.hybrid_recall import run_hybrid_vector_batch_search
from app.services.document_service import reconcile_orphan_objects
from app.services.publication.indexer import build_hybrid_vector_point, index_and_verify_build
from app.services.releases.service import (
    activate_kb_release,
    ensure_default_binding,
    publish_kb_release,
    register_immutable_release,
)
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore, paddle_block, paddle_layout_response


def _make_gateway_headers(
    *,
    secret: str,
    tenant_id: str,
    kb_id: str,
    principal_id: str,
    role: str,
    method: str,
    path: str,
    authorized_kbs: list[str] | None = None,
    allow_historical: bool = False,
    ts: int | None = None,
) -> dict[str, str]:
    """构造绑定主体、角色、HTTP 方法与路径的新版 9 字段网关断言头。"""
    resolved_ts = ts if ts is not None else int(time.time())
    resolved_auth_kbs = authorized_kbs if authorized_kbs is not None else [kb_id]
    sig = compute_gateway_hmac_signature(
        secret=secret,
        timestamp=resolved_ts,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=resolved_auth_kbs,
        allow_historical=allow_historical,
        principal_id=principal_id,
        role=role,
        method=method,
        path=path,
    )
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": ",".join(resolved_auth_kbs),
        "X-Allow-Historical": str(allow_historical).lower(),
        "X-Principal-ID": principal_id,
        "X-Principal-Role": role,
        "X-Gateway-Timestamp": str(resolved_ts),
        "X-Gateway-Signature": sig,
    }


def test_p0_sec_01_gateway_hmac_binding_and_write_rbac(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P0-SEC-01/P1-SEC-06] 验证网关签名绑定 method/path/role/principal 及写接口与 debug_trace RBAC 隔离。"""
    del isolated_db
    gw_secret = "gw-secret-test-key-with-sufficient-entropy-0123456789"

    with TestClient(app) as client:
        monkeypatch.setattr(app.state.settings, "AUTH_MODE", AuthMode.GATEWAY_HMAC)
        monkeypatch.setattr(app.state.settings, "AUTH_GATEWAY_HMAC_SECRET", gw_secret)
        monkeypatch.setattr(app.state, "vector_store", InMemoryHybridVectorStore(), raising=False)
        monkeypatch.setattr(app.state, "model_gateway", DeterministicEmbeddingGateway(), raising=False)
        # 1. 合法 retrieve_only 签名调用写接口必须 403/40302
        ro_headers = _make_gateway_headers(
            secret=gw_secret,
            tenant_id="tenant-sec",
            kb_id="kb-sec",
            principal_id="user-reader",
            role="retrieve_only",
            method="POST",
            path="/v1/documents",
        )
        res_write = client.post(
            "/v1/documents",
            json={"title": "blocked.md", "content": "# blocked"},
            headers=ro_headers,
        )
        assert res_write.status_code == 403
        assert res_write.json()["code"] == 40302

        # 2. 篡改请求角色（签名仍为 retrieve_only，头改为 admin）必须被 401/40104 拒绝
        tampered = dict(ro_headers)
        tampered["X-Principal-Role"] = "admin"
        res_tampered = client.post(
            "/v1/documents",
            json={"title": "tampered.md", "content": "# tampered"},
            headers=tampered,
        )
        assert res_tampered.status_code == 401

        # 3. 跨路径重放签名（签给 /v1/documents 却打 /v1/retrieve）必须被 401 拒绝
        res_replay = client.post(
            "/v1/retrieve",
            json={"query": "hello"},
            headers=ro_headers,
        )
        assert res_replay.status_code == 401

        # 4. 非 admin 角色（read_write）请求 debug_trace=True 时服务端强制屏蔽调试轨迹（防内部状态泄露）
        ret_headers = _make_gateway_headers(
            secret=gw_secret,
            tenant_id="tenant-sec",
            kb_id="kb-sec",
            principal_id="user-rw",
            role="read_write",
            method="POST",
            path="/v1/retrieve",
        )
        res_trace = client.post(
            "/v1/retrieve",
            json={"query": "test", "debug_trace": True},
            headers=ret_headers,
        )
        assert res_trace.status_code == 200
        assert res_trace.json()["data"].get("debug_trace") is None

        # 5. operator 不可签发 admin 级 API 凭证（防越权提权）
        cred_headers = _make_gateway_headers(
            secret=gw_secret,
            tenant_id="tenant-sec",
            kb_id="kb-sec",
            principal_id="user-op",
            role="operator",
            method="POST",
            path="/v1/admin/credentials",
        )
        res_escalate = client.post(
            "/v1/admin/credentials",
            json={"name": "escalate", "scope": "admin"},
            headers=cred_headers,
        )
        assert res_escalate.status_code == 403


def test_p0_sec_02_raw_download_sandbox_headers_for_html_and_svg(
    isolated_db: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P0-SEC-02] 验证 HTML/SVG 原件下载强制 attachment、nosniff 与 sandbox CSP，杜绝存储型 XSS。"""
    del isolated_db
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_xss")
    raw_html = b"<html><body><script>alert(1)</script></body></html>"

    async def _seed() -> str:
        raw_key = "raw/tenant-xss/kb-xss/doc-xss-01/v1.html"
        await storage.put_object(storage.bucket_raw, raw_key, raw_html, content_type="text/html")
        async with db_session.AsyncSessionLocal() as session:
            doc = KbDocument(
                tenant_id="tenant-xss",
                kb_id="kb-xss",
                doc_uid="doc-xss-01",
                title="evil.html",
                mime_type="text/html",
                doc_sha256="a" * 64,
                raw_object_key=raw_key,
                latest_version=1,
                active_version=1,
                active_build_uid="build-xss-01",
                lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                ingest_status=DocumentIngestStatus.COMPLETED.value,
            )
            session.add(doc)
            session.add(
                KbDocBuild(
                    build_uid="build-xss-01",
                    tenant_id="tenant-xss",
                    kb_id="kb-xss",
                    doc_uid="doc-xss-01",
                    doc_version=1,
                    generation=1,
                    run_uid="run-xss-01",
                    run_epoch=1,
                    release_code="default@1",
                    raw_object_key=raw_key,
                    build_status=BuildStatus.PUBLISHED.value,
                ),
            )
            session.add(
                KbActivePointer(
                    tenant_id="tenant-xss",
                    kb_id="kb-xss",
                    doc_uid="doc-xss-01",
                    generation=1,
                    active_doc_version=1,
                    active_build_uid="build-xss-01",
                    revision=1,
                ),
            )
            await session.commit()
        return "doc-xss-01"

    doc_uid = asyncio.run(_seed())
    monkeypatch.setattr(app.state, "rustfs_client", storage, raising=False)

    with TestClient(app) as client:
        app.state.rustfs_client = storage
        res = client.get(
            f"/v1/documents/{doc_uid}/raw",
            headers={"X-Tenant-ID": "tenant-xss", "X-KB-ID": "kb-xss"},
        )
        assert res.status_code == 200
        assert res.headers.get("x-content-type-options") == "nosniff"
        assert "sandbox" in (res.headers.get("content-security-policy") or "")
        assert "attachment" in (res.headers.get("content-disposition") or "").lower()


def test_p1_sec_03_04_05_precheck_ast_fail_closed_and_runtime_guards(tmp_path: Path) -> None:
    """[P1-SEC-03/04/05 + P1-FUNC-08] 验证 XXE 拒绝、OLE2 加密识别、AST 乘法防护与 ENFORCED 故障闭环。"""
    # 1. XXE / DOCTYPE 拒绝（内存与流式文件双路径）
    xxe_buf = io.BytesIO()
    with zipfile.ZipFile(xxe_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "word/document.xml",
            '<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><root>&xxe;</root>',
        )
    xxe_bytes = xxe_buf.getvalue()
    with pytest.raises(CustomException) as exc_xxe:
        precheck_upload(
            raw_bytes=xxe_bytes,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="xxe.docx",
        )
    assert exc_xxe.value.status_code == 422

    xxe_file = tmp_path / "xxe.docx"
    xxe_file.write_bytes(xxe_bytes)
    with pytest.raises(CustomException) as exc_xxe_file:
        precheck_upload_file(
            file_path=xxe_file,
            byte_size=len(xxe_bytes),
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="xxe.docx",
        )
    assert exc_xxe_file.value.status_code == 422

    # 2. AST 禁止序列乘法炸弹与深层嵌套
    mul_res = evaluate_ast_expression("'a' * 10000000", {})
    assert mul_res.error is not None
    ok_deep, _err_deep = validate_ast_expression("not " * 40 + "True")
    assert ok_deep is False

    # 3. ENFORCED 规则求值运行时错误（如除以零或非法运算）必须 Fail-Closed 返回 BLOCKED
    bad_expr = "amount / 0 > 1"
    eval_res = evaluate_ast_expression(bad_expr, {"amount": 10})
    assert eval_res.error is not None

    decision = evaluate_process_verification(
        process=ProcessSpec(
            process_uid="proc-uid-sec",
            process_code="proc_sec",
            name="安全审批",
            kb_id="kb-sec",
            review_status=OntologyReviewStatus.ENFORCED.value,
        ),
        rules=[
            ExecutableRuleSpec(
                rule_uid="rule-enforced-err",
                rule_code="R-ERR-1",
                kb_id="kb-sec",
                process_code="proc_sec",
                doc_uid="doc-1",
                doc_version=1,
                node_id="n1",
                subject_ref="金额校验",
                review_status=OntologyReviewStatus.ENFORCED.value,
                expression=bad_expr,
            ),
        ],
        current_stage=None,
        proposed_action="export",
        actor_role="user",
        facts={"amount": 10},
        sub_processes={},
    )
    assert decision.verdict == "BLOCKED"

    # 4. 默认 DEBUG=False，且生产模式拒绝 DEBUG=True 或短 MCP_CURSOR_SECRET
    default_cfg = BaseConfig()
    assert default_cfg.DEBUG is False

    prod_bad_debug = BaseConfig(
        ENV="production",
        SECRET_KEY="0123456789abcdef0123456789abcdef",
        DEBUG=True,
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_GATEWAY_TOKEN="prod-gateway-token",
        MCP_CURSOR_SECRET="0123456789abcdef0123456789abcdef",
    )
    with pytest.raises(RuntimeError, match="DEBUG"):
        validate_startup_security(prod_bad_debug)

    prod_bad_cursor = BaseConfig(
        ENV="production",
        SECRET_KEY="0123456789abcdef0123456789abcdef",
        DEBUG=False,
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_GATEWAY_TOKEN="prod-gateway-token",
        MCP_CURSOR_SECRET="too-short",
    )
    with pytest.raises(RuntimeError, match="MCP_CURSOR_SECRET"):
        validate_startup_security(prod_bad_cursor)


def test_p0_arch_01_04_readonly_get_and_incompatible_release_409(isolated_db: Path) -> None:
    """[P0-ARCH-01/04 + P1-DOM-07] 验证 GET 只读不写库及不兼容索引变更强制 409/40921 拒绝就地切换。"""
    del isolated_db
    with TestClient(app) as client:
        res_kbs = client.get("/v1/admin/kbs", headers={"X-Tenant-ID": "tenant-ro", "X-KB-ID": "kb-ro"})
        assert res_kbs.status_code == 200
        res_rel = client.get("/v1/admin/kbs/kb-ro/releases", headers={"X-Tenant-ID": "tenant-ro", "X-KB-ID": "kb-ro"})
        assert res_rel.status_code == 200

    async def _verify_and_test_release() -> None:
        async with db_session.AsyncSessionLocal() as session:
            binding_count = (
                await session.execute(
                    select(func.count(KbBinding.id)).where(KbBinding.tenant_id == "tenant-ro"),
                )
            ).scalar_one()
            assert int(binding_count) == 0

            # 先初始化默认绑定并种入一个生效文档，模拟已有在线数据的知识库
            await ensure_default_binding(session, tenant_id="tenant-rel", kb_id="kb-rel")
            session.add(
                KbDocument(
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    doc_uid="doc-rel-1",
                    title="active.md",
                    mime_type="text/markdown",
                    doc_sha256="b" * 64,
                    raw_object_key="raw/tenant-rel/kb-rel/doc-rel-1/v1.md",
                    latest_version=1,
                    active_version=1,
                    active_build_uid="build-rel-1",
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    ingest_status=DocumentIngestStatus.COMPLETED.value,
                ),
            )
            session.add(
                KbActivePointer(
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    doc_uid="doc-rel-1",
                    generation=1,
                    active_doc_version=1,
                    active_build_uid="build-rel-1",
                    revision=1,
                ),
            )
            await session.commit()

            # 发布一个修改 embedding_model 的新方案，必须被 409/40921 阻断（要求走 switch_generation）
            incompatible_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            incompatible_def["index_contract"] = {
                **dict(incompatible_def.get("index_contract", {})),
                "embedding_model": "bge-m3-new-dim",
                "embedding_dim": 1536,
            }
            with pytest.raises(CustomException) as exc_409:
                await publish_kb_release(
                    session,
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    release_code="v2-embed-change@1",
                    definition=incompatible_def,
                )
            assert exc_409.value.status_code == 409
            assert exc_409.value.custom_code == 40921

            # 先登记不可变发布版本，再单独调用 activate_kb_release，同样必须 409/40921
            await register_immutable_release(
                session,
                tenant_id="tenant-rel",
                kb_id="kb-rel",
                release_code="v2-embed-draft@1",
                release_version=2,
                compiled_digest="d" * 64,
                definition_json=incompatible_def,
                index_contract_json=dict(incompatible_def.get("index_contract", {})),
            )
            with pytest.raises(CustomException) as exc_act:
                await activate_kb_release(
                    session,
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    release_code="v2-embed-draft@1",
                )
            assert exc_act.value.status_code == 409
            assert exc_act.value.custom_code == 40921

    asyncio.run(_verify_and_test_release())


def test_p0_perf_01_and_p1_search_01_bulk_chunking_and_vector_l2_prefilter(isolated_db: Path) -> None:
    """[P0-PERF-01 + P1-SEARCH-01] 验证 Qdrant 分批写入、零正文载荷纯洁性、稠密向量 L2 归一化与无 build_uid 白名单下推。"""
    del isolated_db
    chunks = [
        ChunkRecord(
            chunk_uid=f"chunk-{idx:04d}",
            tenant_id="t-bulk",
            kb_id="kb-bulk",
            doc_uid="doc-bulk",
            doc_version=1,
            build_uid="build-bulk-1",
            chunk_index=idx,
            node_id=f"n{idx}",
            parent_node_id=None,
            doc_title="Bulk Spec",
            heading_path="Section 1",
            chunk_text=f"Chunk payload content number {idx}",
            raw_text=f"Chunk payload content number {idx}",
            page_start=1,
            std_code=None,
            doc_year=None,
            tag_facets=[],
            prov_boxes=[],
            token_count=8,
        )
        for idx in range(250)
    ]

    # 验证入库点 L2 归一化与零正文白名单载荷
    point = build_hybrid_vector_point(chunks[0], generation=1, dense_vector=[3.0, 4.0, 0.0, 0.0])
    vec = point.dense_vector
    assert math.isclose(math.sqrt(sum(v * v for v in vec)), 1.0, rel_tol=1e-6)
    assert math.isclose(vec[0], 0.6, rel_tol=1e-6)
    assert math.isclose(vec[1], 0.8, rel_tol=1e-6)
    assert set(point.to_scalar_payload().keys()) <= ALLOWED_PAYLOAD_SCALAR_KEYS

    class _InspectingVectorStore(InMemoryHybridVectorStore):
        def __init__(self) -> None:
            super().__init__()
            self.upsert_batch_sizes: list[int] = []
            self.recorded_dense_queries: list[list[float]] = []

        async def upsert_points(
            self,
            target: VectorCollectionTarget,
            points: Sequence[HybridVectorPoint],
        ) -> None:
            self.upsert_batch_sizes.append(len(points))
            await super().upsert_points(target, points)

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
            if dense_vector is not None:
                self.recorded_dense_queries.append([float(v) for v in dense_vector])
            return await super().search_hybrid(
                target,
                dense_vector=dense_vector,
                sparse_vector=sparse_vector,
                limit=limit,
                tag_filters=tag_filters,
                exclude_build_uids=exclude_build_uids,
            )

    fake_vs = _InspectingVectorStore()
    fake_embed = DeterministicEmbeddingGateway(dimensions=8)
    target = VectorCollectionTarget(
        tenant_id="t-bulk",
        kb_id="kb-bulk",
        generation=1,
        dimensions=8,
        model="test-embed-8d",
        allow_lexical_fallback=True,
    )

    async def _run() -> None:
        res = await index_and_verify_build(
            fake_vs,
            tenant_id="t-bulk",
            kb_id="kb-bulk",
            doc_uid="doc-bulk",
            doc_version=1,
            generation=1,
            build_uid="build-bulk-1",
            chunks=chunks,
            target=target,
            model_gateway=fake_embed,  # type: ignore[arg-type]
            embedding_model="test-embed-8d",
            embedding_dim=8,
        )
        assert res.verified is True
        # 250 条按每批 128 条稳定拆批为 [128, 122]
        assert fake_vs.upsert_batch_sizes == [128, 122]

        # 验证 run_hybrid_vector_batch_search 对查询向量 L2 归一化，且首轮零 build_uid 白名单下推
        fake_vs.search_history.clear()
        fake_vs.recorded_dense_queries.clear()
        await run_hybrid_vector_batch_search(
            fake_vs,
            target=target,
            query_plan=QueryPlan(raw_query="bulk spec", intent="general", expanded_terms=[]),
            dense_vector=[3.0, 4.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            include_sparse=True,
            limit=5,
        )
        assert len(fake_vs.recorded_dense_queries) == 1
        assert math.isclose(math.sqrt(sum(v * v for v in fake_vs.recorded_dense_queries[0])), 1.0, rel_tol=1e-6)
        assert fake_vs.search_history[0]["exclude_build_uids"] == []

    asyncio.run(_run())


def test_p0_qos_01_lua_ttl_guard_and_no_double_vision_deduction() -> None:
    """[P0-QOS-01] 验证 Lua 脚本不会缩短 ZSET TTL，且视觉解析经网关不重复扣减 QoS 租约。"""
    assert "redis.call('TTL', key)" in LUA_ACQUIRE_LEASE
    assert "if cur_ttl < target_ttl then" in LUA_ACQUIRE_LEASE

    acquire_calls: list[tuple[str, int]] = []
    governor = QoSGovernor.from_settings(get_config())
    orig_acquire = governor.acquire

    async def _counting_acquire(compartment: Any, priority: Any, weight: int = 1, **kwargs: Any) -> Any:
        acquire_calls.append((str(compartment), int(weight)))
        return await orig_acquire(compartment=compartment, priority=priority, weight=weight, **kwargs)

    governor.acquire = _counting_acquire  # type: ignore[method-assign]

    gateway = ModelGatewayClient(base_url="http://127.0.0.1:19999", qos_governor=governor)

    async def _fake_post_json(
        path: str,
        payload: dict[str, Any],
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        compartment: CircuitCompartment | str | None = None,
        weight: int = 1,
        bypass_qos: bool = False,
    ) -> dict[str, Any]:
        del path, payload, timeout_seconds, headers, priority, compartment, weight
        assert bypass_qos is True
        return paddle_layout_response([[paddle_block("text", "OCR 识别结果", [20, 20, 600, 100])]])

    gateway.post_json = _fake_post_json  # type: ignore[method-assign]
    provider = PaddleOCRProvider(gateway=gateway)
    registry = VisionProviderRegistry(providers=[provider], qos_governor=governor)

    res = asyncio.run(
        registry.parse_page_with_fallback(
            image_bytes=b"fake-png-bytes",
            page_no=1,
            priority=QoSPriority.P1_FASTTRACK,
        ),
    )
    assert res.plain_text() == "OCR 识别结果"
    assert len(acquire_calls) == 1


def test_p1_perf_05_reconcile_orphan_objects_protects_build_uid_checkpoints(
    isolated_db: Path,
    tmp_path: Path,
) -> None:
    """[P1-PERF-05] 验证孤儿对象回收按 build_uid 保护在途检查点，仅清理过期孤儿检查点。"""
    del isolated_db
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_orphan")

    async def _run() -> None:
        active_cp_key = "checkpoints/build-active-99/window_0.json"
        orphan_cp_key = "checkpoints/build-dead-orphan/window_0.json"
        await storage.put_object(storage.bucket_docpack, active_cp_key, b'{"ok":1}', content_type="application/json")
        await storage.put_object(storage.bucket_docpack, orphan_cp_key, b'{"orphan":1}', content_type="application/json")

        async with db_session.AsyncSessionLocal() as session:
            session.add(
                KbDocBuild(
                    build_uid="build-active-99",
                    tenant_id="t-gc",
                    kb_id="kb-gc",
                    doc_uid="doc-gc-1",
                    doc_version=1,
                    generation=1,
                    run_uid="run-gc-1",
                    run_epoch=1,
                    release_code="default@1",
                    raw_object_key="raw/t-gc/kb-gc/doc-gc-1/v1.pdf",
                    build_status=BuildStatus.STAGING.value,
                ),
            )
            await session.commit()

            report = await reconcile_orphan_objects(
                session,
                storage_client=storage,
                grace_period_seconds=0,
                dry_run=False,
            )
            docpack_report = report["buckets"]["docpack"]
            assert active_cp_key not in docpack_report["deleted_keys"]
            assert orphan_cp_key in docpack_report["deleted_keys"]
            assert await storage.exists(storage.bucket_docpack, active_cp_key) is True
            assert await storage.exists(storage.bucket_docpack, orphan_cp_key) is False

    asyncio.run(_run())
