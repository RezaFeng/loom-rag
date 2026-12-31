# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:50:00
# @Author  : yangyuexiong
# @File    : test_stage6_tagging_lexicon_webhook.py
"""PR #6 Slice 2 端到端测试：五维 H1/LLM 骨架打标、语料词库冷启动与 IK ETag/304、DB 同义词检索扩展及 Webhook 真实投递。"""

import asyncio
import json
import socket
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import ContentLayer, Environment, OutboxEventType, QoSPriority
from app.db import session as db_session
from app.documents.tagging import (
    H1SectionInput,
    InMemorySkeletonTagCache,
    TaxonomyTagSpec,
    build_skeleton_prompt,
    compute_skeleton_template_hash,
    default_skeleton_tag_cache,
    estimate_token_count,
    tag_document_with_llm_skeleton,
    tag_dom_by_h1_sections,
    tag_h1_sections,
)
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.storage import RustFSClient
from app.pipelines.contracts import DOMNode, UnifiedDOM
from app.services.evidence.search import execute_retrieval
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.delivery import (
    OUTBOX_STATUS_FAILED,
    OUTBOX_STATUS_RETRYING,
    WEBHOOK_SIGNATURE_HEADER,
    WebhookSSRFError,
    claim_pending_outbox_batch,
    compute_webhook_signature,
    dispatch_single_outbox_event,
    enqueue_outbox_event,
    validate_webhook_url,
)
from app.services.vocabulary.lexicon import upsert_kb_synonym
from app.services.vocabulary.packages import import_lexicon_package
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import InMemoryHybridVectorStore, deterministic_unit_vector
from tests.ingest_support import create_ingest_app, submit_with_test_worker


def _headers(tenant_id: str, kb_id: str) -> dict[str, str]:
    """构造测试用多租户请求头。"""
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }


def _make_settings(*, env: str = Environment.TEST.value) -> BaseConfig:
    """构造测试应用配置。"""
    return BaseConfig(
        ENV=env,
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
    )


_TEST_FIVE_DIMENSIONS = ("doc_type", "org_domain", "audience", "lifecycle_phase", "topic_domain")


def _sample_taxonomy_pool() -> list[TaxonomyTagSpec]:
    """构造测试专用的显式受控标签池（替代已退役的源码硬编码规则）。"""
    return [
        TaxonomyTagSpec(dimension="doc_type", canonical_name="操作手册", match_hints=("操作手册", "作业手册")),
        TaxonomyTagSpec(dimension="doc_type", canonical_name="管理制度", match_hints=("管理制度", "规范")),
        TaxonomyTagSpec(dimension="doc_type", canonical_name="架构设计", match_hints=("架构设计", "架构规范")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="信息安全", match_hints=("信息安全", "安全审计", "MFA", "RBAC")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="运维管理", match_hints=("运维管理", "日常运维", "容灾", "备份恢复")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="数据合规", match_hints=("数据合规", "数据脱敏", "隐私保护")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="财务内控", match_hints=("财务内控", "预算管理")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="法务合规", match_hints=("法务合规", "合同审查")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="研发工程", match_hints=("研发工程", "接口协议")),
        TaxonomyTagSpec(dimension="audience", canonical_name="安全审计员", match_hints=("安全审计员",)),
        TaxonomyTagSpec(dimension="audience", canonical_name="运维工程师", match_hints=("运维工程师",)),
        TaxonomyTagSpec(dimension="audience", canonical_name="研发工程师", match_hints=("研发工程师",)),
        TaxonomyTagSpec(dimension="lifecycle_phase", canonical_name="监控审计", match_hints=("监控审计", "合规审计")),
        TaxonomyTagSpec(dimension="lifecycle_phase", canonical_name="运行维护", match_hints=("运行维护", "日常运维")),
        TaxonomyTagSpec(dimension="lifecycle_phase", canonical_name="设计评审", match_hints=("设计评审",)),
        TaxonomyTagSpec(dimension="topic_domain", canonical_name="身份认证与访问控制", match_hints=("身份认证", "访问控制", "MFA", "RBAC")),
        TaxonomyTagSpec(dimension="topic_domain", canonical_name="备份与容灾恢复", match_hints=("备份恢复", "容灾")),
        TaxonomyTagSpec(dimension="topic_domain", canonical_name="接口协议与集成", match_hints=("接口协议", "接口集成")),
    ]


def test_five_dimension_h1_rule_tagging_is_section_scoped_and_domain_agnostic() -> None:
    """验证基于显式受控标签池的 H1 章节级打标严格按章节隔离，且空标签池产出空字典零臆造 IT 标签。"""
    sections = [
        H1SectionInput(
            heading="1. 身份认证与访问控制审计",
            body="安全审计员在监控审计阶段核查双因素认证 MFA 与 RBAC 访问控制日志，确保信息安全合规。",
            node_id="sec-1",
        ),
        H1SectionInput(
            heading="2. 备份恢复与灾备演练",
            body="运维工程师在日常运维与运行维护阶段执行异地容灾备份恢复演练，保障运维管理连续性。",
            node_id="sec-2",
        ),
    ]

    # 空标签池必须严格返回空字典与空分面，绝不臆造写死的 IT 行业标签。
    empty_report = tag_h1_sections(
        title="企业平台操作手册",
        sections=sections,
        taxonomy_pool=[],
    )
    assert empty_report.document_tags == {}
    assert empty_report.tag_facets == []
    assert len(empty_report.sections) == 2
    assert all(sec.tags == {} and sec.tag_facets == [] for sec in empty_report.sections)

    report = tag_h1_sections(
        title="企业平台操作手册",
        sections=sections,
        taxonomy_pool=_sample_taxonomy_pool(),
    )

    assert set(report.document_tags.keys()) == set(_TEST_FIVE_DIMENSIONS)
    assert "操作手册" in report.document_tags["doc_type"]
    assert len(report.sections) == 2

    sec1, sec2 = report.sections
    assert "信息安全" in sec1.tags["org_domain"]
    assert "运维管理" not in sec1.tags["org_domain"]
    assert "安全审计员" in sec1.tags["audience"]
    assert "监控审计" in sec1.tags["lifecycle_phase"]
    assert "身份认证与访问控制" in sec1.tags["topic_domain"]

    assert "运维管理" in sec2.tags["org_domain"]
    assert "信息安全" not in sec2.tags["org_domain"]
    assert "运维工程师" in sec2.tags["audience"]
    assert "运行维护" in sec2.tags["lifecycle_phase"]
    assert "备份与容灾恢复" in sec2.tags["topic_domain"]

    # 文档级标签应聚合两章的有效标签。
    assert "信息安全" in report.document_tags["org_domain"]
    assert "运维管理" in report.document_tags["org_domain"]
    assert any(facet.startswith("topic_domain:") for facet in report.tag_facets)


def test_llm_skeleton_prompt_strictly_under_900_tokens_cache_hit_and_fallback() -> None:
    """验证 <900 Token Prompt 硬截断、P2_BULK 模型调用、模板哈希缓存复用及离线/错误回退。"""
    huge_title = "企业研发工程发布治理与数据合规总则 " * 200
    huge_headings = [f"{idx}. 章节标题关于接口协议与备份恢复与权限审计的详细规范条款" for idx in range(1, 200)]
    huge_excerpt = "本章节详细描述了持续集成、蓝绿发布、容灾备份、安全审计与数据脱敏流程。" * 600

    pool = _sample_taxonomy_pool()
    prompt = build_skeleton_prompt(
        title=huge_title,
        headings=huge_headings,
        sample_excerpt=huge_excerpt,
        taxonomy_pool=pool,
        max_tokens=900,
    )
    assert estimate_token_count(prompt) < 900

    # 规范化 H1 骨架忽略编号差异，输出相同模板哈希。
    h1_doc_a = ["1. 适用范围", "2. 身份认证与权限", "3. 审计留存"]
    h1_doc_b = ["第一章 适用范围", "第二章 身份认证与权限", "第三章 审计留存"]
    assert compute_skeleton_template_hash(h1_doc_a) == compute_skeleton_template_hash(h1_doc_b)

    recorded_calls: list[dict[str, Any]] = []
    recorded_priorities: list[Any] = []

    class _RecordingModelGateway(ModelGatewayClient):
        """记录 chat_completions 优先级与真实 HTTP 传输的测试模型网关。"""

        async def chat_completions(
            self,
            payload: dict[str, Any],
            priority: QoSPriority | str = QoSPriority.P0_ONLINE,
            timeout_seconds: float | None = None,
            headers: dict[str, str] | None = None,
            compartment: Any = None,
            weight: int = 1,
            path: str = "/v1/chat/completions",
        ) -> dict[str, Any]:
            recorded_priorities.append(priority)
            kwargs: dict[str, Any] = {
                "payload": payload,
                "priority": priority,
                "timeout_seconds": timeout_seconds,
                "headers": headers,
                "weight": weight,
                "path": path,
            }
            if compartment is not None:
                kwargs["compartment"] = compartment
            return await super().chat_completions(**kwargs)

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        recorded_calls.append(body)
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "doc_type": ["管理制度"],
                                    "org_domain": ["信息安全", "数据合规"],
                                    "audience": ["安全审计员", "运维工程师"],
                                    "lifecycle_phase": ["监控审计"],
                                    "topic_domain": ["身份认证与访问控制"],
                                },
                                ensure_ascii=False,
                            ),
                        },
                    },
                ],
            },
        )

    async def _run() -> None:
        cache = InMemorySkeletonTagCache(max_entries=16)
        gateway = _RecordingModelGateway(
            base_url="http://model-gateway.internal",
            transport=httpx.MockTransport(_mock_handler),
        )
        try:
            # 0) 空标签池直接返回空标签且不触发任何 LLM 调用。
            res_empty = await tag_document_with_llm_skeleton(
                title="2025版平台安全管理制度",
                headings=h1_doc_a,
                sample_excerpt="安全审计员定期检查 RBAC 权限与双因素认证记录。",
                taxonomy_pool=[],
                model_gateway=gateway,
                cache=cache,
            )
            assert res_empty.document_tags == {}
            assert res_empty.tag_facets == []
            assert len(recorded_calls) == 0

            # 1) 首次调用命中 LLM（P2_BULK），Prompt < 900 Token，并写入模板哈希缓存。
            res_first = await tag_document_with_llm_skeleton(
                title="2025版平台安全管理制度",
                headings=h1_doc_a,
                sample_excerpt="安全审计员定期检查 RBAC 权限与双因素认证记录。",
                taxonomy_pool=pool,
                model_gateway=gateway,
                cache=cache,
            )
            assert res_first.source == "llm_skeleton"
            assert res_first.cache_hit is False
            assert res_first.degraded is False
            assert 0 < res_first.prompt_tokens < 900
            assert res_first.document_tags["org_domain"] == ["信息安全", "数据合规"]
            assert len(recorded_calls) == 1
            assert recorded_priorities == [QoSPriority.P2_BULK]

            # 2) 第二篇文档标题不同但 H1 骨架一致 -> 直接命中模板哈希缓存，不触发二次 LLM 调用。
            res_cached = await tag_document_with_llm_skeleton(
                title="2026版平台安全管理制度（修订）",
                headings=h1_doc_b,
                sample_excerpt="完全不同的正文段落样本。",
                taxonomy_pool=pool,
                model_gateway=gateway,
                cache=cache,
            )
            assert res_cached.source == "llm_skeleton_cache"
            assert res_cached.cache_hit is True
            assert res_cached.template_hash == res_first.template_hash
            assert res_cached.document_tags == res_first.document_tags
            assert len(recorded_calls) == 1

            # 3) 网关未配置时干净回退至受控标签池确定性匹配。
            res_offline = await tag_document_with_llm_skeleton(
                title="备份与容灾操作手册",
                headings=["1. 容灾恢复步骤"],
                sample_excerpt="运维工程师按步骤执行备份恢复演练。",
                taxonomy_pool=pool,
                model_gateway=None,
                cache=InMemorySkeletonTagCache(),
            )
            assert res_offline.source == "rule_fallback"
            assert res_offline.degraded is False
            assert res_offline.fallback_reason == "model_gateway_unconfigured"
            assert "操作手册" in res_offline.document_tags["doc_type"]
            assert "运维管理" in res_offline.document_tags["org_domain"]
        finally:
            await gateway.close()

        # 4) 网关异常（HTTP 503）时优雅降级至受控标签池确定性匹配。
        failing_gw = ModelGatewayClient(
            base_url="http://model-gateway.internal",
            transport=httpx.MockTransport(lambda _req: httpx.Response(503, json={"error": "overloaded"})),
        )
        try:
            res_err = await tag_document_with_llm_skeleton(
                title="数据治理合规审计报告",
                headings=["1. 隐私保护抽检"],
                sample_excerpt="安全审计员对数据脱敏与隐私保护执行合规审计。",
                taxonomy_pool=pool,
                model_gateway=failing_gw,
                cache=InMemorySkeletonTagCache(),
            )
            assert res_err.source == "rule_fallback"
            assert res_err.degraded is True
            assert res_err.fallback_reason is not None
            assert res_err.fallback_reason.startswith("llm_error:")
            assert "数据合规" in res_err.document_tags["org_domain"]
        finally:
            await failing_gw.close()

    asyncio.run(_run())


def test_lexicon_bootstrap_ik_etag_304_and_db_synonym_retrieval_expansion(isolated_db: Path) -> None:
    """验证词库冷启动、IK ETag/304 协商及数据库同义词在 POST /v1/retrieve 中的端到端查询扩展。"""
    del isolated_db
    settings = _make_settings()
    app = create_ingest_app(settings=settings)
    tenant_id = "tenant-lex-1"
    kb_id = "kb-lex-1"
    hdrs = _headers(tenant_id, kb_id)

    doc_content = (
        "# 1. 零信任访问控制规范\n\n"
        "企业平台必须启用零信任访问控制与双因素认证（MFA），以降低凭据泄露风险。\n"
        "所有核心服务应遵循服务等级协议（SLA），并在零信任访问控制网关记录审计日志。\n\n"
        "# 2. 灰度发布与弹性治理\n\n"
        "零信任访问控制策略变更需通过灰度发布流水线验证，保障服务等级协议指标稳定。\n"
        "平台同时采用量子密钥托管机制对敏感配置进行全链路加密保护。\n"
    )

    with TestClient(app) as client:
        # 1) 入库测试文档
        upload_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "filename": "zero_trust_policy.md",
                "title": "企业零信任访问控制与服务治理规范",
                "content": doc_content,
                "client_doc_id": "doc-lex-001",
            },
        )
        assert upload_resp.status_code == 200, upload_resp.text

        # 2) 触发语料词库冷启动（第一次）
        boot1 = client.post("/v1/lexicon/bootstrap", headers=hdrs, json={"min_freq": 2, "max_terms": 200})
        assert boot1.status_code == 200, boot1.text
        boot1_data = boot1.json()["data"]
        assert boot1_data["scanned_docs"] >= 1
        assert boot1_data["scanned_chunks"] >= 1
        assert boot1_data["extracted_terms"] > 0
        assert boot1_data["created_terms"] > 0
        assert boot1_data["extracted_synonyms"] >= 2
        assert boot1_data["upserted_synonyms"] >= 2

        # 3) 幂等复跑词库冷启动（第二次应无重复新建）
        boot2 = client.post("/v1/lexicon/bootstrap", headers=hdrs, json={"min_freq": 2, "max_terms": 200})
        assert boot2.status_code == 200
        boot2_data = boot2.json()["data"]
        assert boot2_data["created_terms"] == 0
        assert boot2_data["updated_terms"] == 0

        # 4) GET /v1/lexicon/ik-ext-dict 已在 PR23 彻底退役，必须返回 404
        dict_resp = client.get("/v1/lexicon/ik-ext-dict", headers=hdrs)
        assert dict_resp.status_code == 404

        # 5) 查询同义词列表接口：自动冷启动抽取的候选词默认进入 ADVISORY 待审池，未转正前不进入默认生效表
        enforced_syn_resp = client.get("/v1/lexicon/synonyms", headers=hdrs)
        assert enforced_syn_resp.status_code == 200
        assert enforced_syn_resp.json()["data"]["total"] == 0

        syn_resp = client.get("/v1/lexicon/synonyms?include_advisory=true", headers=hdrs)
        assert syn_resp.status_code == 200
        syn_data = syn_resp.json()["data"]
        assert syn_data["total"] >= 2
        assert "MFA" in syn_data["synonyms"].get("双因素认证", [])
        assert "双因素认证" in syn_data["synonyms"].get("MFA", [])

        # 6) 额外写入一条仅存在于数据库的同义词（原文只有“量子密钥托管”，从未出现“QKM-ALIAS”）
        async def _seed_db_synonym() -> None:
            async with db_session.AsyncSessionLocal() as db:
                await upsert_kb_synonym(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    canonical_term="量子密钥托管",
                    aliases=["QKM-ALIAS"],
                )

        asyncio.run(_seed_db_synonym())

        # 7) POST /v1/retrieve 使用仅存于 DB 同义词表的别名“QKM-ALIAS”检索 -> 成功召回含“量子密钥托管”的证据！
        retrieve_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "QKM-ALIAS",
                "top_k": 5,
                "debug_trace": True,
            },
        )
        assert retrieve_resp.status_code == 200, retrieve_resp.text
        ret_data = retrieve_resp.json()["data"]
        evidences = ret_data["evidences"]
        assert len(evidences) >= 1
        assert any("量子密钥托管" in ev["content"] for ev in evidences)

        # 9) 租户/知识库隔离校验：另一知识库不应看到 kb-lex-1 的词典与同义词
        other_syn = client.get("/v1/lexicon/synonyms", headers=_headers(tenant_id, "kb-other"))
        assert other_syn.status_code == 200
        assert other_syn.json()["data"]["total"] == 0


def test_outbox_webhook_notify_real_http_hmac_ssrf_and_retry_vs_dead_letter(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 WEBHOOK_NOTIFY 真实 POST、HMAC 验签、SSRF 阻断、400 立即死信及 503 重试语义。"""
    del isolated_db
    settings = _make_settings()
    prod_settings = _make_settings(env=Environment.PRODUCTION.value)
    app = create_ingest_app(settings=settings)

    # 先直接验证 validate_webhook_url 对各类 SSRF/混淆 IPv4/非法协议的拦截能力
    for blocked in (
        "http://169.254.169.254/latest/meta-data",
        "http://2852039166/latest/meta-data",
        "http://0x7f000001/hook",
        "http://0177.0.0.1/hook",
        "http://127.1/hook",
        "http://127.0.0.1:8080/hook",
        "http://10.0.0.12/hook",
        "http://172.16.1.5/hook",
        "http://192.168.1.10/hook",
        "http://[::1]/hook",
        "http://[fe80::1]/hook",
        "http://[fc00::1]/hook",
        "http://localhost/hook",
        "file:///etc/passwd",
        "ftp://hooks.example.com/notify",
    ):
        with pytest.raises(WebhookSSRFError):
            validate_webhook_url(blocked, env_name=Environment.PRODUCTION.value, allow_private_urls=True)

    # 在 test 环境显式允许私网测试地址，但在 production/staging 环境即便传 allow_private_urls=True 依然拒绝
    assert validate_webhook_url("http://127.0.0.1:9999/cb", env_name=Environment.TEST.value, allow_private_urls=True) == "http://127.0.0.1:9999/cb"
    with pytest.raises(WebhookSSRFError):
        validate_webhook_url("http://127.0.0.1:9999/cb", env_name=Environment.STAGING.value, allow_private_urls=True)

    with TestClient(app):

        async def _run_webhook_cases() -> None:
            # 模拟公网域名 hooks.example.com 解析到合规公网 IP（93.184.216.34），确保真实执行 DNS 校验且不依赖外网
            loop = asyncio.get_running_loop()
            orig_getaddrinfo = loop.getaddrinfo

            async def _stub_getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> list[Any]:
                if str(host) == "hooks.example.com":
                    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 443)))]
                return await orig_getaddrinfo(host, port, *args, **kwargs)

            monkeypatch.setattr(loop, "getaddrinfo", _stub_getaddrinfo)

            secret = "loom-webhook-test-secret-2026"
            received_requests: list[httpx.Request] = []

            # Case 1: 成功投递 + HMAC-SHA256 签名校验
            def _ok_handler(request: httpx.Request) -> httpx.Response:
                received_requests.append(request)
                return httpx.Response(200, json={"ok": True})

            doc_uid_ok = generate_uuid7()
            async with db_session.AsyncSessionLocal() as db:
                ev_ok = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-wh",
                    kb_id="kb-wh",
                    doc_uid=doc_uid_ok,
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-ok", doc_uid_ok),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={
                        "webhook_url": "https://hooks.example.com/v1/ingest-done",
                        "webhook_secret": secret,
                        "body": {"doc_uid": doc_uid_ok, "status": "ACTIVE"},
                    },
                    target_mask=1,
                )
                async with httpx.AsyncClient(transport=httpx.MockTransport(_ok_handler)) as mock_client:
                    res_ok = await dispatch_single_outbox_event(
                        db,
                        ev_ok,
                        settings=settings,
                        http_client=mock_client,
                    )

                assert res_ok["acked"] is True
                assert res_ok["http_status"] == 200
                assert len(received_requests) == 1
                sent = received_requests[0]
                assert sent.method == "POST"
                assert str(sent.url) == "https://hooks.example.com/v1/ingest-done"
                expected_sig = compute_webhook_signature(sent.content, secret)
                assert sent.headers.get(WEBHOOK_SIGNATURE_HEADER) == expected_sig
                parsed_body = json.loads(sent.content.decode("utf-8"))
                assert parsed_body["event_type"] == OutboxEventType.WEBHOOK_NOTIFY.value
                assert parsed_body["doc_uid"] == doc_uid_ok
                assert parsed_body["data"] == {"doc_uid": doc_uid_ok, "status": "ACTIVE"}
                assert "webhook_secret" not in parsed_body

            # Case 2: SSRF 拦截云元数据地址 http://169.254.169.254/latest/meta-data -> 零 HTTP 请求 + 立即死信
            ssrf_called = 0

            def _should_not_be_called(_request: httpx.Request) -> httpx.Response:
                nonlocal ssrf_called
                ssrf_called += 1
                return httpx.Response(200)

            doc_uid_ssrf = generate_uuid7()
            async with db_session.AsyncSessionLocal() as db:
                ev_ssrf = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-wh",
                    kb_id="kb-wh",
                    doc_uid=doc_uid_ssrf,
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-ssrf", doc_uid_ssrf),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "http://169.254.169.254/latest/meta-data"},
                    target_mask=1,
                )
                async with httpx.AsyncClient(transport=httpx.MockTransport(_should_not_be_called)) as mock_client:
                    res_ssrf = await dispatch_single_outbox_event(
                        db,
                        ev_ssrf,
                        settings=prod_settings,
                        http_client=mock_client,
                        allow_private_urls=True,
                    )
                assert ssrf_called == 0
                assert res_ssrf["acked"] is False
                assert res_ssrf["dead_lettered"] is True
                assert res_ssrf["status"] == OUTBOX_STATUS_FAILED

            # Case 3: 永久 400 错误 -> 立即标记终态 FAILED 死信，不再被认领
            doc_uid_400 = generate_uuid7()
            async with db_session.AsyncSessionLocal() as db:
                ev_400 = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-wh",
                    kb_id="kb-wh",
                    doc_uid=doc_uid_400,
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-400", doc_uid_400),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "https://hooks.example.com/bad-request"},
                    target_mask=1,
                )
                async with httpx.AsyncClient(
                    transport=httpx.MockTransport(lambda _req: httpx.Response(400, json={"error": "bad payload"})),
                ) as mock_client:
                    res_400 = await dispatch_single_outbox_event(
                        db,
                        ev_400,
                        settings=settings,
                        http_client=mock_client,
                        backoff_seconds=0,
                    )
                assert res_400["acked"] is False
                assert res_400["dead_lettered"] is True
                assert res_400["status"] == OUTBOX_STATUS_FAILED
                assert res_400["http_status"] == 400
                assert res_400["retry_count"] == 1
                assert await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=30) == []

            # Case 4: 503 临时故障 -> 进入 RETRYING 重试队列；后续恢复 200 时成功确认；持续 503 超限则死信
            doc_uid_503 = generate_uuid7()
            attempts_503 = 0

            def _flaky_503_handler(_request: httpx.Request) -> httpx.Response:
                nonlocal attempts_503
                attempts_503 += 1
                if attempts_503 < 2:
                    return httpx.Response(503, json={"error": "service unavailable"})
                return httpx.Response(202, json={"accepted": True})

            async with db_session.AsyncSessionLocal() as db:
                ev_503 = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-wh",
                    kb_id="kb-wh",
                    doc_uid=doc_uid_503,
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-503", doc_uid_503),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "https://hooks.example.com/flaky"},
                    target_mask=1,
                )
                async with httpx.AsyncClient(transport=httpx.MockTransport(_flaky_503_handler)) as mock_client:
                    res_retry = await dispatch_single_outbox_event(
                        db,
                        ev_503,
                        settings=settings,
                        http_client=mock_client,
                        backoff_seconds=0,
                        max_retries=3,
                    )
                    assert res_retry["acked"] is False
                    assert res_retry["dead_lettered"] is False
                    assert res_retry["status"] == OUTBOX_STATUS_RETRYING
                    assert res_retry["http_status"] == 503
                    assert res_retry["retry_count"] == 1

                    # 退避到期后可再次被认领并重试成功
                    claimed = await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=30, max_retries=3)
                    assert [item.id for item in claimed] == [ev_503.id]

                    res_recovered = await dispatch_single_outbox_event(
                        db,
                        claimed[0],
                        settings=settings,
                        http_client=mock_client,
                        backoff_seconds=0,
                        max_retries=3,
                    )
                    assert res_recovered["acked"] is True
                    assert res_recovered["http_status"] == 202

            # Case 5: 网络超时持续失败至 max_retries -> 最终死信
            doc_uid_timeout = generate_uuid7()

            def _timeout_handler(request: httpx.Request) -> httpx.Response:
                raise httpx.ReadTimeout("simulated timeout", request=request)

            async with db_session.AsyncSessionLocal() as db:
                ev_to = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-wh",
                    kb_id="kb-wh",
                    doc_uid=doc_uid_timeout,
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-timeout", doc_uid_timeout),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "https://hooks.example.com/slow"},
                    target_mask=1,
                )
                async with httpx.AsyncClient(transport=httpx.MockTransport(_timeout_handler)) as mock_client:
                    r1 = await dispatch_single_outbox_event(
                        db,
                        ev_to,
                        settings=settings,
                        http_client=mock_client,
                        backoff_seconds=0,
                        max_retries=2,
                    )
                    assert r1["status"] == OUTBOX_STATUS_RETRYING
                    assert r1["dead_lettered"] is False

                    claimed_to = await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=30, max_retries=2)
                    assert [item.id for item in claimed_to] == [ev_to.id]

                    r2 = await dispatch_single_outbox_event(
                        db,
                        claimed_to[0],
                        settings=settings,
                        http_client=mock_client,
                        backoff_seconds=0,
                        max_retries=2,
                    )
                    assert r2["status"] == OUTBOX_STATUS_FAILED
                    assert r2["dead_lettered"] is True
                    assert r2["retry_count"] == 2
                    assert await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=30, max_retries=2) == []

        asyncio.run(_run_webhook_cases())


def test_skeleton_tag_cache_tenant_isolation_and_h1_section_scoped_ingest_chunks(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证骨架缓存按 tenant_id:kb_id 隔离、INVISIBLE/NOTES 过滤及入库切块严格按 H1 章节分配分面标签。"""
    del isolated_db

    # 1) 租户隔离骨架缓存：Tenant A 与 Tenant B 相同 H1 骨架绝不串用 LLM 标签
    shared_cache = InMemorySkeletonTagCache(max_entries=16)
    llm_call_idx = 0

    def _tenant_llm_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal llm_call_idx
        llm_call_idx += 1
        domain_tag = "租户甲专属域" if llm_call_idx == 1 else "租户乙专属域"
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "doc_type": ["管理制度"],
                                    "org_domain": [domain_tag],
                                    "audience": ["安全审计员"],
                                    "lifecycle_phase": ["监控审计"],
                                    "topic_domain": ["身份认证与访问控制"],
                                },
                                ensure_ascii=False,
                            ),
                        },
                    },
                ],
            },
        )

    tenant_pool = [
        *_sample_taxonomy_pool(),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="租户甲专属域"),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="租户乙专属域"),
    ]

    async def _run_cache_isolation() -> None:
        gw = ModelGatewayClient(
            base_url="http://llm-tag.internal",
            transport=httpx.MockTransport(_tenant_llm_handler),
        )
        try:
            headings = ["1. 适用范围", "2. 权限审计"]
            res_a = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="tenant-a",
                kb_id="kb-1",
                taxonomy_pool=tenant_pool,
                model_gateway=gw,
                cache=shared_cache,
            )
            assert res_a.cache_hit is False
            assert res_a.document_tags["org_domain"] == ["租户甲专属域"]

            # 相同 tenant_id + kb_id -> 命中缓存
            res_a_hit = await tag_document_with_llm_skeleton(
                title="安全规范修订版",
                headings=headings,
                tenant_id="tenant-a",
                kb_id="kb-1",
                taxonomy_pool=tenant_pool,
                model_gateway=gw,
                cache=shared_cache,
            )
            assert res_a_hit.cache_hit is True
            assert res_a_hit.document_tags["org_domain"] == ["租户甲专属域"]
            assert llm_call_idx == 1

            # 不同 tenant_id（相同 H1 骨架与相同标签池）-> 绝不命中 Tenant A 缓存，必须重新打标
            res_b = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="tenant-b",
                kb_id="kb-1",
                taxonomy_pool=tenant_pool,
                model_gateway=gw,
                cache=shared_cache,
            )
            assert res_b.cache_hit is False
            assert res_b.document_tags["org_domain"] == ["租户乙专属域"]
            assert llm_call_idx == 2
        finally:
            await gw.close()

    asyncio.run(_run_cache_isolation())

    # 2) 验证 tag_dom_by_h1_sections 过滤 INVISIBLE 与 NOTES 层节点，且空标签池产出空标签
    dom_with_hidden = UnifiedDOM(
        doc_title="混合层文档",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="n1",
                parent_id=None,
                kind="heading",
                title="1. 身份认证与访问控制",
                text="安全审计员核查双因素认证与信息安全策略。",
                level=1,
                layer=ContentLayer.BODY,
                page_no=1,
            ),
            DOMNode(
                node_id="n2",
                parent_id=None,
                kind="heading",
                title="隐藏批注财务内控章节",
                text="财务内控预算管理与费用报销审批。",
                level=1,
                layer=ContentLayer.INVISIBLE,
                page_no=1,
            ),
            DOMNode(
                node_id="n3",
                parent_id=None,
                kind="heading",
                title="演讲者备注法务合规",
                text="法务合规合同审查免责条款。",
                level=1,
                layer=ContentLayer.NOTES,
                page_no=1,
            ),
        ],
    )
    dom_empty_res = tag_dom_by_h1_sections(dom_with_hidden, taxonomy_pool=[])
    assert dom_empty_res.document_tags == {}
    assert dom_empty_res.tag_facets == []

    dom_tag_res = tag_dom_by_h1_sections(dom_with_hidden, taxonomy_pool=_sample_taxonomy_pool())
    assert len(dom_tag_res.sections) == 1
    assert "信息安全" in dom_tag_res.document_tags["org_domain"]
    assert "财务内控" not in dom_tag_res.document_tags["org_domain"]
    assert "法务合规" not in dom_tag_res.document_tags["org_domain"]

    # 3) 端到端入库：配置知识库受控标签池后，两章不同主题的 H1 切块各自仅携带所属 H1 章节标签，前言块回退文档级标签
    app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    hdrs = _headers("tenant-h1-scope", "kb-h1-scope")
    md_doc = (
        "本文档为企业平台通用操作手册导言。\n\n"
        "# 1. 身份认证与访问控制审计\n\n"
        "安全审计员在监控审计阶段核查双因素认证 MFA 与 RBAC 访问控制日志，确保信息安全合规。\n\n"
        "# 2. 备份恢复与灾备演练\n\n"
        "运维工程师在日常运维与运行维护阶段执行异地容灾备份恢复演练，保障运维管理连续性。\n"
    )
    pkg_yaml = "\n".join(
        [
            "version: 1",
            "tags:",
            "  - dimension: doc_type",
            "    canonical_name: 操作手册",
            "    match_hints: [操作手册]",
            "  - dimension: org_domain",
            "    canonical_name: 信息安全",
            "    match_hints: [信息安全, MFA, RBAC]",
            "  - dimension: org_domain",
            "    canonical_name: 运维管理",
            "    match_hints: [运维管理, 日常运维, 容灾, 备份恢复]",
            "  - dimension: audience",
            "    canonical_name: 安全审计员",
            "    match_hints: [安全审计员]",
            "  - dimension: audience",
            "    canonical_name: 运维工程师",
            "    match_hints: [运维工程师]",
        ],
    )
    with TestClient(app) as client:
        imp = client.post(
            "/v1/lexicon/packages/import",
            headers=hdrs,
            json={"format": "yaml", "content": pkg_yaml},
        )
        assert imp.status_code == 200, imp.text

        sub = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "企业平台操作手册",
                "content": md_doc,
                "mime_type": "text/markdown",
            },
        )
        assert sub.status_code == 200, sub.text
        doc_uid = sub.json()["data"]["doc_uid"]

        chunks_resp = client.get(f"/v1/documents/{doc_uid}/chunks?size=50", headers=hdrs)
        assert chunks_resp.status_code == 200
        records = chunks_resp.json()["data"]["records"]
        assert len(records) >= 3

        preamble_chunks = [c for c in records if "导言" in c["chunk_text"]]
        sec1_chunks = [c for c in records if "身份认证与访问控制审计" in c["heading_path"]]
        sec2_chunks = [c for c in records if "备份恢复与灾备演练" in c["heading_path"]]
        assert preamble_chunks
        assert sec1_chunks
        assert sec2_chunks

        # Section 1 切块仅含信息安全，不含运维管理
        for chunk in sec1_chunks:
            facets = chunk["tag_facets"]
            assert "org_domain:信息安全" in facets
            assert "audience:安全审计员" in facets
            assert "org_domain:运维管理" not in facets
            assert "audience:运维工程师" not in facets

        # Section 2 切块仅含运维管理，不含信息安全
        for chunk in sec2_chunks:
            facets = chunk["tag_facets"]
            assert "org_domain:运维管理" in facets
            assert "audience:运维工程师" in facets
            assert "org_domain:信息安全" not in facets
            assert "audience:安全审计员" not in facets

        # 前言未匹配 H1 章节，回退至文档级五维标签（聚合两章）
        preamble_facets = preamble_chunks[0]["tag_facets"]
        assert "org_domain:信息安全" in preamble_facets
        assert "org_domain:运维管理" in preamble_facets


def test_kb_llm_tagging_enabled_live_ingest_path_and_gateway_lifecycle(
    isolated_db: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 KB_LLM_TAGGING_ENABLED=True 在 KB_OFFLINE_STRICT=True 下触发实时 LLM 骨架打标并正确关闭自建网关。"""
    del isolated_db
    default_skeleton_tag_cache.clear()
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_llm_tag")
    llm_requests: list[dict[str, Any]] = []
    created_clients: list[ModelGatewayClient] = []

    fake_vs = InMemoryHybridVectorStore()

    def _llm_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if request.url.path.endswith("/embeddings"):
            raw_inputs = body.get("input", [])
            inputs = [raw_inputs] if isinstance(raw_inputs, str) else list(raw_inputs)
            return httpx.Response(
                200,
                json={
                    "data": [{"index": idx, "embedding": deterministic_unit_vector(str(text), dim=1024)} for idx, text in enumerate(inputs)],
                },
            )
        llm_requests.append(body)
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "doc_type": ["架构设计"],
                                    "org_domain": ["研发工程"],
                                    "audience": ["研发工程师"],
                                    "lifecycle_phase": ["设计评审"],
                                    "topic_domain": ["接口协议与集成"],
                                },
                                ensure_ascii=False,
                            ),
                        },
                    },
                ],
            },
        )

    orig_from_settings = ModelGatewayClient.from_settings

    def _patched_from_settings(cls: type[ModelGatewayClient], settings: Any, qos_governor: Any = None) -> ModelGatewayClient:
        client_obj = orig_from_settings(settings, qos_governor=qos_governor)
        client_obj._transport = httpx.MockTransport(_llm_handler)
        created_clients.append(client_obj)
        return client_obj

    monkeypatch.setattr(ModelGatewayClient, "from_settings", classmethod(_patched_from_settings))

    cfg_enabled = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        KB_LLM_TAGGING_ENABLED=True,
        MODEL_GATEWAY_BASE_URL="http://intranet-llm.internal",
        MODEL_LLM_TAGGING_NAME="qwen-tagging-test",
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        RUSTFS_LOCAL_DIR=str(tmp_path / "rustfs_llm_tag"),
    )

    llm_pkg_yaml = "\n".join(
        [
            "version: 1",
            "tags:",
            "  - dimension: doc_type",
            "    canonical_name: 架构设计",
            "  - dimension: org_domain",
            "    canonical_name: 研发工程",
            "  - dimension: audience",
            "    canonical_name: 研发工程师",
            "  - dimension: lifecycle_phase",
            "    canonical_name: 设计评审",
            "  - dimension: topic_domain",
            "    canonical_name: 接口协议与集成",
        ],
    )

    async def _run_ingest() -> None:
        # 1) Celery / 无显式 model_gateway 路径：配置知识库标签池后按 cfg 自建网关调用 LLM 并在 finally 关闭
        async with db_session.AsyncSessionLocal() as session:
            await import_lexicon_package(
                session,
                tenant_id="tenant-llm-live",
                kb_id="kb-llm-live",
                fmt="yaml",
                content=llm_pkg_yaml,
            )
            queued = await submit_with_test_worker(
                session,
                tenant_id="tenant-llm-live",
                kb_id="kb-llm-live",
                title="平台接口架构规范",
                content="# 第一章 网关接口协议\n说明内部服务间接口集成规范。",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=cfg_enabled,
                storage_client=storage,
            )
            res = await run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id="tenant-llm-live",
                kb_id="kb-llm-live",
                doc_uid=queued["doc_uid"],
                run_uid=queued["run_uid"],
                storage_client=storage,
                vector_store=fake_vs,
                settings=cfg_enabled,
            )
            assert res is not None
            assert res["status"] == "completed"
            assert len(llm_requests) == 1
            assert created_clients
            assert created_clients[-1]._client is None

            # 验证 LLM 骨架标签已正确传播至 H1 章节切块，tag_filters 可稳定命中
            filtered_ret = await execute_retrieval(
                session,
                tenant_id="tenant-llm-live",
                kb_id="kb-llm-live",
                query="网关接口协议集成规范",
                tag_filters=["org_domain:研发工程", "doc_type:架构设计"],
                vector_store=fake_vs,
                settings=cfg_enabled,
            )
            assert len(filtered_ret["evidences"]) >= 1
            assert filtered_ret["evidences"][0]["doc_uid"] == queued["doc_uid"]

        # 2) 默认 KB_LLM_TAGGING_ENABLED=False + KB_OFFLINE_STRICT=True 不触发任何 LLM 打标调用
        cfg_disabled = BaseConfig(
            ENV="test",
            KB_OFFLINE_STRICT=True,
            KB_LLM_TAGGING_ENABLED=False,
            MODEL_GATEWAY_BASE_URL="http://intranet-llm.internal",
            QDRANT_ENABLED=False,
            REDIS_ENABLED=False,
            RUSTFS_LOCAL_DIR=str(tmp_path / "rustfs_llm_tag"),
        )
        before_calls = len(llm_requests)
        async with db_session.AsyncSessionLocal() as session:
            res_off = await submit_with_test_worker(
                session,
                tenant_id="tenant-llm-off",
                kb_id="kb-llm-off",
                title="离线文档",
                content="# 第一章 离线章节\n不应调用 LLM 骨架打标。",
                mime_type="text/markdown",
                wait_timeout_ms=8000,
                settings=cfg_disabled,
                storage_client=storage,
            )
            assert res_off["active_version"] == 1
            assert len(llm_requests) == before_calls

    asyncio.run(_run_ingest())


def test_webhook_dns_fail_closed_pinned_ip_hmac_config_and_events_redaction(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 Webhook DNS Fail-Closed、混淆 IPv4 阻断、固定 IP 连接、WEBHOOK_HMAC_SECRET 配置签名及 /v1/events 递归脱敏。"""
    del isolated_db
    cfg = BaseConfig(
        ENV=Environment.TEST.value,
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
        WEBHOOK_HMAC_SECRET="cfg-global-hmac-secret-2026",
        RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
    )
    app = create_ingest_app(settings=cfg)

    with TestClient(app) as client:

        async def _run_security_cases() -> None:
            loop = asyncio.get_running_loop()
            orig_getaddrinfo = loop.getaddrinfo

            async def _dns_router(host: Any, port: Any, *args: Any, **kwargs: Any) -> list[Any]:
                host_str = str(host)
                if host_str == "unresolvable.invalid":
                    raise socket.gaierror(-2, "Name or service not known")
                if host_str == "rebind.example.com":
                    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 443)))]
                return await orig_getaddrinfo(host, port, *args, **kwargs)

            monkeypatch.setattr(loop, "getaddrinfo", _dns_router)

            # Case A: DNS 解析抛出 OSError -> 即使传入了 http_client 也必须 Fail-Closed 拦截并死信，零 HTTP 请求
            http_called = 0

            def _never_called(_req: httpx.Request) -> httpx.Response:
                nonlocal http_called
                http_called += 1
                return httpx.Response(200)

            async with db_session.AsyncSessionLocal() as db:
                ev_dns = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-sec-wh",
                    kb_id="kb-sec-wh",
                    doc_uid=generate_uuid7(),
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-dns-fail", generate_uuid7()),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "https://unresolvable.invalid/hook"},
                    target_mask=1,
                )
                async with httpx.AsyncClient(transport=httpx.MockTransport(_never_called)) as mock_client:
                    res_dns = await dispatch_single_outbox_event(
                        db,
                        ev_dns,
                        settings=cfg,
                        http_client=mock_client,
                    )
                assert http_called == 0
                assert res_dns["acked"] is False
                assert res_dns["dead_lettered"] is True
                assert res_dns["status"] == OUTBOX_STATUS_FAILED

            # Case B: 整数 IPv4 字面量 http://2852039166/ (169.254.169.254) -> 直接拦截并死信
            async with db_session.AsyncSessionLocal() as db:
                ev_int_ip = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-sec-wh",
                    kb_id="kb-sec-wh",
                    doc_uid=generate_uuid7(),
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-int-ip", generate_uuid7()),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "http://2852039166/latest/meta-data"},
                    target_mask=1,
                )
                async with httpx.AsyncClient(transport=httpx.MockTransport(_never_called)) as mock_client:
                    res_int = await dispatch_single_outbox_event(
                        db,
                        ev_int_ip,
                        settings=cfg,
                        http_client=mock_client,
                    )
                assert http_called == 0
                assert res_int["dead_lettered"] is True
                assert res_int["status"] == OUTBOX_STATUS_FAILED

            # Case C: http_client=None 时禁用 trust_env/redirects，固定已校验 IP 发起连接，携带 Host 头、sni_hostname 及 WEBHOOK_HMAC_SECRET 签名
            captured_client_kwargs: dict[str, Any] = {}
            captured_requests: list[httpx.Request] = []
            orig_async_client = httpx.AsyncClient

            class _InspectingAsyncClient(orig_async_client):
                def __init__(self, *args: Any, **kwargs: Any) -> None:
                    captured_client_kwargs.update(kwargs)
                    kwargs["transport"] = httpx.MockTransport(self._handle)
                    super().__init__(*args, **kwargs)

                @staticmethod
                def _handle(request: httpx.Request) -> httpx.Response:
                    captured_requests.append(request)
                    return httpx.Response(200, json={"ok": True})

            from app.services.publication import delivery as outbox_mod

            monkeypatch.setattr(outbox_mod.httpx, "AsyncClient", _InspectingAsyncClient)

            async with db_session.AsyncSessionLocal() as db:
                ev_pinned = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-sec-wh",
                    kb_id="kb-sec-wh",
                    doc_uid=generate_uuid7(),
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-pinned", generate_uuid7()),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={
                        "webhook_url": "https://rebind.example.com/v1/hook",
                        "webhook_secret": "top-secret-inline-key",
                        "nested": {
                            "Authorization": "Bearer super-secret-jwt",
                            "api_key": "sk-live-secret-999",
                            "password": "db-password-123",
                            "token": "tok-abc-xyz",
                            "secret": "nested-secret-val",
                            "safe_field": "visible-ok",
                        },
                    },
                    target_mask=1,
                )
                # 仅测试 cfg.WEBHOOK_HMAC_SECRET 默认兜底签名（另一条不带 payload secret 的事件）
                ev_cfg_sig = await enqueue_outbox_event(
                    db,
                    tenant_id="tenant-sec-wh",
                    kb_id="kb-sec-wh",
                    doc_uid=generate_uuid7(),
                    doc_version=1,
                    build_uid=generate_uuid7(),
                    dedup_key=deterministic_uuid5("wh-cfg-sig", generate_uuid7()),
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    payload={"webhook_url": "https://rebind.example.com/v1/cfg-sig"},
                    target_mask=1,
                )
                res_cfg_sig = await dispatch_single_outbox_event(
                    db,
                    ev_cfg_sig,
                    settings=cfg,
                    http_client=None,
                )
                assert res_cfg_sig["acked"] is True
                assert captured_client_kwargs.get("trust_env") is False
                assert captured_client_kwargs.get("follow_redirects") is False
                assert len(captured_requests) == 1
                pinned_req = captured_requests[0]
                assert str(pinned_req.url) == "https://93.184.216.34/v1/cfg-sig"
                assert pinned_req.headers.get("host") == "rebind.example.com"
                assert pinned_req.extensions.get("sni_hostname") == "rebind.example.com"
                expected_cfg_sig = compute_webhook_signature(pinned_req.content, "cfg-global-hmac-secret-2026")
                assert pinned_req.headers.get(WEBHOOK_SIGNATURE_HEADER) == expected_cfg_sig
                _ = ev_pinned

        asyncio.run(_run_security_cases())

        # Case D: GET /v1/events 递归脱敏敏感键，绝不泄露明文密钥
        events_resp = client.get("/v1/events", headers=_headers("tenant-sec-wh", "kb-sec-wh"))
        assert events_resp.status_code == 200, events_resp.text
        raw_text = events_resp.text
        for leaked in (
            "top-secret-inline-key",
            "Bearer super-secret-jwt",
            "sk-live-secret-999",
            "db-password-123",
            "tok-abc-xyz",
            "nested-secret-val",
        ):
            assert leaked not in raw_text

        events_list = events_resp.json()["data"]["events"]
        redacted_event = next(ev for ev in events_list if "nested" in ev["payload"])
        assert redacted_event["payload"]["webhook_secret"] == "***REDACTED***"
        assert redacted_event["payload"]["nested"]["Authorization"] == "***REDACTED***"
        assert redacted_event["payload"]["nested"]["api_key"] == "***REDACTED***"
        assert redacted_event["payload"]["nested"]["password"] == "***REDACTED***"
        assert redacted_event["payload"]["nested"]["token"] == "***REDACTED***"
        assert redacted_event["payload"]["nested"]["secret"] == "***REDACTED***"
        assert redacted_event["payload"]["nested"]["safe_field"] == "visible-ok"
