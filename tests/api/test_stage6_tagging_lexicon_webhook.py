# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:50:00
# @Author  : yangyuexiong
# @File    : test_stage6_tagging_lexicon_webhook.py
"""PR #6 Slice 2 端到端测试：五维 H1/LLM 骨架打标、语料词库冷启动与 IK ETag/304、DB 同义词检索扩展及 Webhook 真实投递。"""

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import Environment, OutboxEventType, QoSPriority
from app.db import session as db_session
from app.documents.tagging import (
    FIVE_TAG_DIMENSIONS,
    H1SectionInput,
    InMemorySkeletonTagCache,
    build_skeleton_prompt,
    compute_skeleton_template_hash,
    estimate_token_count,
    tag_document_with_llm_skeleton,
    tag_h1_sections,
)
from app.integrations.model_gateway import ModelGatewayClient
from app.main import create_app
from app.services.lexicon_service import upsert_kb_synonym
from app.services.outbox_service import (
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
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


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
        OPENSEARCH_ENABLED=False,
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
    )


def test_five_dimension_h1_rule_tagging_is_section_scoped_and_domain_agnostic() -> None:
    """验证五维 H1 章节级规则打标严格按章节隔离且覆盖全部 5 个通用企业维度。"""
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

    report = tag_h1_sections(
        title="企业平台操作手册",
        sections=sections,
    )

    assert tuple(report.document_tags.keys()) == FIVE_TAG_DIMENSIONS
    assert "操作手册" in report.document_tags["doc_type"]
    assert len(report.sections) == 2

    sec1, sec2 = report.sections
    assert set(sec1.tags.keys()) == set(FIVE_TAG_DIMENSIONS)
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

    prompt = build_skeleton_prompt(
        title=huge_title,
        headings=huge_headings,
        sample_excerpt=huge_excerpt,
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
            # 1) 首次调用命中 LLM（P2_BULK），Prompt < 900 Token，并写入模板哈希缓存。
            res_first = await tag_document_with_llm_skeleton(
                title="2025版平台安全管理制度",
                headings=h1_doc_a,
                sample_excerpt="安全审计员定期检查 RBAC 权限与双因素认证记录。",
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
                model_gateway=gateway,
                cache=cache,
            )
            assert res_cached.source == "llm_skeleton_cache"
            assert res_cached.cache_hit is True
            assert res_cached.template_hash == res_first.template_hash
            assert res_cached.document_tags == res_first.document_tags
            assert len(recorded_calls) == 1

            # 3) 网关未配置时干净回退至规则打标。
            res_offline = await tag_document_with_llm_skeleton(
                title="备份与容灾操作手册",
                headings=["1. 容灾恢复步骤"],
                sample_excerpt="运维工程师按步骤执行备份恢复演练。",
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

        # 4) 网关异常（HTTP 503）时优雅降级至五维规则打标。
        failing_gw = ModelGatewayClient(
            base_url="http://model-gateway.internal",
            transport=httpx.MockTransport(lambda _req: httpx.Response(503, json={"error": "overloaded"})),
        )
        try:
            res_err = await tag_document_with_llm_skeleton(
                title="数据治理合规审计报告",
                headings=["1. 隐私保护抽检"],
                sample_excerpt="安全审计员对数据脱敏与隐私保护执行合规审计。",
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
    app = create_app(settings=settings)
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
            "/v1/documents",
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

        # 4) GET /v1/lexicon/ik-ext-dict 返回 200 + text/plain + ETag + Last-Modified
        dict_resp = client.get("/v1/lexicon/ik-ext-dict", headers=hdrs)
        assert dict_resp.status_code == 200
        assert dict_resp.headers["content-type"].startswith("text/plain")
        etag = dict_resp.headers.get("etag")
        last_modified = dict_resp.headers.get("last-modified")
        assert etag is not None
        assert etag.startswith('"')
        assert etag.endswith('"')
        assert last_modified is not None
        assert len(last_modified) > 10
        lines = [line.strip() for line in dict_resp.text.splitlines() if line.strip()]
        assert "双因素认证" in lines
        assert "MFA" in lines
        assert "服务等级协议" in lines
        assert "SLA" in lines

        # 5) 携带匹配 If-None-Match 再次请求 -> 返回 304 Not Modified 且空响应体
        not_mod = client.get(
            "/v1/lexicon/ik-ext-dict",
            headers={**hdrs, "If-None-Match": etag},
        )
        assert not_mod.status_code == 304
        assert not_mod.content == b""
        assert not_mod.headers.get("etag") == etag

        # 6) 查询同义词列表接口
        syn_resp = client.get("/v1/lexicon/synonyms", headers=hdrs)
        assert syn_resp.status_code == 200
        syn_data = syn_resp.json()["data"]
        assert syn_data["total"] >= 2
        assert "MFA" in syn_data["synonyms"].get("双因素认证", [])
        assert "双因素认证" in syn_data["synonyms"].get("MFA", [])

        # 7) 额外写入一条仅存在于数据库的同义词（原文只有“量子密钥托管”，从未出现“QKM-ALIAS”）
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

        # 更新词库后 ETag 必须变化，旧 ETag 应返回 200 新词典
        dict_after = client.get(
            "/v1/lexicon/ik-ext-dict",
            headers={**hdrs, "If-None-Match": etag},
        )
        assert dict_after.status_code == 200
        assert dict_after.headers.get("etag") != etag
        assert "QKM-ALIAS" in dict_after.text

        # 8) POST /v1/retrieve 使用仅存于 DB 同义词表的别名“QKM-ALIAS”检索 -> 成功召回含“量子密钥托管”的证据！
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


def test_outbox_webhook_notify_real_http_hmac_ssrf_and_retry_vs_dead_letter(isolated_db: Path) -> None:
    """验证 WEBHOOK_NOTIFY 真实 POST、HMAC 验签、SSRF 阻断、400 立即死信及 503 重试语义。"""
    del isolated_db
    settings = _make_settings()
    prod_settings = _make_settings(env=Environment.PRODUCTION.value)
    app = create_app(settings=settings)

    # 先直接验证 validate_webhook_url 对各类 SSRF/非法协议的拦截能力
    for blocked in (
        "http://169.254.169.254/latest/meta-data",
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

    # 在 test 环境显式允许私网测试地址，但在 production 环境即便传 allow_private_urls=True 依然拒绝
    assert validate_webhook_url("http://127.0.0.1:9999/cb", env_name=Environment.TEST.value, allow_private_urls=True) == "http://127.0.0.1:9999/cb"
    with pytest.raises(WebhookSSRFError):
        validate_webhook_url("http://127.0.0.1:9999/cb", env_name=Environment.STAGING.value, allow_private_urls=True)

    with TestClient(app):

        async def _run_webhook_cases() -> None:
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
