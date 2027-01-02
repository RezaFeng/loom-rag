# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:38:00
# @Author  : yangyuexiong
# @File    : test_stage3_rag_closed_loop.py
"""验证 Stage-3 全链路闭环 API：入库蓝绿切换、血缘墓碑防复活、草案豁免、策略驱动修订置顶级联、预检与管理端。"""

import base64
from copy import deepcopy
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.pipelines.templates import DEFAULT_HYBRID_RETRIEVE_PIPELINE, DEFAULT_RELEASE_DEFINITION
from tests.fixtures.pdf_builders import build_text_and_scan_pdf
from tests.ingest_support import create_ingest_app


def _headers(
    *,
    tenant_id: str = "tenant-e2e",
    kb_id: str = "kb-enterprise",
    authorized_kb_ids: str | None = None,
    allow_historical: bool = False,
) -> dict[str, str]:
    """构造带多租户与历史权限头的测试请求头。"""
    result: dict[str, str] = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        result["X-Authorized-KB-IDs"] = authorized_kb_ids
    if allow_historical:
        result["X-Allow-Historical"] = "true"
    return result


def test_document_closed_loop_blue_green_and_delete(isolated_db: Path) -> None:
    """验证文档 v1 入库、DOM/切块/事件/追踪检索、v2 蓝绿覆盖无旧尾块及删除清零闭环。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test"))
    hdrs = _headers()

    with TestClient(app) as client:
        # 1. 提交 v1 文档
        v1_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "企业数据备份与恢复规范",
                "client_doc_id": "doc-backup-sop",
                "mime_type": "text/markdown",
                "content": "# 企业数据备份与恢复规范\n## 1.1 备份周期\n关键数据库每日凌晨执行全量备份，旧版保留周期为七天独有词条ALPHA99。",
                "caller_tags": [
                    "org_domain:信息安全",
                ],
            },
        )
        assert v1_resp.status_code == 200
        v1_data = v1_resp.json()["data"]
        doc_uid = v1_data["doc_uid"]
        run_uid = v1_data["run_uid"]
        assert v1_data["doc_version"] == 1
        assert v1_data["active_version"] == 1
        assert v1_data["chunk_count"] >= 1

        # 2. 检查运行记录、文档详情、DOM、切块与增量事件
        run_resp = client.get(f"/v1/runs/{run_uid}", headers=hdrs)
        assert run_resp.status_code == 200
        assert run_resp.json()["data"]["run_status"] == "SUCCEEDED"

        detail_resp = client.get(f"/v1/documents/{doc_uid}", headers=hdrs)
        assert detail_resp.status_code == 200
        assert detail_resp.json()["data"]["active_version"] == 1

        dom_resp = client.get(f"/v1/documents/{doc_uid}/dom", headers=hdrs)
        assert dom_resp.status_code == 200
        assert len(dom_resp.json()["data"]["tree"]["root_nodes"]) >= 1

        chunks_resp = client.get(f"/v1/documents/{doc_uid}/chunks?page=1&size=10", headers=hdrs)
        assert chunks_resp.status_code == 200
        assert chunks_resp.json()["data"]["total"] >= 1

        events_resp = client.get("/v1/events?after_seq=0", headers=hdrs)
        assert events_resp.status_code == 200
        events = events_resp.json()["data"]["events"]
        assert any(ev["doc_uid"] == doc_uid and ev["event_type"] in {"UPSERT_INDEX", "PUBLISH_BUILD", "DISPATCH_INGEST"} for ev in events)

        # 3. 检索 v1 并验证双层引用与 debug_trace
        ret_v1 = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "关键数据库全量备份 ALPHA99",
                "debug_trace": True,
            },
        )
        assert ret_v1.status_code == 200
        ret_v1_data = ret_v1.json()["data"]
        assert len(ret_v1_data["evidences"]) >= 1
        assert ret_v1_data["evidences"][0]["content"].startswith("[ref:c1]")
        assert len(ret_v1_data["_meta"]["citations"]) >= 1
        assert ret_v1_data["_meta"]["citations"][0]["doc_uid"] == doc_uid
        assert len(ret_v1_data["trace"]["stages"]) >= 5

        # 4. 同 client_doc_id 重传 v2 执行蓝绿切换，验证旧尾块彻底清零
        v2_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "企业数据备份与恢复规范",
                "client_doc_id": "doc-backup-sop",
                "mime_type": "text/markdown",
                "content": "# 企业数据备份与恢复规范\n## 1.1 备份周期\n新版要求采用双活异地实时同步，保留周期升级为三十天独有词条BETA88。",
            },
        )
        assert v2_resp.status_code == 200
        assert v2_resp.json()["data"]["doc_version"] == 2
        assert v2_resp.json()["data"]["active_version"] == 2

        old_query_lex = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ALPHA99",
                "profile": "lexical-fast",
            },
        )
        assert old_query_lex.status_code == 200
        assert old_query_lex.json()["data"]["evidences"] == []

        old_query_hybrid = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ALPHA99",
            },
        )
        assert old_query_hybrid.status_code == 200
        hybrid_old_data = old_query_hybrid.json()["data"]
        assert all(c["doc_version"] != 1 for c in hybrid_old_data["_meta"]["citations"])
        assert all("ALPHA99" not in ev["content"] for ev in hybrid_old_data["evidences"])

        new_query = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "BETA88 双活异地实时同步",
            },
        )
        assert new_query.status_code == 200
        assert len(new_query.json()["data"]["evidences"]) == 1
        assert new_query.json()["data"]["_meta"]["citations"][0]["doc_version"] == 2

        # 5. 删除文档并验证检索清零
        del_resp = client.delete(f"/v1/documents/{doc_uid}", headers=hdrs)
        assert del_resp.status_code == 200
        assert del_resp.json()["data"]["lifecycle_status"] == "DELETED"

        after_del = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "BETA88",
            },
        )
        assert after_del.status_code == 200
        assert after_del.json()["data"]["evidences"] == []


def test_tombstone_draft_exemption_and_amends_policy_cascade(isolated_db: Path) -> None:
    """验证乱序入库墓碑防复活、草案豁免、策略驱动 AMENDS 置顶开关及新版替代级联失效。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test"))
    hdrs = _headers(kb_id="kb-lineage")

    with TestClient(app) as client:
        # 1. 乱序入库：先上传 2025 版（声明代替 2018 版），再上传迟到的 2018 版
        resp_2025 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2025 信息安全管理体系要求",
                "mime_type": "text/markdown",
                "content": "# ISO/IEC 27001-2025\n本规范代替 ISO/IEC 27001-2018。\n## 4.2 访问控制\n所有核心接口必须启用双向认证与最小权限策略。",
            },
        )
        assert resp_2025.status_code == 200
        uid_2025 = resp_2025.json()["data"]["doc_uid"]
        assert resp_2025.json()["data"]["lifecycle_status"] == "ACTIVE"

        resp_2018 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2018 信息安全管理体系要求",
                "mime_type": "text/markdown",
                "content": "# ISO/IEC 27001-2018\n旧版规则包含历史专用口令词条OLDTOKEN2018。",
            },
        )
        assert resp_2018.status_code == 200
        uid_2018 = resp_2018.json()["data"]["doc_uid"]
        assert resp_2018.json()["data"]["lifecycle_status"] == "ABOLISHED"

        # 默认隐藏已废止文档：独有词条 OLDTOKEN 在词法快路径下必须空结果，OLDTOKEN2018 双模式均不得返回已废止 uid_2018
        hidden_ret_exclusive = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "OLDTOKEN",
                "profile": "lexical-fast",
            },
        )
        assert hidden_ret_exclusive.status_code == 200
        assert hidden_ret_exclusive.json()["data"]["evidences"] == []

        for retrieve_body in (
            {"query": "OLDTOKEN2018", "profile": "lexical-fast"},
            {"query": "OLDTOKEN2018"},
        ):
            hidden_ret = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json=retrieve_body,
            )
            assert hidden_ret.status_code == 200
            hidden_data = hidden_ret.json()["data"]
            assert all(c["doc_uid"] != uid_2018 for c in hidden_data["_meta"]["citations"])
            assert all("OLDTOKEN2018" not in ev["content"] for ev in hidden_data["evidences"])

        # 未携带 X-Allow-Historical: true 时请求 include_abolished=True 返回 403
        forbidden_hist = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "OLDTOKEN2018",
                "include_abolished": True,
            },
        )
        assert forbidden_hist.status_code == 403
        assert forbidden_hist.json()["code"] == 40302

        # 携带 X-Allow-Historical: true + include_abolished=True 可见历史废止文档
        allowed_hist = client.post(
            "/v1/retrieve",
            headers=_headers(kb_id="kb-lineage", allow_historical=True),
            json={
                "query": "OLDTOKEN2018",
                "include_abolished": True,
            },
        )
        assert allowed_hist.status_code == 200
        assert any(c["doc_uid"] == uid_2018 for c in allowed_hist.json()["data"]["_meta"]["citations"])

        # 2. 草案豁免：上传 2026 征求意见稿声称拟代替 2025 版，2025 版必须保持 ACTIVE
        draft_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2026（征求意见稿）",
                "mime_type": "text/markdown",
                "content": "# ISO/IEC 27001-2026（征求意见稿）\n本草案拟代替 ISO/IEC 27001-2025，尚在征求意见阶段。",
            },
        )
        assert draft_resp.status_code == 200
        detail_2025 = client.get(f"/v1/documents/{uid_2025}", headers=hdrs)
        assert detail_2025.status_code == 200
        assert detail_2025.json()["data"]["lifecycle_status"] == "ACTIVE"

        # 3. 上传针对 2025 版的局部修订单（AMENDS），验证默认策略强制置顶 index 0
        amend_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-SEC-099-2025 局部修订通知",
                "mime_type": "text/markdown",
                "content": "# 局部修订通知\n本修订单修订 ISO/IEC 27001-2025 第4.2条：特权账号必须启用硬件密钥二次认证。",
            },
        )
        assert amend_resp.status_code == 200
        uid_amend = amend_resp.json()["data"]["doc_uid"]

        ret_with_amends = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ISO/IEC 27001-2025 双向认证最小权限",
                "debug_trace": True,
            },
        )
        assert ret_with_amends.status_code == 200
        evidences_on = ret_with_amends.json()["data"]["evidences"]
        assert len(evidences_on) >= 1
        assert evidences_on[0]["doc_uid"] == uid_amend
        assert evidences_on[0]["is_amendment"] is True

        # 4. 发布自定义 Release 关闭 amends-co-recall@1 策略，验证修订置顶被关闭
        no_amends_def = deepcopy(DEFAULT_RELEASE_DEFINITION)
        no_amends_def["policies"] = [
            "current-version@1",
            "source-required@1",
        ]
        pub_resp = client.post(
            "/v1/admin/kbs/kb-lineage/releases",
            headers=hdrs,
            json={
                "release_code": "custom-no-amends@1",
                "definition": no_amends_def,
                "expected_revision": 1,
                "creator": "integrator",
            },
        )
        assert pub_resp.status_code == 200
        assert pub_resp.json()["data"]["active_release_code"] == "custom-no-amends@1"

        ret_without_amends = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ISO/IEC 27001-2025 双向认证最小权限",
                "debug_trace": True,
            },
        )
        assert ret_without_amends.status_code == 200
        ret_off_data = ret_without_amends.json()["data"]
        assert all(ev["is_amendment"] is False for ev in ret_off_data["evidences"])
        amends_stage = next(s for s in ret_off_data["trace"]["stages"] if s["op"] == "policy.amends_co_recall@1.0.0")
        assert amends_stage["node_id"] == "amended"
        assert amends_stage["detail"].get("amendment_count", 0) == 0

        # 5. 上传正式 2027 版代替 2025 版，验证 2025 废止且其 AMENDS 修订单级联 SUPERSEDED_CASCADE
        resp_2027 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2027 信息安全管理体系要求",
                "mime_type": "text/markdown",
                "content": "# ISO/IEC 27001-2027\n本规范正式代替 ISO/IEC 27001-2025。\n## 4.2 零信任访问控制\n全面推行零信任架构。",
            },
        )
        assert resp_2027.status_code == 200
        assert client.get(f"/v1/documents/{uid_2025}", headers=hdrs).json()["data"]["lifecycle_status"] == "ABOLISHED"
        assert client.get(f"/v1/documents/{uid_amend}", headers=hdrs).json()["data"]["lifecycle_status"] == "SUPERSEDED_CASCADE"


def test_precheck_mixed_pdf_isolation_mcp_and_admin_endpoints(isolated_db: Path) -> None:
    """验证上传预检（纯图/混合 PDF）、多租户授权隔离、MCP 协议与全部 /v1/admin 接口。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", VISION_LOCAL_OCR_ENABLED=False))
    hdrs = _headers(kb_id="kb-ops")

    with TestClient(app) as client:
        # 1. 纯图片无视觉提供方 -> 422 ERR_NO_VISION_PROVIDER
        img_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "扫描示意图.png",
                "mime_type": "image/png",
                "content": "fake-png-payload",
            },
        )
        assert img_resp.status_code == 422
        assert img_resp.json()["code"] == 42201

        # 2. 混合 PDF（数字页 + 扫描页）：strict 模式 422，allow_partial 模式 200 且含 NodeVisionSkip 告警
        mixed_pdf_b64 = base64.b64encode(
            build_text_and_scan_pdf([("Digital Operations Manual Section 1",), None]),
        ).decode("ascii")
        strict_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "混合运维手册.pdf",
                "mime_type": "application/pdf",
                "content_base64": mixed_pdf_b64,
                "vision_policy": "strict",
            },
        )
        assert strict_resp.status_code == 422
        assert strict_resp.json()["code"] == 42205

        partial_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "混合运维手册.pdf",
                "mime_type": "application/pdf",
                "content_base64": mixed_pdf_b64,
                "vision_policy": "allow_partial",
            },
        )
        assert partial_resp.status_code == 200
        partial_data = partial_resp.json()["data"]
        assert partial_data["ingest_status"] == "COMPLETED_WITH_DEGRADATION"
        assert any(w["code"] == "VISION_SKIP_PAGE" for w in partial_data["warnings"])

        # 3. 多租户隔离与 X-Authorized-KB-IDs 403 校验
        other_tenant_ret = client.post(
            "/v1/retrieve",
            headers=_headers(tenant_id="tenant-other", kb_id="kb-ops"),
            json={
                "query": "Digital Operations Manual",
            },
        )
        assert other_tenant_ret.status_code == 200
        assert other_tenant_ret.json()["data"]["evidences"] == []

        unauth_kb_ret = client.post(
            "/v1/retrieve",
            headers=_headers(kb_id="kb-ops", authorized_kb_ids="kb-hr,kb-finance"),
            json={
                "query": "Digital Operations Manual",
            },
        )
        assert unauth_kb_ret.status_code == 403
        assert unauth_kb_ret.json()["code"] == 40301

        # 4. REST 多库交集放行与 MCP kb_search 跨库隔离
        rest_ok = client.post(
            "/v1/retrieve",
            headers=_headers(kb_id="kb-ops", authorized_kb_ids="kb-ops,kb-hr"),
            json={"query": "Digital Operations Manual", "top_k": 5},
        )
        assert rest_ok.status_code == 200
        rest_evidences = rest_ok.json()["data"]["evidences"]
        assert len(rest_evidences) >= 1
        assert rest_evidences[0]["doc_uid"] == partial_data["doc_uid"]

        mcp_ok = client.post(
            "/mcp",
            headers=_headers(kb_id="kb-ops", authorized_kb_ids="kb-ops,kb-hr"),
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "kb_search",
                    "arguments": {"query": "Digital Operations Manual", "kb_ids": ["kb-ops"], "top_k": 5},
                },
            },
        )
        assert mcp_ok.status_code == 200
        mcp_hits = mcp_ok.json()["result"]["structuredContent"]["hits"]
        assert len(mcp_hits) >= 1
        assert mcp_hits[0]["doc_uid"] == partial_data["doc_uid"]

        mcp_forbidden = client.post(
            "/mcp",
            headers=_headers(kb_id="kb-hr", authorized_kb_ids="kb-hr"),
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "kb_search",
                    "arguments": {"query": "Digital Operations Manual", "kb_ids": ["kb-ops"], "top_k": 5},
                },
            },
        )
        assert mcp_forbidden.status_code == 200
        mcp_forbidden_body = mcp_forbidden.json()
        assert mcp_forbidden_body.get("error") is not None or mcp_forbidden_body.get("result", {}).get("isError") is True

        # 5. 管理与诊断端点：operators / releases/validate / qos/metrics / tags/pool
        ops_resp = client.get("/v1/admin/operators", headers=hdrs)
        assert ops_resp.status_code == 200
        op_ids = {item["op_id"] for item in ops_resp.json()["data"]}
        assert "recall.bm25@1.0.0" in op_ids
        assert "index.write@1.0.0" in op_ids

        validate_resp = client.post(
            "/v1/admin/releases/validate",
            headers=hdrs,
            json={
                "definition": DEFAULT_HYBRID_RETRIEVE_PIPELINE,
            },
        )
        assert validate_resp.status_code == 200
        assert validate_resp.json()["data"]["valid"] is True
        assert validate_resp.json()["data"]["node_count"] == len(DEFAULT_HYBRID_RETRIEVE_PIPELINE["nodes"])

        qos_resp = client.get("/v1/admin/qos/metrics", headers=hdrs)
        assert qos_resp.status_code == 200
        assert isinstance(qos_resp.json()["data"], dict)

        tags_resp = client.get("/v1/admin/tags/pool", headers=hdrs)
        assert tags_resp.status_code == 200
        pool_data: dict[str, Any] = tags_resp.json()["data"]
        assert "tags" in pool_data
        assert "tombstones" in pool_data
