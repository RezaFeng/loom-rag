# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:46:00
# @Author  : yangyuexiong
# @File    : test_health_and_console.py
"""验证健康检查、离线文档、脱敏日志、多租户授权交集与 /console/ 作用域 SPA 回退。"""

import io
import json
import time
from pathlib import Path

from fastapi import Depends
from fastapi.testclient import TestClient
from loguru import logger
from pydantic import BaseModel, Field

from app.api.deps import TenantScope, compute_gateway_hmac_signature, get_tenant_scope
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode
from app.core.response import api_response
from app.main import create_app


def test_health_openapi_and_trace_headers(isolated_db: Path) -> None:
    """验证根路径、/v1/health 组件摘要、OpenAPI 注册及 X-Request-ID/X-Trace-ID 透传。"""
    del isolated_db
    app = create_app(BaseConfig(ENV="test", DOCS_ENABLE=True))
    with TestClient(app) as client:
        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert root_resp.json()["code"] == 200
        assert root_resp.json()["data"]["status"] == "ok"
        assert "X-Request-ID" in root_resp.headers
        assert "X-Trace-ID" in root_resp.headers

        health_resp = client.get(
            "/v1/health",
            headers={
                "X-Request-ID": "req-health-001",
                "X-Trace-ID": "trace-health-001",
            },
        )
        assert health_resp.status_code == 200
        assert health_resp.headers["X-Request-ID"] == "req-health-001"
        assert health_resp.headers["X-Trace-ID"] == "trace-health-001"
        body = health_resp.json()
        assert body["code"] == 200
        assert body["data"]["status"] == "ok"
        assert body["data"]["app_name"] == "loom-rag"
        assert body["data"]["env"] == "test"
        components = body["data"]["components"]
        assert components["database"]["enabled"] is True
        assert components["executor"]["enabled"] is True
        assert components["redis"]["enabled"] is False
        assert components["opensearch"]["enabled"] is False
        assert components["rustfs"]["enabled"] is False

        schema_resp = client.get("/openapi.json")
        assert schema_resp.status_code == 200
        assert "/v1/health" in schema_resp.json()["paths"]


def test_disable_openapi_and_strict_offline_docs(isolated_db: Path) -> None:
    """验证关闭 OpenAPI 与严格离线模式下禁止外链 Swagger CDN。"""
    del isolated_db
    disabled_app = create_app(BaseConfig(ENV="test", DOCS_ENABLE=False))
    with TestClient(disabled_app) as client:
        assert client.get("/openapi.json").status_code == 404
        assert client.get("/v1/health").status_code == 200

    strict_app = create_app(BaseConfig(ENV="test", DOCS_ENABLE=True, KB_OFFLINE_STRICT=True))
    with TestClient(strict_app) as client:
        docs_resp = client.get("/docs")
        assert docs_resp.status_code == 503
        assert docs_resp.json()["code"] == 50301


def test_exception_handlers_and_log_redaction(isolated_db: Path) -> None:
    """验证业务异常、参数校验异常，以及请求头/查询/请求体/预签名 URL 的日志脱敏。"""
    del isolated_db

    class _EchoIn(BaseModel):
        """用于测试脱敏与校验的临时请求模型。"""

        username: str = Field(min_length=1, max_length=64, description="用户名", examples=["admin"])
        password: str = Field(min_length=1, max_length=64, description="密码", examples=["secret"])
        download_url: str = Field(min_length=1, max_length=512, description="下载链接", examples=["https://s3.local/a"])

    app = create_app(BaseConfig(ENV="test", DEBUG=True))

    @app.post("/v1/test-echo", summary="测试脱敏回显")
    async def _echo(payload: _EchoIn) -> dict[str, str]:
        """返回测试回显数据。"""
        return api_response(
            data={
                "username": payload.username,
            },
        )

    @app.get("/v1/test-boom", summary="测试业务异常")
    async def _boom() -> None:
        """抛出自定义业务异常以验证全局处理器。"""
        raise CustomException(status_code=409, detail="版本冲突测试", custom_code=40901)

    presigned_url = (
        "https://rustfs.local/kb-raw/aa/bb/file.pdf?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=cred-secret-val&X-Amz-Signature=sig-secret-val"
    )
    log_stream = io.StringIO()
    sink_id = logger.add(log_stream, format="{message}")
    try:
        with TestClient(app) as client:
            boom_resp = client.get("/v1/test-boom")
            assert boom_resp.status_code == 409
            assert boom_resp.json()["code"] == 40901
            assert boom_resp.json()["message"] == "版本冲突测试"

            invalid_resp = client.post(
                "/v1/test-echo",
                json={
                    "username": "",
                },
            )
            assert invalid_resp.status_code == 400
            assert invalid_resp.json()["code"] == 400

            echo_resp = client.post(
                "/v1/test-echo?api_key=query-secret-value&X-Amz-Signature=query-sig-secret",
                headers={
                    "Authorization": "Bearer header-secret-value",
                    "X-API-Key": "apikey-header-secret",
                },
                json={
                    "username": "tester",
                    "password": "body-secret-value",
                    "download_url": presigned_url,
                },
            )
            assert echo_resp.status_code == 200
    finally:
        logger.remove(sink_id)

    output = log_stream.getvalue()
    assert "***" in output
    assert "header-secret-value" not in output
    assert "apikey-header-secret" not in output
    assert "query-secret-value" not in output
    assert "query-sig-secret" not in output
    assert "body-secret-value" not in output
    assert "cred-secret-val" not in output
    assert "sig-secret-val" not in output


def test_tenant_scope_authorized_kb_intersection(isolated_db: Path) -> None:
    """验证 TenantScope 授权知识库交集计算、不相交返回 403 与超长请求头拒绝。"""
    del isolated_db
    app = create_app(BaseConfig(ENV="test"))

    @app.get("/v1/test-scope", summary="测试租户授权范围依赖")
    async def _scope(scope: TenantScope = Depends(get_tenant_scope)) -> dict[str, object]:
        """返回解析后的租户与授权知识库范围。"""
        return {
            "tenant_id": scope.tenant_id,
            "kb_id": scope.kb_id,
            "authorized_kb_ids": sorted(scope.authorized_kb_ids),
            "allow_historical": scope.allow_historical,
        }

    with TestClient(app) as client:
        ok_resp = client.get(
            "/v1/test-scope",
            headers={
                "X-Tenant-ID": "tenant-a",
                "X-KB-ID": "kb-security",
                "X-Authorized-KB-IDs": "kb-hr, kb-security, kb-finance",
                "X-Allow-Historical": "true",
            },
        )
        assert ok_resp.status_code == 200
        assert ok_resp.json() == {
            "tenant_id": "tenant-a",
            "kb_id": "kb-security",
            "authorized_kb_ids": ["kb-finance", "kb-hr", "kb-security"],
            "allow_historical": True,
        }

        disjoint_resp = client.get(
            "/v1/test-scope",
            headers={
                "X-Tenant-ID": "tenant-a",
                "X-KB-ID": "kb-secret",
                "X-Authorized-KB-IDs": "kb-hr, kb-finance",
            },
        )
        assert disjoint_resp.status_code == 403
        assert disjoint_resp.json()["code"] == 40301

        bad_resp = client.get(
            "/v1/test-scope",
            headers={
                "X-Tenant-ID": "t" * 65,
            },
        )
        assert bad_resp.status_code == 400
        assert bad_resp.json()["code"] == 40002


def test_tenant_scope_service_token_mode(isolated_db: Path) -> None:
    """验证 service_token 模式：缺失/错误令牌返回 401、绑定服务凭据屏蔽伪造头、网关令牌信任透传头。"""
    del isolated_db
    credentials_json = json.dumps(
        {
            "svc-scoped-token": {
                "tenant_id": "tenant-bound",
                "authorized_kb_ids": [
                    "kb-general",
                    "kb-security",
                ],
                "allow_historical": False,
            },
        },
    )
    app = create_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_GATEWAY_TOKEN="gw-shared-token",
            AUTH_SERVICE_CREDENTIALS_JSON=credentials_json,
        ),
    )

    @app.get("/v1/test-service-scope", summary="测试服务令牌鉴权范围")
    async def _scope(scope: TenantScope = Depends(get_tenant_scope)) -> dict[str, object]:
        """返回鉴权后的多租户范围。"""
        return {
            "tenant_id": scope.tenant_id,
            "kb_id": scope.kb_id,
            "authorized_kb_ids": sorted(scope.authorized_kb_ids),
            "allow_historical": scope.allow_historical,
        }

    with TestClient(app) as client:
        # 1. 缺失令牌与无效令牌均返回 401
        missing_resp = client.get("/v1/test-service-scope")
        assert missing_resp.status_code == 401
        assert missing_resp.json()["code"] == 40101

        invalid_resp = client.get(
            "/v1/test-service-scope",
            headers={
                "Authorization": "Bearer wrong-token",
            },
        )
        assert invalid_resp.status_code == 401
        assert invalid_resp.json()["code"] == 40101

        bad_scheme_resp = client.get(
            "/v1/test-service-scope",
            headers={
                "Authorization": "Basic dXNlcjpwYXNz",
            },
        )
        assert bad_scheme_resp.status_code == 401
        assert bad_scheme_resp.json()["code"] == 40101

        # 2. 绑定服务凭据严格覆盖客户端伪造的 X-Tenant-Id / X-Authorized-Kb-Ids / X-Allow-Historical
        scoped_resp = client.get(
            "/v1/test-service-scope",
            headers={
                "Authorization": "Bearer svc-scoped-token",
                "X-Tenant-Id": "tenant-spoofed",
                "X-Authorized-Kb-Ids": "kb-secret, kb-spoofed",
                "X-Allow-Historical": "true",
            },
        )
        assert scoped_resp.status_code == 200
        assert scoped_resp.json() == {
            "tenant_id": "tenant-bound",
            "kb_id": "kb-general",
            "authorized_kb_ids": [
                "kb-general",
                "kb-security",
            ],
            "allow_historical": False,
        }

        # 3. 绑定服务凭据通过 X-Service-Token 可显式选择已授权的目标 KB，越权目标 KB 返回 403
        scoped_selected_resp = client.get(
            "/v1/test-service-scope",
            headers={
                "X-Service-Token": "svc-scoped-token",
                "X-KB-ID": "kb-security",
                "X-Tenant-ID": "tenant-spoofed",
            },
        )
        assert scoped_selected_resp.status_code == 200
        assert scoped_selected_resp.json()["kb_id"] == "kb-security"
        assert scoped_selected_resp.json()["tenant_id"] == "tenant-bound"

        scoped_forbidden_kb = client.get(
            "/v1/test-service-scope",
            headers={
                "Authorization": "Bearer svc-scoped-token",
                "X-KB-ID": "kb-secret",
            },
        )
        assert scoped_forbidden_kb.status_code == 403
        assert scoped_forbidden_kb.json()["code"] == 40301

        # 4. 命中 AUTH_GATEWAY_TOKEN 时信任可信网关透传的租户与授权头
        gateway_resp = client.get(
            "/v1/test-service-scope",
            headers={
                "Authorization": "Bearer gw-shared-token",
                "X-Tenant-Id": "tenant-from-gw",
                "X-KB-ID": "kb-finance",
                "X-Authorized-Kb-Ids": "kb-hr, kb-finance",
                "X-Allow-Historical": "true",
            },
        )
        assert gateway_resp.status_code == 200
        assert gateway_resp.json() == {
            "tenant_id": "tenant-from-gw",
            "kb_id": "kb-finance",
            "authorized_kb_ids": ["kb-finance", "kb-hr"],
            "allow_historical": True,
        }


def test_tenant_scope_gateway_hmac_mode(isolated_db: Path) -> None:
    """验证 gateway_hmac 模式：合法签名放行，篡改租户/KB/历史标志、过期时间戳与缺失签名均返回 401。"""
    del isolated_db
    hmac_secret = "gateway-hmac-secret-key-for-tests"
    app = create_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.GATEWAY_HMAC,
            AUTH_GATEWAY_HMAC_SECRET=hmac_secret,
            AUTH_CLOCK_SKEW_SECONDS=60,
        ),
    )

    @app.get("/v1/test-hmac-scope", summary="测试网关 HMAC 鉴权范围")
    async def _scope(scope: TenantScope = Depends(get_tenant_scope)) -> dict[str, object]:
        """返回 HMAC 验签通过后的多租户范围。"""
        return {
            "tenant_id": scope.tenant_id,
            "kb_id": scope.kb_id,
            "authorized_kb_ids": sorted(scope.authorized_kb_ids),
            "allow_historical": scope.allow_historical,
        }

    now_ts = int(time.time())
    valid_sig = compute_gateway_hmac_signature(
        secret=hmac_secret,
        timestamp=now_ts,
        tenant_id="tenant-hmac",
        kb_id="kb-security",
        authorized_kb_ids=[
            "kb-general",
            "kb-security",
        ],
        allow_historical=True,
        principal_id="gw-user-1",
        role="operator",
        method="GET",
        path="/v1/test-hmac-scope",
    )
    base_headers = {
        "X-Tenant-Id": "tenant-hmac",
        "X-KB-ID": "kb-security",
        "X-Authorized-Kb-Ids": "kb-security, kb-general",
        "X-Allow-Historical": "true",
        "X-Principal-ID": "gw-user-1",
        "X-Principal-Role": "operator",
        "X-Gateway-Timestamp": str(now_ts),
        "X-Gateway-Signature": valid_sig,
    }

    with TestClient(app) as client:
        # 1. 合法签名返回 200 与完整多 KB 授权集合
        ok_resp = client.get("/v1/test-hmac-scope", headers=base_headers)
        assert ok_resp.status_code == 200
        assert ok_resp.json() == {
            "tenant_id": "tenant-hmac",
            "kb_id": "kb-security",
            "authorized_kb_ids": ["kb-general", "kb-security"],
            "allow_historical": True,
        }

        # 1b. 篡改 X-Principal-Role 或 X-Principal-ID 返回 401
        assert client.get("/v1/test-hmac-scope", headers={**base_headers, "X-Principal-Role": "admin"}).status_code == 401
        assert client.get("/v1/test-hmac-scope", headers={**base_headers, "X-Principal-ID": "evil"}).status_code == 401

        # 2. 篡改 X-Tenant-Id 返回 401
        tampered_tenant = {
            **base_headers,
            "X-Tenant-Id": "tenant-evil",
        }
        resp_tenant = client.get("/v1/test-hmac-scope", headers=tampered_tenant)
        assert resp_tenant.status_code == 401
        assert resp_tenant.json()["code"] == 40101

        # 3. 篡改 X-Authorized-Kb-Ids 返回 401
        tampered_kbs = {
            **base_headers,
            "X-Authorized-Kb-Ids": "kb-security, kb-general, kb-secret",
        }
        resp_kbs = client.get("/v1/test-hmac-scope", headers=tampered_kbs)
        assert resp_kbs.status_code == 401
        assert resp_kbs.json()["code"] == 40101

        # 4. 篡改 X-KB-ID 或 X-Allow-Historical 返回 401
        tampered_kb = {
            **base_headers,
            "X-KB-ID": "kb-general",
        }
        assert client.get("/v1/test-hmac-scope", headers=tampered_kb).status_code == 401

        tampered_hist = {
            **base_headers,
            "X-Allow-Historical": "false",
        }
        assert client.get("/v1/test-hmac-scope", headers=tampered_hist).status_code == 401

        # 5. 过期时间戳返回 401（即使使用该时间戳重新计算了有效签名）
        expired_ts = now_ts - 120
        expired_sig = compute_gateway_hmac_signature(
            secret=hmac_secret,
            timestamp=expired_ts,
            tenant_id="tenant-hmac",
            kb_id="kb-security",
            authorized_kb_ids=[
                "kb-general",
                "kb-security",
            ],
            allow_historical=True,
        )
        expired_headers = {
            **base_headers,
            "X-Gateway-Timestamp": str(expired_ts),
            "X-Gateway-Signature": expired_sig,
        }
        resp_expired = client.get("/v1/test-hmac-scope", headers=expired_headers)
        assert resp_expired.status_code == 401
        assert resp_expired.json()["code"] == 40101

        # 6. 缺失签名或非法时间戳返回 401
        missing_sig_headers = {key: value for key, value in base_headers.items() if key != "X-Gateway-Signature"}
        assert client.get("/v1/test-hmac-scope", headers=missing_sig_headers).status_code == 401

        bad_ts_headers = {
            **base_headers,
            "X-Gateway-Timestamp": "not-an-int",
        }
        assert client.get("/v1/test-hmac-scope", headers=bad_ts_headers).status_code == 401


def test_console_spa_scoped_fallback(isolated_db: Path, tmp_path: Path) -> None:
    """验证 /console/ 静态资源挂载与作用域内 SPA 深链回退，且不拦截 /v1/* 或非控制台 404。"""
    del isolated_db
    dist_dir = tmp_path / "console_dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<html><body>loom-rag-console</body></html>", encoding="utf-8")
    (assets_dir / "app.js").write_text("console.log('loom-rag');", encoding="utf-8")

    app = create_app(
        BaseConfig(
            ENV="test",
            KB_ENABLE_CONSOLE=True,
            KB_CONSOLE_DIST_DIR=str(dist_dir),
            DOCS_ENABLE=True,
        ),
    )
    with TestClient(app) as client:
        root_console = client.get("/console")
        assert root_console.status_code == 200
        assert "loom-rag-console" in root_console.text

        deep_link = client.get("/console/documents/123")
        assert deep_link.status_code == 200
        assert "loom-rag-console" in deep_link.text

        asset_resp = client.get("/console/assets/app.js")
        assert asset_resp.status_code == 200
        assert "loom-rag" in asset_resp.text

        api_missing = client.get("/v1/nonexistent")
        assert api_missing.status_code == 404
        assert api_missing.json()["code"] == 404

        other_missing = client.get("/outside-console-404")
        assert other_missing.status_code == 404
        assert other_missing.json()["code"] == 404

        openapi_resp = client.get("/openapi.json")
        assert openapi_resp.status_code == 200
        assert "paths" in openapi_resp.json()
