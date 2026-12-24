# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:09:00
# @Author  : yangyuexiong
# @File    : test_health.py
"""验证健康检查、统一响应封装、异常处理与日志脱敏中间件。"""

import io
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from loguru import logger
from pydantic import BaseModel, Field

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.response import api_response
from app.main import create_app


def test_health_and_openapi_contract(isolated_db: Path) -> None:
    """验证根路径、/v1/health 统一响应结构与 OpenAPI 路径注册。"""
    del isolated_db
    app = create_app(BaseConfig(ENV="test", DOCS_ENABLE=True))
    with TestClient(app) as client:
        root_resp = client.get("/")
        assert root_resp.status_code == 200
        assert root_resp.json()["code"] == 200
        assert root_resp.json()["data"]["status"] == "ok"
        assert "X-Request-ID" in root_resp.headers

        health_resp = client.get(
            "/v1/health",
            headers={
                "X-Request-ID": "req-health-001",
            },
        )
        assert health_resp.status_code == 200
        assert health_resp.headers["X-Request-ID"] == "req-health-001"
        body = health_resp.json()
        assert body["code"] == 200
        assert body["data"]["status"] == "ok"
        assert body["data"]["app_name"] == "loom-rag"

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


def test_exception_handlers_and_log_masking(isolated_db: Path) -> None:
    """验证业务异常、参数校验异常统一响应，以及请求头/查询/请求体敏感字段脱敏。"""
    del isolated_db

    class _EchoIn(BaseModel):
        """用于测试脱敏与校验的临时请求模型。"""

        username: str = Field(min_length=1, max_length=64, description="用户名", examples=["admin"])
        password: str = Field(min_length=1, max_length=64, description="密码", examples=["secret"])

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
                "/v1/test-echo?api_key=query-secret-value",
                headers={
                    "Authorization": "Bearer header-secret-value",
                },
                json={
                    "username": "tester",
                    "password": "body-secret-value",
                },
            )
            assert echo_resp.status_code == 200
    finally:
        logger.remove(sink_id)

    output = log_stream.getvalue()
    assert "***" in output
    assert "header-secret-value" not in output
    assert "query-secret-value" not in output
    assert "body-secret-value" not in output


def test_empty_tenant_scope_header_rejected(isolated_db: Path) -> None:
    """验证非法长度的租户或知识库请求头被依赖校验拒绝。"""
    del isolated_db
    from fastapi import Depends

    from app.api.deps import TenantScope, get_tenant_scope

    app = create_app(BaseConfig(ENV="test"))

    @app.get("/v1/test-scope", summary="测试租户依赖")
    async def _scope(scope: TenantScope = Depends(get_tenant_scope)) -> dict[str, str]:
        """返回解析后的租户与知识库标识。"""
        return {
            "tenant_id": scope.tenant_id,
            "kb_id": scope.kb_id,
        }

    with TestClient(app) as client:
        bad_resp = client.get(
            "/v1/test-scope",
            headers={
                "X-Tenant-ID": "t" * 65,
            },
        )
        assert bad_resp.status_code == 400
        assert bad_resp.json()["code"] == 40002


@pytest.mark.parametrize(
    ("raw_env", "expected"),
    [
        ("dev", "development"),
        ("testing", "test"),
        ("stage", "staging"),
        ("prod", "production"),
    ],
)
def test_normalize_env_aliases(raw_env: str, expected: str) -> None:
    """验证环境别名的规范化映射。"""
    from app.core.config import normalize_env

    assert normalize_env(raw_env) == expected
