# -*- coding: utf-8 -*-
# @Time    : 2026-12-30 11:45:00
# @Author  : yangyuexiong
# @File    : test_pr25_gateway_runtime_perf.py
"""PR25-AC05 网关鉴权缓存与撤权、流式 Range/ETag、选择性 GZip、健康单飞、纯 ASGI 中间件与运行时隔离测试。"""

import asyncio
import base64
import io
import json
import threading
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import pytest
import yaml
from fastapi import Depends, FastAPI, Request
from fastapi.responses import Response
from fastapi.testclient import TestClient
from loguru import logger
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from app.api.deps import TenantScope, get_tenant_scope
from app.core import executor as executor_module
from app.core import lifespan
from app.core.config import BaseConfig
from app.core.enums import AuthMode, BuildStatus, DocumentIngestStatus, DocumentLifecycleStatus
from app.core.middleware import RequestContextMiddleware
from app.core.telemetry import get_bound_request_id, get_bound_trace_id, start_span
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayProbeResult, ModelGatewayProbeState
from app.integrations.storage import RustFSClient
from app.main import SelectiveGZipMiddleware, create_app
from app.models.base import Base
from app.models.document import KbActivePointer, KbDocBuild, KbDocument
from app.schemas.document import DocumentCreateIn
from app.services.access import create_api_credential, evict_credential_cache, revoke_api_credential
from app.services.health_service import clear_health_caches
from app.services.releases import ensure_default_binding

REPO_ROOT = Path(__file__).resolve().parents[2]


async def _seed_active_raw_doc(
    *,
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    title: str,
    mime_type: str,
    raw_bytes: bytes,
) -> str:
    """在隔离 SQLite 与对象存储中预置一篇处于 ACTIVE/PUBLISHED 状态的文档。"""
    raw_key = f"raw/{tenant_id}/{kb_id}/{doc_uid}/v1"
    await storage.put_object(storage.bucket_raw, raw_key, raw_bytes, content_type=mime_type)
    build_uid = f"build-{doc_uid}"
    async with db_session.AsyncSessionLocal() as db:
        await ensure_default_binding(db, tenant_id, kb_id)
        db.add(
            KbDocument(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                title=title,
                mime_type=mime_type,
                doc_sha256="b" * 64,
                raw_object_key=raw_key,
                latest_version=1,
                active_version=1,
                active_build_uid=build_uid,
                lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                ingest_status=DocumentIngestStatus.COMPLETED.value,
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
                run_uid=f"run-{doc_uid}",
                run_epoch=1,
                release_code="default@1",
                raw_object_key=raw_key,
                build_status=BuildStatus.PUBLISHED.value,
                manifest_json={"title": title, "mime_type": mime_type},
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
                revision=1,
            ),
        )
        await db.commit()
    return raw_key


def test_pr25_ac05_credential_ttl_cache_and_immediate_revocation_401(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR25-AC05: 验证 DB 凭证 3 秒 TTL 缓存命中免查库，且 DELETE /v1/admin/credentials/{cred_id} 与直调吊销后下次请求立即 401。"""
    del isolated_db
    evict_credential_cache()

    from app.api import deps as deps_module

    real_resolve = deps_module.resolve_credential_by_token
    db_lookup_calls = 0

    async def _counting_resolve(db: Any, *, raw_token: str) -> Any:
        nonlocal db_lookup_calls
        db_lookup_calls += 1
        return await real_resolve(db, raw_token=raw_token)

    monkeypatch.setattr(deps_module, "resolve_credential_by_token", _counting_resolve)

    static_creds = json.dumps(
        {
            "static-admin-token": {
                "tenant_id": "tenant-auth",
                "authorized_kb_ids": ["kb-alpha"],
                "kb_id": "kb-alpha",
                "role": "admin",
            },
        },
    )
    app = create_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=static_creds,
        ),
    )

    @app.get("/v1/test-auth-ping")
    async def _auth_ping(scope: TenantScope = Depends(get_tenant_scope)) -> dict[str, Any]:
        return {"tenant_id": scope.tenant_id, "kb_id": scope.kb_id, "principal_id": scope.principal_id}

    with TestClient(app) as client:
        # 1. 静态凭证预计算 SHA-256 索引：重复调用不触发 DB 查询，且支持 O(1) 匹配
        for _ in range(5):
            r_static = client.get("/v1/test-auth-ping", headers={"Authorization": "Bearer static-admin-token"})
            assert r_static.status_code == 200
        assert db_lookup_calls == 0

        # 2. 通过管理接口签发 DB 凭证
        create_resp = client.post(
            "/v1/admin/credentials",
            headers={"Authorization": "Bearer static-admin-token"},
            json={"name": "pr25-cache-cred", "scope": "retrieve_only", "authorized_kb_ids": ["kb-alpha"]},
        )
        assert create_resp.status_code == 201, create_resp.text
        cred_data = create_resp.json()["data"]
        cred_id = cred_data["id"]
        raw_secret = cred_data["secret_once"]

        # 3. 连续 5 次请求：仅第 1 次查库，后 4 次全部命中 3s TTL 缓存
        for _ in range(5):
            ok = client.get("/v1/test-auth-ping", headers={"Authorization": f"Bearer {raw_secret}"})
            assert ok.status_code == 200
            assert ok.json()["principal_id"] == cred_id
        assert db_lookup_calls == 1

        # 4. 通过 DELETE /v1/admin/credentials/{cred_id} 吊销后，下一次请求必须立即返回 401（不得等待 3s TTL 过期）
        del_resp = client.delete(
            f"/v1/admin/credentials/{cred_id}",
            headers={"Authorization": "Bearer static-admin-token"},
        )
        assert del_resp.status_code == 200, del_resp.text

        after_delete = client.get("/v1/test-auth-ping", headers={"Authorization": f"Bearer {raw_secret}"})
        assert after_delete.status_code == 401
        assert after_delete.json()["code"] == 40101

        # 5. 验证服务层直接调用 revoke_api_credential 同样立即驱逐缓存
        async def _create_second() -> dict[str, Any]:
            async with db_session.AsyncSessionLocal() as db:
                return await create_api_credential(
                    db,
                    tenant_id="tenant-auth",
                    name="pr25-direct-revoke",
                    scope="retrieve_only",
                    kb_id="kb-alpha",
                    authorized_kb_ids=["kb-alpha"],
                )

        second_cred = asyncio.run(_create_second())
        assert client.get("/v1/test-auth-ping", headers={"Authorization": f"Bearer {second_cred['secret_once']}"}).status_code == 200

        async def _revoke_second() -> None:
            async with db_session.AsyncSessionLocal() as db:
                await revoke_api_credential(db, tenant_id="tenant-auth", cred_id=second_cred["id"])

        asyncio.run(_revoke_second())
        after_direct_revoke = client.get("/v1/test-auth-ping", headers={"Authorization": f"Bearer {second_cred['secret_once']}"})
        assert after_direct_revoke.status_code == 401
        assert after_direct_revoke.json()["code"] == 40101


def test_pr25_ac05_static_credentials_sha256_index_and_invalidation() -> None:
    """验证 BaseConfig 预计算静态凭证 SHA-256 索引，复用缓存对象且在配置字符串变更时自动刷新。"""
    cfg = BaseConfig(
        ENV="test",
        AUTH_SERVICE_CREDENTIALS_JSON=json.dumps(
            {
                "tok-a": {"tenant_id": "t1", "authorized_kb_ids": ["kb1"]},
                "tok-b": {"tenant_id": "t2", "authorized_kb_ids": ["kb2"]},
            },
        ),
    )
    idx1 = cfg.get_service_credentials_sha256_index()
    idx2 = cfg.get_service_credentials_sha256_index()
    assert idx1 is idx2
    assert len(idx1) == 2

    cfg.AUTH_SERVICE_CREDENTIALS_JSON = json.dumps(
        {"tok-c": {"tenant_id": "t3", "authorized_kb_ids": ["kb3"]}},
    )
    idx3 = cfg.get_service_credentials_sha256_index()
    assert idx3 is not idx1
    assert len(idx3) == 1


def test_pr25_ac05_multipart_upload_streams_before_db_checkout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 POST /v1/documents/upload 先流式落盘再获取 PG 会话，流式接收阶段零数据库连接占用。"""
    from contextlib import asynccontextmanager

    from app.api.v1.routes import documents as documents_route

    db_file = tmp_path / "pr25_upload_pool.db"
    bounded_engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        poolclass=AsyncAdaptedQueuePool,
        pool_size=2,
        max_overflow=0,
        pool_timeout=15.0,
        connect_args={"timeout": 15.0},
    )
    real_stream = documents_route.stream_reader_to_bounded_temp_file
    checked_out_during_stream: list[int] = []
    stream_entered = 0
    all_streaming = asyncio.Event()

    @asynccontextmanager
    async def _observing_stream(*args: Any, **kwargs: Any) -> Any:
        nonlocal stream_entered
        stream_entered += 1
        checked_out_during_stream.append(bounded_engine.pool.checkedout())
        if stream_entered >= 10:
            all_streaming.set()
        await asyncio.wait_for(all_streaming.wait(), timeout=5.0)
        checked_out_during_stream.append(bounded_engine.pool.checkedout())
        async with real_stream(*args, **kwargs) as streamed:
            yield streamed

    monkeypatch.setattr(documents_route, "stream_reader_to_bounded_temp_file", _observing_stream)

    async def _run() -> tuple[list[int], int]:
        async with bounded_engine.begin() as conn:
            await conn.exec_driver_sql("PRAGMA journal_mode=WAL")
            await conn.run_sync(Base.metadata.create_all)

        old_engine = db_session.engine
        db_session.configure_engine(bounded_engine)
        try:
            async with db_session.AsyncSessionLocal() as seed_db:
                await ensure_default_binding(seed_db, "default-tenant", "kb-pool-upload")
                await seed_db.commit()

            app = create_app(
                BaseConfig(
                    ENV="test",
                    REDIS_ENABLED=False,
                    RUSTFS_LOCAL_DIR=str(tmp_path / "rustfs_pool"),
                ),
            )
            async with lifespan.lifespan(app):
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:

                    async def _upload_one(i: int) -> int:
                        resp = await client.post(
                            "/v1/documents/upload?wait_timeout_ms=0",
                            headers={"X-KB-ID": "kb-pool-upload"},
                            files={"file": (f"doc-{i}.md", f"# Upload {i}\n\n{'x' * 4096}".encode(), "text/markdown")},
                        )
                        return resp.status_code

                    statuses = list(await asyncio.gather(*(_upload_one(i) for i in range(10))))
                    return statuses, bounded_engine.pool.checkedout()
        finally:
            db_session.configure_engine(old_engine)
            await bounded_engine.dispose()

    statuses, final_checked_out = asyncio.run(_run())
    assert len(statuses) == 10
    assert all(code == 202 for code in statuses)
    assert checked_out_during_stream
    # 10 个上传全部并发卡在流式落盘屏障时，连接池占用必须严格为 0（尚未签出任何 PG 会话）
    assert max(checked_out_during_stream) == 0
    assert final_checked_out == 0


def test_pr25_ac05_document_create_in_caches_base64_decode(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 DocumentCreateIn 仅在校验阶段解码一次 Base64，decode_raw_bytes() 与 POST /v1/documents 均零二次解码。"""
    del isolated_db
    real_b64decode = base64.b64decode
    decode_calls = 0

    def _spy_b64decode(*args: Any, **kwargs: Any) -> bytes:
        nonlocal decode_calls
        decode_calls += 1
        return real_b64decode(*args, **kwargs)

    monkeypatch.setattr(base64, "b64decode", _spy_b64decode)

    raw_payload = b"# PR25 Base64 Cache\n" + (b"0123456789abcdef" * 4096)
    encoded = base64.b64encode(raw_payload).decode("ascii")

    model = DocumentCreateIn(title="cached.md", content_base64=encoded, mime_type="text/markdown")
    assert decode_calls == 1
    first = model.decode_raw_bytes()
    second = model.decode_raw_bytes()
    assert first == raw_payload
    assert second is first
    assert decode_calls == 1

    # 端到端 POST /v1/documents 同样只解码一次 Base64
    decode_calls = 0
    app = create_app(BaseConfig(ENV="test", REDIS_ENABLED=False))
    with TestClient(app) as client:
        resp = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers={"X-KB-ID": "kb-b64-cache"},
            json={
                "title": "b64-route.md",
                "mime_type": "text/markdown",
                "content_base64": encoded,
            },
        )
        assert resp.status_code == 202, resp.text
    assert decode_calls == 1


def test_pr25_ac05_selective_gzip_skips_binary_and_compresses_json() -> None:
    """验证 SelectiveGZipMiddleware 跳过 PDF/Office/ZIP/图片/octet-stream，且正常压缩 >= 1000 字节 JSON。"""
    mini = FastAPI()
    mini.add_middleware(SelectiveGZipMiddleware, minimum_size=1000, compresslevel=5)

    payload_bytes = b"A" * 4096

    @mini.get("/json")
    async def _json_route() -> dict[str, str]:
        return {"payload": "x" * 3000}

    @mini.get("/bin")
    async def _bin_route(media_type: str) -> Response:
        return Response(content=payload_bytes, media_type=media_type)

    with TestClient(mini) as client:
        json_resp = client.get("/json", headers={"Accept-Encoding": "gzip"})
        assert json_resp.status_code == 200
        assert json_resp.headers.get("content-encoding") == "gzip"

        for binary_ct in (
            "application/pdf",
            "application/octet-stream",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/msword",
            "application/zip",
            "image/png",
            "image/svg+xml",
        ):
            r = client.get("/bin", params={"media_type": binary_ct}, headers={"Accept-Encoding": "gzip"})
            assert r.status_code == 200
            assert r.headers.get("content-encoding") is None, f"{binary_ct} 不应被 GZip 压缩"
            assert r.content == payload_bytes


def test_pr25_ac05_raw_range_206_416_304_preview_304_and_auth_no_leak(
    isolated_db: Path,
    tmp_path: Path,
) -> None:
    """PR25-AC05: 验证 /raw 的流式 200/206/416/304、/preview 的 304、全部安全沙箱头保持不变，以及越权/删除零信息泄露。"""
    del isolated_db
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_range")
    html_bytes = b"<html><body><script>alert(1)</script>0123456789abcdef</body></html>"
    pdf_bytes = b"%PDF-1.4\n" + (b"0123456789" * 200)

    asyncio.run(
        _seed_active_raw_doc(
            storage=storage,
            tenant_id="tenant-raw",
            kb_id="kb-raw",
            doc_uid="doc-raw-html",
            title="xss-check.html",
            mime_type="text/html",
            raw_bytes=html_bytes,
        ),
    )
    asyncio.run(
        _seed_active_raw_doc(
            storage=storage,
            tenant_id="tenant-raw",
            kb_id="kb-raw",
            doc_uid="doc-raw-pdf",
            title="sample.pdf",
            mime_type="application/pdf",
            raw_bytes=pdf_bytes,
        ),
    )

    static_creds = json.dumps(
        {
            "tok-owner": {
                "tenant_id": "tenant-raw",
                "authorized_kb_ids": ["kb-raw"],
                "kb_id": "kb-raw",
                "role": "admin",
            },
            "tok-other-kb": {
                "tenant_id": "tenant-raw",
                "authorized_kb_ids": ["kb-other"],
                "kb_id": "kb-other",
                "role": "retrieve_only",
            },
        },
    )
    app = create_app(
        BaseConfig(
            ENV="test",
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=static_creds,
            RUSTFS_ENABLED=False,
            RUSTFS_LOCAL_DIR=str(tmp_path / "rustfs_range"),
        ),
    )

    owner_headers = {"Authorization": "Bearer tok-owner", "X-KB-ID": "kb-raw"}
    other_headers = {"Authorization": "Bearer tok-other-kb", "X-KB-ID": "kb-other"}

    with TestClient(app) as client:
        # 1. HTML /raw 完整响应：保留全部安全头 + Accept-Ranges + ETag
        full_html = client.get("/v1/documents/doc-raw-html/raw", headers=owner_headers)
        assert full_html.status_code == 200
        assert full_html.content == html_bytes
        assert full_html.headers["x-content-type-options"] == "nosniff"
        assert full_html.headers["content-security-policy"] == "sandbox; default-src 'none'"
        assert full_html.headers["content-disposition"].startswith("attachment;")
        assert full_html.headers["accept-ranges"] == "bytes"
        etag_html = full_html.headers["etag"]
        assert etag_html.startswith('"')
        assert etag_html.endswith('"')

        # 2. If-None-Match 命中 -> 304，保留全部安全头，零响应体
        not_mod = client.get("/v1/documents/doc-raw-html/raw", headers={**owner_headers, "If-None-Match": etag_html})
        assert not_mod.status_code == 304
        assert not_mod.content == b""
        assert not_mod.headers["x-content-type-options"] == "nosniff"
        assert not_mod.headers["content-security-policy"] == "sandbox; default-src 'none'"
        assert not_mod.headers["content-disposition"].startswith("attachment;")
        assert not_mod.headers["etag"] == etag_html

        # 3. Range: bytes=0-9 -> 206 Partial Content + Content-Range + 全部安全头
        partial = client.get("/v1/documents/doc-raw-html/raw", headers={**owner_headers, "Range": "bytes=0-9"})
        assert partial.status_code == 206
        assert partial.content == html_bytes[:10]
        assert partial.headers["content-range"] == f"bytes 0-9/{len(html_bytes)}"
        assert partial.headers["content-length"] == "10"
        assert partial.headers["x-content-type-options"] == "nosniff"
        assert partial.headers["content-security-policy"] == "sandbox; default-src 'none'"
        assert partial.headers["content-disposition"].startswith("attachment;")

        # 4. Suffix Range: bytes=-7 -> 206
        suffix = client.get("/v1/documents/doc-raw-html/raw", headers={**owner_headers, "Range": "bytes=-7"})
        assert suffix.status_code == 206
        assert suffix.content == html_bytes[-7:]
        assert suffix.headers["content-range"] == f"bytes {len(html_bytes) - 7}-{len(html_bytes) - 1}/{len(html_bytes)}"

        # 5. 非法/越界 Range -> 416 + Content-Range: bytes */total + 全部安全头
        for bad_range in ("bytes=999999-1000000", "bytes=10-5", "bytes=abc-def", "items=0-5"):
            r416 = client.get("/v1/documents/doc-raw-html/raw", headers={**owner_headers, "Range": bad_range})
            assert r416.status_code == 416, f"Range={bad_range} expected 416, got {r416.status_code}"
            assert r416.headers["content-range"] == f"bytes */{len(html_bytes)}"
            assert r416.headers["x-content-type-options"] == "nosniff"
            assert r416.headers["content-security-policy"] == "sandbox; default-src 'none'"

        # 6. PDF /raw 带 Accept-Encoding: gzip -> 不应被 GZip 压缩，且保持 inline
        pdf_resp = client.get(
            "/v1/documents/doc-raw-pdf/raw",
            headers={**owner_headers, "Accept-Encoding": "gzip"},
        )
        assert pdf_resp.status_code == 200
        assert pdf_resp.headers.get("content-encoding") is None
        assert pdf_resp.headers["content-disposition"].startswith("inline;")
        assert pdf_resp.content == pdf_bytes

        # 7. 未授权调用方即使携带真实 ETag 或 Range，也严禁返回 304/206（防侧信道信息泄露）
        unauth_304 = client.get("/v1/documents/doc-raw-html/raw", headers={**other_headers, "If-None-Match": etag_html})
        assert unauth_304.status_code in {403, 404}
        unauth_206 = client.get("/v1/documents/doc-raw-html/raw", headers={**other_headers, "Range": "bytes=0-9"})
        assert unauth_206.status_code in {403, 404}
        unauth_kb_override = client.get(
            "/v1/documents/doc-raw-html/raw",
            headers={"Authorization": "Bearer tok-other-kb", "X-KB-ID": "kb-raw", "If-None-Match": etag_html},
        )
        assert unauth_kb_override.status_code == 403
        unauth_missing_tok = client.get("/v1/documents/doc-raw-html/raw", headers={"If-None-Match": etag_html})
        assert unauth_missing_tok.status_code == 401

        # 8. 仅支持 get_object 的精简存储替身也可优雅工作
        class _WholeObjectOnlyStorage:
            bucket_raw = storage.bucket_raw
            bucket_docpack = storage.bucket_docpack
            bucket_parquet = storage.bucket_parquet

            async def get_object(self, bucket: str, key: str) -> bytes:
                return await storage.get_object(bucket, key)

        app.state.rustfs_client = _WholeObjectOnlyStorage()
        fake_range_resp = client.get("/v1/documents/doc-raw-html/raw", headers={**owner_headers, "Range": "bytes=0-5"})
        assert fake_range_resp.status_code == 206
        assert fake_range_resp.content == html_bytes[:6]
        app.state.rustfs_client = storage

        # 9. /preview ETag -> 304 + 安全头保留 + 未授权绝不返回 304
        prev_resp = client.get("/v1/documents/doc-raw-html/pages/1/preview", headers=owner_headers)
        assert prev_resp.status_code == 200
        prev_etag = prev_resp.headers["etag"]
        assert prev_resp.headers["x-content-type-options"] == "nosniff"
        assert "sandbox" in prev_resp.headers["content-security-policy"]

        prev_304 = client.get(
            "/v1/documents/doc-raw-html/pages/1/preview",
            headers={**owner_headers, "If-None-Match": prev_etag},
        )
        assert prev_304.status_code == 304
        assert prev_304.content == b""
        assert prev_304.headers["etag"] == prev_etag
        assert prev_304.headers["x-content-type-options"] == "nosniff"
        assert "sandbox" in prev_304.headers["content-security-policy"]

        prev_unauth = client.get(
            "/v1/documents/doc-raw-html/pages/1/preview",
            headers={**other_headers, "If-None-Match": prev_etag},
        )
        assert prev_unauth.status_code in {403, 404}


def test_pr25_ac05_health_singleflight_and_embedding_parity_memoization(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR25-AC05: 验证 N 并发 /v1/health 合并为 1 次后端探测、3s 快照复用，且 Embedding 维度校验首次成功后记忆。"""
    del isolated_db
    clear_health_caches()

    redis_ping_calls = 0
    gateway_probe_calls = 0
    gateway_embed_calls = 0

    class _SlowCountingRedis:
        async def ping(self) -> bool:
            nonlocal redis_ping_calls
            redis_ping_calls += 1
            await asyncio.sleep(0.05)
            return True

    class _CountingModelGateway:
        async def probe_health(
            self,
            *,
            timeout_seconds: float = 1.5,
            required_models: tuple[str, ...] = (),
        ) -> ModelGatewayProbeResult:
            nonlocal gateway_probe_calls
            del timeout_seconds, required_models
            gateway_probe_calls += 1
            await asyncio.sleep(0.05)
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.AVAILABLE,
                is_healthy=True,
                detail="连接正常",
            )

        async def embeddings(self, payload: dict[str, Any], *, timeout_seconds: float = 1.5) -> dict[str, Any]:
            nonlocal gateway_embed_calls
            del payload, timeout_seconds
            gateway_embed_calls += 1
            return {"data": [{"embedding": [0.1] * 16}]}

        async def close(self) -> None:
            return None

    fake_redis = _SlowCountingRedis()
    fake_gw = _CountingModelGateway()
    monkeypatch.setattr(lifespan, "create_redis_connection_pool", lambda: asyncio.sleep(0, result=fake_redis))
    monkeypatch.setattr(lifespan, "close_redis_connection_pool", lambda: asyncio.sleep(0))
    monkeypatch.setattr(
        lifespan.ModelGatewayClient,
        "from_settings",
        classmethod(lambda cls, cfg, qos_governor=None: fake_gw),
    )

    app = create_app(
        BaseConfig(
            ENV="test",
            REDIS_ENABLED=True,
            MODEL_GATEWAY_BASE_URL="http://pr25-health-gw.local",
            MODEL_EMBEDDING_NAME="bge-pr25",
            MODEL_EMBEDDING_DIMENSIONS=16,
        ),
    )

    async def _run() -> None:
        async with lifespan.lifespan(app):
            # 启动阶段会执行 1 次 redis.ping()，重置计数观察 /v1/health 探测次数
            nonlocal redis_ping_calls
            redis_ping_calls = 0

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # 1. 12 个并发 /v1/health 请求 -> 单飞合并，仅触发 1 次后端探测
                responses = await asyncio.gather(*(client.get("/v1/health") for _ in range(12)))
                assert all(r.status_code == 200 for r in responses)
                assert redis_ping_calls == 1
                assert gateway_probe_calls == 1
                assert gateway_embed_calls == 1

                # 2. 3s TTL 内再次顺序请求 /v1/health -> 命中快照缓存，零额外后端探测
                cached_resp = await client.get("/v1/health")
                assert cached_resp.status_code == 200
                assert redis_ping_calls == 1
                assert gateway_probe_calls == 1
                assert gateway_embed_calls == 1

                # 3. 连续 3 次 /v1/health/ready -> 每次刷新探活，但 Embedding 维度一致性已记忆，不再实跑 /v1/embeddings
                for _ in range(3):
                    ready_resp = await client.get("/v1/health/ready")
                    assert ready_resp.status_code == 200
                assert gateway_probe_calls == 4
                assert gateway_embed_calls == 1

    asyncio.run(_run())


def test_pr25_ac05_pure_asgi_middleware_parity_and_noop_span(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR25-AC05: 验证纯 ASGI RequestContextMiddleware 无 BaseHTTPMiddleware、无活动处理器时跳过 Span 分配，且保留头/上下文/脱敏行为。"""
    del isolated_db
    # 1. 确认已彻底脱离 BaseHTTPMiddleware
    mro_names = {cls.__name__ for cls in RequestContextMiddleware.__mro__}
    assert "BaseHTTPMiddleware" not in mro_names

    # 2. 无 SpanProcessor 时 start_span 直接返回不可录制 INVALID_SPAN（零 Span 分配）
    empty_provider = TracerProvider()
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: empty_provider)
    with start_span("pr25.noop.span", attributes={"k": "v"}) as noop_span:
        assert not noop_span.is_recording()
        noop_span.set_attribute("extra", 1)

    # 3. DEBUG=False 时正常 200 请求不触发同步 stdio 日志，但保留 X-Request-ID / X-Trace-ID 与 ContextVar
    app_prod = create_app(BaseConfig(ENV="test", DEBUG=False))

    @app_prod.get("/v1/test-asgi-parity")
    async def _parity_route(request: Request) -> dict[str, Any]:
        return {
            "state_request_id": request.state.request_id,
            "state_trace_id": request.state.trace_id,
            "bound_request_id": get_bound_request_id(),
            "bound_trace_id": get_bound_trace_id(),
        }

    prod_log_stream = io.StringIO()
    prod_sink = logger.add(prod_log_stream, format="{message}")
    try:
        with TestClient(app_prod) as client:
            resp = client.get(
                "/v1/test-asgi-parity",
                headers={"X-Request-ID": "req-asgi-01", "X-Trace-ID": "trace-asgi-01"},
            )
            assert resp.status_code == 200
            assert resp.headers["X-Request-ID"] == "req-asgi-01"
            assert resp.headers["X-Trace-ID"] == "trace-asgi-01"
            assert resp.json() == {
                "state_request_id": "req-asgi-01",
                "state_trace_id": "trace-asgi-01",
                "bound_request_id": "req-asgi-01",
                "bound_trace_id": "trace-asgi-01",
            }
            assert get_bound_request_id() is None
            assert get_bound_trace_id() is None
    finally:
        logger.remove(prod_sink)

    assert "HTTP 请求开始" not in prod_log_stream.getvalue()
    assert "HTTP 请求完成" not in prod_log_stream.getvalue()

    # 4. DEBUG=True 时排除 /v1/health 与前缀路径，普通路径仍记录脱敏日志
    app_debug = create_app(BaseConfig(ENV="test", DEBUG=True))
    debug_log_stream = io.StringIO()
    debug_sink = logger.add(debug_log_stream, format="{message}")
    try:
        with TestClient(app_debug) as client:
            assert client.get("/v1/health/live").status_code == 200
            assert client.get("/").status_code == 200
    finally:
        logger.remove(debug_sink)

    debug_logs = debug_log_stream.getvalue()
    assert "/v1/health/live" not in debug_logs
    assert '"path": "/"' in debug_logs


def test_pr25_ac05_isolated_bulk_executor_config_defaults_and_compose(isolated_db: Path) -> None:
    """PR25-AC05: 验证隔离 bulk_sync_executor 生命周期、配置默认值、docker-compose 参数与 PR22 argpartition 等价性。"""
    del isolated_db
    defaults = BaseConfig(ENV="test")
    assert defaults.QDRANT_PREFER_GRPC is True
    assert defaults.EXECUTOR_SYNC_MAX_WORKERS == 32
    assert defaults.EXECUTOR_BULK_SYNC_MAX_WORKERS == 16

    # 1. 验证 P0 sync_executor 与隔离 bulk_sync_executor 为独立线程池且随生命周期干净关闭
    app = create_app(BaseConfig(ENV="test", EXECUTOR_SYNC_MAX_WORKERS=4, EXECUTOR_BULK_SYNC_MAX_WORKERS=2))
    with TestClient(app):
        p0_pool = executor_module.get_sync_executor()
        bulk_pool = executor_module.get_bulk_sync_executor()
        assert p0_pool is not None
        assert bulk_pool is not None
        assert p0_pool is not bulk_pool
        assert app.state.sync_executor is p0_pool
        assert app.state.bulk_sync_executor is bulk_pool

        async def _check_threads() -> tuple[str, str]:
            p0_name = await executor_module.run_in_sync_executor(lambda: threading.current_thread().name)
            bulk_name = await executor_module.run_in_bulk_sync_executor(lambda: threading.current_thread().name)
            return p0_name, bulk_name

        p0_thread_name, bulk_thread_name = asyncio.run(_check_threads())
        assert p0_thread_name.startswith("loom-sync")
        assert bulk_thread_name.startswith("loom-bulk-sync")

    assert executor_module.get_sync_executor() is None
    assert executor_module.get_bulk_sync_executor() is None
    assert app.state.sync_executor is None
    assert app.state.bulk_sync_executor is None

    # 2. 验证 docker-compose.yml 默认 QDRANT_PREFER_GRPC=true 及 PR33 统一三容器 Worker 调度参数
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    env_cfg = compose["x-app-common"]["environment"]
    assert env_cfg["QDRANT_PREFER_GRPC"] == "${QDRANT_PREFER_GRPC:-true}"
    assert env_cfg["KB_INGEST_TOTAL_SLOTS"] == "${KB_INGEST_TOTAL_SLOTS:-4}"
    assert env_cfg["KB_INGEST_RESERVED_P1_SLOTS"] == "${KB_INGEST_RESERVED_P1_SLOTS:-1}"
    services = compose["services"]
    for retired_svc in ("worker-p1", "worker-p2", "worker-maintenance", "beat"):
        assert retired_svc not in services
    cmd = services["worker"]["command"]
    assert "-Q" in cmd
    assert "p1_fasttrack,p2_bulk,maintenance" in cmd
    assert "--autoscale=${CELERY_WORKER_AUTOSCALE:-4,1}" in cmd
    assert "-Ofair" in cmd
    assert "--prefetch-multiplier=1" in cmd

    # 3. 验证 PR22 bench.py 的 argpartition + lexsort 与全量稳定 argsort 输出完全等价
    rng = np.random.default_rng(2026)
    scores = rng.standard_normal((20, 5000)).astype(np.float64)
    eligible = np.arange(5000, dtype=np.int64)
    k = 10
    for row in scores:
        expected = eligible[np.argsort(-row, kind="stable")[:k]].tolist()
        part_idx = np.argpartition(-row, k - 1)[:k]
        actual = eligible[part_idx[np.lexsort((part_idx, -row[part_idx]))]].tolist()
        assert actual == expected
