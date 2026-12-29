# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:35:00
# @Author  : yangyuexiong
# @File    : pr02_runtime.py
"""PR02 可重复多进程运行环境预检、锁文件校验、离线镜像包、初始化、样本冒烟、浏览器校验与队列探针工具。"""

import argparse
import asyncio
import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
import tomllib
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import boto3
import httpx
from alembic import command
from alembic.config import Config as AlembicConfig
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from kombu.transport.redis import Transport as KombuRedisTransport
from opensearchpy import AsyncOpenSearch
from redis import Redis
from redis.asyncio import Redis as AsyncRedis

from app.core.config import BASE_DIR, BaseConfig, get_config
from app.core.enums import DocumentIngestStatus, IngestRunStatus
from app.core.lifespan import validate_startup_security, validate_strict_integration_config
from app.db.session import build_async_engine, check_database_runtime
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.storage import RustFSClient
from app.retrieval.citations import index_citations_by_ref_id
from app.tasks.celery_app import EXPECTED_TASK_QUEUES, celery_app, validate_celery_topology
from app.tasks.ingest_tasks import dispatch_queue_probe

BASELINE_FIXTURE_DIR = BASE_DIR / "tests" / "fixtures" / "pr01_baseline"
BUILD_METADATA_PATH = BASE_DIR / "BUILD_METADATA.json"

PINNED_BASE_AND_INFRA_IMAGES: tuple[tuple[str, str], ...] = (
    (
        "python-base",
        "python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64",
    ),
    (
        "uv-base",
        "ghcr.io/astral-sh/uv:0.11.16@sha256:88bc6eb1ccd4b82efd0e1b530caffabddf50dc2bf612e66c14ea25b8ee8a4d3d",
    ),
    (
        "postgres",
        "public.ecr.aws/docker/library/postgres:19@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8",
    ),
    (
        "redis",
        "redis:7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe",
    ),
    (
        "rustfs",
        "rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c",
    ),
    (
        "opensearch",
        "public.ecr.aws/opensearchproject/opensearch:3.10.1@sha256:e4376b22e50c281676aba06a35eefcb28c6481d956ac751c71f2a4551eb4a108",
    ),
)

KEY_RUNTIME_PACKAGES: tuple[str, ...] = (
    "aiohttp",
    "alembic",
    "asyncpg",
    "boto3",
    "celery",
    "fastapi",
    "httpx",
    "kombu",
    "opensearch-py",
    "qdrant-client",
    "pydantic",
    "redis",
    "sqlalchemy",
    "uvicorn",
)

RUN_SUCCESS_STATUSES = frozenset(
    {
        IngestRunStatus.SUCCEEDED.value,
    },
)
RUN_FAILURE_STATUSES = frozenset(
    {
        IngestRunStatus.FAILED.value,
        IngestRunStatus.CANCELLED.value,
        IngestRunStatus.SUPERSEDED.value,
        IngestRunStatus.POISONED.value,
    },
)
DOC_SUCCESS_STATUSES = frozenset(
    {
        DocumentIngestStatus.COMPLETED.value,
        DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value,
    },
)

_PEP503_NORMALIZE_RE = re.compile(r"[-_.]+")
_REQ_NAME_RE = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")


def _normalize_dist_name(name: str) -> str:
    """将 Python 分发包名规范化为 PEP 503 小写连字符格式。"""
    return _PEP503_NORMALIZE_RE.sub("-", name.strip()).lower()


def _sha256_file(path: Path) -> str:
    """流式计算文件的 SHA-256 十六进制摘要。"""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json(payload: dict[str, Any], *, stream: Any = None) -> None:
    """将结构化 JSON 结果输出至标准输出或错误流。"""
    target = stream if stream is not None else sys.stdout
    target.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    target.flush()


def _reload_config() -> BaseConfig:
    """清空配置缓存并按当前环境变量重新装载 BaseConfig。"""
    get_config.cache_clear()
    return get_config()


def _extract_pyproject_runtime_packages(pyproject_path: Path) -> set[str]:
    """从 pyproject.toml 提取 [project].dependencies 声明的全部运行时依赖包名。"""
    if not pyproject_path.is_file():
        return set()
    parsed = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    project = parsed.get("project")
    if not isinstance(project, dict):
        return set()
    raw_deps = project.get("dependencies")
    if not isinstance(raw_deps, list):
        return set()
    names: set[str] = set()
    for entry in raw_deps:
        if not isinstance(entry, str):
            continue
        match = _REQ_NAME_RE.match(entry)
        if match:
            names.add(_normalize_dist_name(match.group(1)))
    return names


def verify_installed_packages_match_uv_lock(
    uv_lock_path: Path,
    *,
    metadata_path: Path | None = None,
    version_lookup: Callable[[str], str] | None = None,
) -> dict[str, Any]:
    """校验当前已安装运行时依赖版本与 uv.lock、Kombu/Redis 传输及 AsyncOpenSearch 完全一致。

    Args:
        uv_lock_path: ``uv.lock`` 锁文件路径。
        metadata_path: 可选 ``BUILD_METADATA.json`` 路径；若存在则额外校验 ``uv_lock_sha256`` 一致性。
        version_lookup: 可选版本查询函数（默认使用 ``importlib.metadata.version``，测试可注入替身）。

    Returns:
        包含锁文件摘要、核对包清单与传输校验结果的结构化字典。

    Raises:
        FileNotFoundError: 当 ``uv_lock_path`` 不存在时抛出。
        RuntimeError: 当任意已安装包缺失/版本漂移、元数据摘要不匹配或 Kombu/Redis 驱动不兼容时抛出。
    """
    if not uv_lock_path.is_file():
        raise FileNotFoundError(f"锁文件不存在: {uv_lock_path}")

    uv_lock_sha256 = _sha256_file(uv_lock_path)
    lock_doc = tomllib.loads(uv_lock_path.read_text(encoding="utf-8"))
    locked_versions: dict[str, str] = {}
    for pkg in lock_doc.get("package", []):
        if not isinstance(pkg, dict):
            continue
        raw_name = pkg.get("name")
        raw_version = pkg.get("version")
        if isinstance(raw_name, str) and isinstance(raw_version, str):
            locked_versions[_normalize_dist_name(raw_name)] = raw_version

    target_packages = set(KEY_RUNTIME_PACKAGES) | _extract_pyproject_runtime_packages(uv_lock_path.parent / "pyproject.toml")
    resolve_version = version_lookup or importlib.metadata.version

    checked: dict[str, str] = {}
    mismatches: list[str] = []
    for pkg_name in sorted(target_packages):
        expected_version = locked_versions.get(pkg_name)
        if expected_version is None:
            continue
        try:
            installed_version = str(resolve_version(pkg_name))
        except importlib.metadata.PackageNotFoundError:
            mismatches.append(f"{pkg_name}: expected={expected_version}, installed=MISSING")
            continue
        if installed_version != expected_version:
            mismatches.append(f"{pkg_name}: expected={expected_version}, installed={installed_version}")
        else:
            checked[pkg_name] = installed_version

    metadata_verified = False
    if metadata_path is not None and metadata_path.is_file():
        meta = json.loads(metadata_path.read_text(encoding="utf-8"))
        recorded_sha = str(meta.get("uv_lock_sha256", ""))
        if recorded_sha != uv_lock_sha256:
            mismatches.append(f"BUILD_METADATA.json uv_lock_sha256 漂移: recorded={recorded_sha}, actual={uv_lock_sha256}")
        else:
            metadata_verified = True

    transport = KombuRedisTransport(celery_app.connection())
    driver_version = str(transport.driver_version())
    async_opensearch_ready = AsyncOpenSearch is not None
    if not async_opensearch_ready:
        mismatches.append("opensearchpy.AsyncOpenSearch 不可用")

    if mismatches:
        raise RuntimeError("运行时依赖与 uv.lock 不一致: " + "; ".join(mismatches))

    return {
        "status": "ok",
        "uv_lock": str(uv_lock_path),
        "uv_lock_sha256": uv_lock_sha256,
        "checked_count": len(checked),
        "checked_packages": checked,
        "kombu_redis_driver": driver_version,
        "async_opensearch": async_opensearch_ready,
        "metadata_verified": metadata_verified,
    }


def _run_alembic_upgrade_head() -> str:
    """执行 Alembic 迁移升级至最新 head 版本并返回目标标识。"""
    alembic_ini = BASE_DIR / "alembic.ini"
    alembic_cfg = AlembicConfig(str(alembic_ini))
    command.upgrade(alembic_cfg, "head")
    return "head"


def _ensure_s3_buckets(rustfs: RustFSClient, buckets: tuple[str, ...]) -> list[str]:
    """幂等确保 RustFS 远端 S3 桶已创建，返回已就绪桶列表。"""
    boto_cfg = BotoConfig(
        connect_timeout=rustfs.connect_timeout,
        read_timeout=rustfs.read_timeout,
        retries={
            "max_attempts": 3,
            "mode": "standard",
        },
    )
    client = boto3.client(
        "s3",
        endpoint_url=rustfs.endpoint_url,
        aws_access_key_id=rustfs.access_key or None,
        aws_secret_access_key=rustfs.secret_key or None,
        region_name=rustfs.region,
        config=boto_cfg,
    )
    ensured: list[str] = []
    try:
        for bucket in buckets:
            try:
                client.head_bucket(Bucket=bucket)
            except ClientError as exc:
                error_info = exc.response.get("Error", {})
                code = str(error_info.get("Code", ""))
                status_code = int(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
                if code not in {"404", "NoSuchBucket", "NotFound"} and status_code != 404:
                    raise
                try:
                    client.create_bucket(Bucket=bucket)
                except ClientError as create_exc:
                    create_code = str(create_exc.response.get("Error", {}).get("Code", ""))
                    if create_code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                        raise
            ensured.append(bucket)
    finally:
        close_fn = getattr(client, "close", None)
        if callable(close_fn):
            close_fn()
    return ensured


async def _bootstrap_infra_async(cfg: BaseConfig) -> dict[str, Any]:
    """异步校验 Redis、RustFS 桶初始化与 OpenSearch 连通性。"""
    engine = build_async_engine(cfg.database_url)
    try:
        async with engine.connect() as conn:
            await check_database_runtime(conn)
    finally:
        await engine.dispose()

    opensearch_ok = False
    if cfg.OPENSEARCH_ENABLED:
        gateway = OpenSearchGateway.from_settings(cfg)
        try:
            opensearch_ok = await gateway.ping()
        finally:
            await gateway.close()
        if not opensearch_ok:
            raise RuntimeError(f"OpenSearch 版本、插件或索引就绪检查失败: hosts={cfg.OPENSEARCH_HOSTS}")

    buckets = (
        cfg.RUSTFS_BUCKET_RAW,
        cfg.RUSTFS_BUCKET_DOCPACK,
        cfg.RUSTFS_BUCKET_PARQUET,
    )
    rustfs = RustFSClient.from_settings(cfg)
    try:
        rustfs_ok = await rustfs.ping()
        if not rustfs_ok:
            raise RuntimeError(f"RustFS 连通性探测失败: endpoint={cfg.RUSTFS_ENDPOINT_URL}")
        if rustfs.use_local_backend:
            ensured_buckets: list[str] = []
            for bucket in buckets:
                (rustfs.local_root / bucket).mkdir(parents=True, exist_ok=True)
                ensured_buckets.append(bucket)
        else:
            ensured_buckets = await asyncio.to_thread(_ensure_s3_buckets, rustfs, buckets)
    finally:
        await rustfs.close()

    redis_ok = False
    if cfg.REDIS_ENABLED:
        redis_client = AsyncRedis.from_url(
            cfg.redis_transport_url,
            decode_responses=True,
            socket_connect_timeout=5.0,
            socket_timeout=5.0,
        )
        try:
            ping_result: Any = await redis_client.ping()
            redis_ok = bool(ping_result)
        finally:
            await redis_client.aclose()
        if not redis_ok:
            raise RuntimeError(f"Redis 连通性探测失败: {cfg.REDIS_HOST}:{cfg.REDIS_PORT}")

    return {
        "rustfs_ok": rustfs_ok,
        "buckets": ensured_buckets,
        "opensearch_ok": opensearch_ok,
        "redis_ok": redis_ok,
    }


def cmd_verify_lockfile(args: argparse.Namespace) -> int:
    """校验当前运行环境与 uv.lock 一致性，并可写出镜像构建元数据文件。"""
    uv_lock_path = Path(str(args.uv_lock)).resolve()
    metadata_arg = str(args.metadata_path or "").strip()
    metadata_path = Path(metadata_arg).resolve() if metadata_arg else None
    result = verify_installed_packages_match_uv_lock(
        uv_lock_path,
        metadata_path=metadata_path,
    )

    write_path_str = str(args.write_metadata or "").strip()
    if write_path_str:
        write_path = Path(write_path_str)
        metadata_payload = {
            "app_version": str(args.app_version or "0.1.0"),
            "git_sha": str(args.git_sha or "unknown"),
            "uv_lock_sha256": result["uv_lock_sha256"],
            "checked_count": result["checked_count"],
            "kombu_redis_driver": result["kombu_redis_driver"],
            "built_at_utc": datetime.now(tz=UTC).isoformat(),
        }
        write_path.parent.mkdir(parents=True, exist_ok=True)
        write_path.write_text(json.dumps(metadata_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        result["written_metadata"] = str(write_path)

    _write_json(result)
    return 0


def cmd_preflight(_args: argparse.Namespace) -> int:
    """执行启动安全、严格真实集成配置及锁文件/传输兼容性预检，失败时返回非零退出码。"""
    cfg = _reload_config()
    try:
        validate_startup_security(cfg)
        validate_strict_integration_config(cfg)
        lock_report = verify_installed_packages_match_uv_lock(
            BASE_DIR / "uv.lock",
            metadata_path=BUILD_METADATA_PATH if BUILD_METADATA_PATH.is_file() else None,
        )
    except Exception as exc:  # noqa: BLE001
        _write_json(
            {
                "status": "error",
                "error": str(exc),
                "env": cfg.ENV_NAME,
                "db_backend": cfg.DB_BACKEND,
                "strict_integration": cfg.KB_STRICT_INTEGRATION,
                "redis_enabled": cfg.REDIS_ENABLED,
                "rustfs_enabled": cfg.RUSTFS_ENABLED,
                "opensearch_enabled": cfg.OPENSEARCH_ENABLED,
            },
            stream=sys.stderr,
        )
        return 1

    _write_json(
        {
            "status": "ok",
            "env": cfg.ENV_NAME,
            "db_backend": cfg.DB_BACKEND,
            "strict_integration": cfg.KB_STRICT_INTEGRATION,
            "offline_strict": cfg.KB_OFFLINE_STRICT,
            "redis_enabled": cfg.REDIS_ENABLED,
            "rustfs_enabled": cfg.RUSTFS_ENABLED,
            "opensearch_enabled": cfg.OPENSEARCH_ENABLED,
            "model_gateway_configured": bool(cfg.MODEL_GATEWAY_BASE_URL),
            "vision_providers": list(cfg.KB_VISION_PROVIDERS),
            "uv_lock_sha256": lock_report["uv_lock_sha256"],
            "checked_packages_count": lock_report["checked_count"],
            "kombu_redis_driver": lock_report["kombu_redis_driver"],
        },
    )
    return 0


def cmd_bootstrap(_args: argparse.Namespace) -> int:
    """执行配置预检、Alembic 数据库迁移、RustFS 桶初始化与 OpenSearch/Redis 连通校验。"""
    cfg = _reload_config()
    validate_startup_security(cfg)
    validate_strict_integration_config(cfg)
    infra_summary = asyncio.run(_bootstrap_infra_async(cfg))
    alembic_target = _run_alembic_upgrade_head()
    _write_json(
        {
            "status": "ok",
            "db_backend": cfg.DB_BACKEND,
            "alembic_target": alembic_target,
            **infra_summary,
        },
    )
    return 0


def _poll_ingest_run(
    client: httpx.Client,
    *,
    api_base: str,
    run_uid: str,
    headers: dict[str, str],
    timeout_seconds: float,
) -> dict[str, Any]:
    """轮询指定入库执行记录直至终态成功，失败或超时抛出异常。"""
    deadline = time.monotonic() + timeout_seconds
    last_payload: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = client.get(f"{api_base}/v1/runs/{run_uid}", headers=headers)
        if resp.status_code == 200:
            body = resp.json()
            data = body.get("data") if isinstance(body, dict) else None
            if isinstance(data, dict):
                last_payload = data
                run_status = str(data.get("run_status", "")).upper()
                if run_status in RUN_SUCCESS_STATUSES:
                    return data
                if run_status in RUN_FAILURE_STATUSES:
                    err_detail = data.get("error_detail") or data.get("error_code") or data.get("error_message")
                    raise RuntimeError(f"入库执行失败: run_uid={run_uid}, run_status={run_status}, error={err_detail}")
        time.sleep(0.5)
    raise TimeoutError(f"等待入库执行超时 ({timeout_seconds}s): run_uid={run_uid}, last={last_payload}")


def _verify_retrieve_phrase(
    client: httpx.Client,
    *,
    api_base: str,
    headers: dict[str, str],
    query: str,
    expected_phrase: str,
    expected_doc_uid: str,
    expected_version: int,
    expected_build_uid: str,
    top_k: int = 8,
    timeout_seconds: float = 20.0,
) -> dict[str, Any]:
    """轮询调用 /v1/retrieve，严格校验 OpenSearch 真实后端、可见性延迟及命中证据的溯源引用标识。"""
    started = time.monotonic()
    deadline = started + timeout_seconds
    attempts = 0
    last_hit_count = 0
    last_backend = ""
    while True:
        attempts += 1
        resp = client.post(
            f"{api_base}/v1/retrieve",
            headers=headers,
            json={
                "query": query,
                "top_k": top_k,
            },
        )
        if resp.status_code != 200:
            raise RuntimeError(f"检索请求失败: status={resp.status_code}, body={resp.text}")
        body = resp.json()
        data = body.get("data", {}) if isinstance(body, dict) else {}
        meta = data.get("_meta", {}) if isinstance(data, dict) else {}
        last_backend = str(meta.get("retrieval_backend", ""))
        if last_backend != "opensearch":
            raise RuntimeError(f"检索后端不是真实 OpenSearch: expected='opensearch', actual={last_backend!r}")

        evidences = data.get("evidences", []) if isinstance(data, dict) else []
        last_hit_count = len(evidences)
        citations_by_ref = index_citations_by_ref_id(meta.get("citations"), copy_items=False)
        matched_hits = [hit for hit in evidences if isinstance(hit, dict) and expected_phrase in str(hit.get("content", ""))]
        if matched_hits:
            for hit in matched_hits:
                ref_id = str(hit.get("ref_id") or "")
                if ref_id not in citations_by_ref:
                    raise RuntimeError(f"命中证据缺少对应引用条目: query={query!r}, ref_id={ref_id!r}")
                citation = citations_by_ref[ref_id]
                if citation["doc_uid"] != expected_doc_uid:
                    raise RuntimeError(f"引用 doc_uid 不匹配: expected={expected_doc_uid!r}, actual={citation['doc_uid']!r}")
                if int(citation["doc_version"]) != expected_version:
                    raise RuntimeError(f"引用 doc_version 不匹配: expected={expected_version}, actual={citation['doc_version']!r}")
                if citation["build_uid"] != expected_build_uid:
                    raise RuntimeError(f"引用 build_uid 不匹配: expected={expected_build_uid!r}, actual={citation['build_uid']!r}")
            visibility_lag_ms = round((time.monotonic() - started) * 1000.0, 1)
            return {
                "query": query,
                "expected_phrase": expected_phrase,
                "retrieval_backend": last_backend,
                "hit_count": last_hit_count,
                "matched_hits": len(matched_hits),
                "attempts": attempts,
                "visibility_lag_ms": visibility_lag_ms,
                "doc_uid": expected_doc_uid,
                "doc_version": expected_version,
                "build_uid": expected_build_uid,
                "matched": True,
            }
        if time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    raise RuntimeError(
        f"检索结果在 {timeout_seconds}s ({attempts} 次尝试, backend={last_backend!r}) 内未命中预期短语: "
        f"query={query!r}, expected={expected_phrase!r}, hit_count={last_hit_count}",
    )


def cmd_seed_samples(args: argparse.Namespace) -> int:
    """向运行中 API 上传 PR01 固定 Markdown v1 与原生中文 PDF 样本，等待入库并验证真实 OpenSearch 检索命中。"""
    api_base = str(args.api_base).rstrip("/")
    timeout_seconds = float(args.timeout)
    trace_id = str(args.trace_id or f"pr02-seed-{uuid.uuid4().hex[:12]}")

    expected_path = BASELINE_FIXTURE_DIR / "expected_evidence.json"
    md_path = BASELINE_FIXTURE_DIR / "sample_iso27001_v1.md"
    pdf_path = BASELINE_FIXTURE_DIR / "native_chinese.pdf"
    expected: dict[str, Any] = json.loads(expected_path.read_text(encoding="utf-8"))

    scope = expected["scope"]
    md_spec = expected["markdown_sample"]
    pdf_spec = expected["pdf_sample"]

    headers = {
        "X-Tenant-ID": str(scope["tenant_id"]),
        "X-KB-ID": str(scope["authorized_kb_id"]),
        "X-Trace-ID": trace_id,
    }

    with httpx.Client(timeout=httpx.Timeout(connect=10.0, read=60.0, write=60.0, pool=10.0)) as client:
        md_resp = client.post(
            f"{api_base}/v1/documents",
            params={
                "wait_timeout_ms": 0,
            },
            headers=headers,
            json={
                "title": md_spec["title"],
                "content": md_path.read_text(encoding="utf-8"),
                "mime_type": md_spec["mime_type"],
                "client_doc_id": md_spec["client_doc_id"],
            },
        )
        if md_resp.status_code not in {200, 202}:
            raise RuntimeError(f"上传 Markdown 样本失败: status={md_resp.status_code}, body={md_resp.text}")
        md_data = md_resp.json()["data"]
        md_run_uid = str(md_data["run_uid"])
        md_run_data: dict[str, Any] | None = None
        if str(md_data.get("ingest_status", "")).upper() not in DOC_SUCCESS_STATUSES:
            md_run_data = _poll_ingest_run(
                client,
                api_base=api_base,
                run_uid=md_run_uid,
                headers=headers,
                timeout_seconds=timeout_seconds,
            )
        md_doc_uid = str(md_data["doc_uid"])
        md_build_uid = str((md_run_data or md_data)["build_uid"])
        md_version = int(md_spec["v1_expected_version"])

        pdf_resp = client.post(
            f"{api_base}/v1/documents/upload",
            params={
                "wait_timeout_ms": 0,
            },
            headers=headers,
            files={
                "file": (
                    "native_chinese.pdf",
                    pdf_path.read_bytes(),
                    pdf_spec["mime_type"],
                ),
            },
            data={
                "title": pdf_spec["title"],
                "mime_type": pdf_spec["mime_type"],
                "client_doc_id": pdf_spec["client_doc_id"],
                "vision_policy": "strict",
            },
        )
        if pdf_resp.status_code not in {200, 202}:
            raise RuntimeError(f"上传原生中文 PDF 样本失败: status={pdf_resp.status_code}, body={pdf_resp.text}")
        pdf_data = pdf_resp.json()["data"]
        pdf_run_uid = str(pdf_data["run_uid"])
        pdf_run_data: dict[str, Any] | None = None
        if str(pdf_data.get("ingest_status", "")).upper() not in DOC_SUCCESS_STATUSES:
            pdf_run_data = _poll_ingest_run(
                client,
                api_base=api_base,
                run_uid=pdf_run_uid,
                headers=headers,
                timeout_seconds=timeout_seconds,
            )
        pdf_doc_uid = str(pdf_data["doc_uid"])
        pdf_build_uid = str((pdf_run_data or pdf_data)["build_uid"])
        pdf_version = int(pdf_spec["expected_version"])

        retrieve_checks = [
            _verify_retrieve_phrase(
                client,
                api_base=api_base,
                headers=headers,
                query=str(md_spec["v1_query"]),
                expected_phrase=str(md_spec["v1_expected_phrase"]),
                expected_doc_uid=md_doc_uid,
                expected_version=md_version,
                expected_build_uid=md_build_uid,
            ),
            _verify_retrieve_phrase(
                client,
                api_base=api_base,
                headers=headers,
                query=str(pdf_spec["page_1_query"]),
                expected_phrase=str(pdf_spec["page_1_expected_phrase"]),
                expected_doc_uid=pdf_doc_uid,
                expected_version=pdf_version,
                expected_build_uid=pdf_build_uid,
            ),
            _verify_retrieve_phrase(
                client,
                api_base=api_base,
                headers=headers,
                query=str(pdf_spec["page_2_query"]),
                expected_phrase=str(pdf_spec["page_2_expected_phrase"]),
                expected_doc_uid=pdf_doc_uid,
                expected_version=pdf_version,
                expected_build_uid=pdf_build_uid,
            ),
        ]

    _write_json(
        {
            "status": "ok",
            "api_base": api_base,
            "trace_id": trace_id,
            "tenant_id": scope["tenant_id"],
            "kb_id": scope["authorized_kb_id"],
            "documents": {
                "markdown": {
                    "doc_uid": md_doc_uid,
                    "run_uid": md_run_uid,
                    "build_uid": md_build_uid,
                    "doc_version": md_version,
                    "client_doc_id": md_spec["client_doc_id"],
                },
                "pdf": {
                    "doc_uid": pdf_doc_uid,
                    "run_uid": pdf_run_uid,
                    "build_uid": pdf_build_uid,
                    "doc_version": pdf_version,
                    "client_doc_id": pdf_spec["client_doc_id"],
                },
            },
            "retrieve_checks": retrieve_checks,
        },
    )
    return 0


def _collect_worker_topology(wait_workers_seconds: float) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """在有界超时内等待全部声明队列出现存活 Worker，并同时采集活动队列与远端已注册任务表。"""
    deadline = time.monotonic() + max(0.0, wait_workers_seconds)
    active_queues_by_worker: dict[str, list[str]] = {}
    while True:
        inspector = celery_app.control.inspect(timeout=5.0)
        raw_active = inspector.active_queues() or {}
        active_queues_by_worker = {
            str(worker_name): [str(item.get("name", "")) for item in queue_items if isinstance(item, dict) and item.get("name")]
            for worker_name, queue_items in raw_active.items()
            if isinstance(queue_items, list)
        }
        covered_queues = {queue_name for queues in active_queues_by_worker.values() for queue_name in queues}
        if all(queue_name in covered_queues for queue_name in EXPECTED_TASK_QUEUES) or time.monotonic() >= deadline:
            raw_registered = inspector.registered() or {}
            registered_tasks_by_worker: dict[str, list[str]] = {
                str(worker_name): [str(task_name) for task_name in task_list if isinstance(task_name, str)]
                for worker_name, task_list in raw_registered.items()
                if isinstance(task_list, list)
            }
            return active_queues_by_worker, registered_tasks_by_worker
        time.sleep(1.0)


def cmd_probe_queues(args: argparse.Namespace) -> int:
    """检查存活 Celery Worker 队列与远端任务注册拓扑，并向全部声明队列发送脱敏探针。"""
    _reload_config()
    trace_id = str(args.trace_id or f"pr02-probe-{uuid.uuid4().hex[:12]}")
    request_id = str(args.request_id or f"req-{uuid.uuid4().hex[:12]}")
    timeout_seconds = float(args.timeout)
    wait_workers_seconds = float(args.wait_workers_seconds)
    enqueue_only = bool(args.enqueue_only)
    caller_pid = os.getpid()
    caller_host = socket.gethostname()

    sensitive_preview = {
        "query": "secret-query",
        "authorization": "Bearer secret-tok",
        "X-API-Key": "secret-api-key-val",
        "content_base64": "c2VjcmV0LWJhc2U2NC1wYXlsb2Fk",
        "presigned_url": "http://rustfs:9000/kb-raw/sample?X-Amz-Signature=deadbeef1234",
    }
    forbidden_leaks = (
        "secret-query",
        "secret-tok",
        "secret-api-key-val",
        "c2VjcmV0LWJhc2U2NC1wYXlsb2Fk",
        "deadbeef1234",
    )

    if enqueue_only:
        dispatched: dict[str, dict[str, str]] = {}
        for queue_name in EXPECTED_TASK_QUEUES:
            probe_id = f"{trace_id}-{queue_name}"
            task_id = dispatch_queue_probe(
                probe_id=probe_id,
                target_queue=queue_name,
                trace_id=trace_id,
                request_id=request_id,
                payload_preview=sensitive_preview,
            )
            dispatched[queue_name] = {
                "probe_id": probe_id,
                "task_id": str(task_id),
            }
        _write_json(
            {
                "status": "enqueued",
                "trace_id": trace_id,
                "request_id": request_id,
                "caller_host": caller_host,
                "caller_pid": caller_pid,
                "dispatched": dispatched,
            },
        )
        return 0

    active_queues_by_worker, registered_tasks_by_worker = _collect_worker_topology(wait_workers_seconds)

    topology_issues = validate_celery_topology(
        celery_app,
        active_queues_by_worker=active_queues_by_worker,
        registered_tasks_by_worker=registered_tasks_by_worker,
    )
    if topology_issues:
        _write_json(
            {
                "status": "error",
                "trace_id": trace_id,
                "active_queues_by_worker": active_queues_by_worker,
                "registered_tasks_by_worker": registered_tasks_by_worker,
                "topology_issues": topology_issues,
            },
            stream=sys.stderr,
        )
        return 1

    probe_results: dict[str, dict[str, Any]] = {}
    for queue_name in EXPECTED_TASK_QUEUES:
        probe_id = f"{trace_id}-{queue_name}"
        task_id = dispatch_queue_probe(
            probe_id=probe_id,
            target_queue=queue_name,
            trace_id=trace_id,
            request_id=request_id,
            payload_preview=sensitive_preview,
        )
        result = celery_app.AsyncResult(str(task_id)).get(timeout=timeout_seconds)
        if not isinstance(result, dict):
            raise RuntimeError(f"队列探针返回结构非法: queue={queue_name}, result={result!r}")
        if result.get("probe_id") != probe_id:
            raise RuntimeError(f"队列探针 probe_id 不匹配: expected={probe_id}, actual={result.get('probe_id')}")
        if result.get("queue") != queue_name:
            raise RuntimeError(f"队列探针 queue 不匹配: expected={queue_name}, actual={result.get('queue')}")
        worker_pid = int(result.get("worker_pid", 0) or 0)
        worker_hostname = str(result.get("worker_hostname", "") or "")
        same_host = not worker_hostname or worker_hostname == caller_host or worker_hostname.endswith(f"@{caller_host}")
        if worker_pid <= 0 or (same_host and worker_pid == caller_pid):
            raise RuntimeError(
                f"队列探针未由外部独立 Worker 执行: queue={queue_name}, worker_hostname={worker_hostname}, "
                f"worker_pid={worker_pid}, caller_host={caller_host}, caller_pid={caller_pid}",
            )
        if result.get("trace_id") != trace_id:
            raise RuntimeError(f"队列探针 trace_id 未透传: expected={trace_id}, actual={result.get('trace_id')}")
        redacted_dump = json.dumps(result.get("redacted_preview", {}), ensure_ascii=False)
        for leak in forbidden_leaks:
            if leak in redacted_dump:
                raise RuntimeError(f"队列探针日志脱敏失败，包含敏感片段: queue={queue_name}, leak={leak}")
        probe_results[queue_name] = {
            "task_id": str(task_id),
            **result,
        }

    _write_json(
        {
            "status": "ok",
            "trace_id": trace_id,
            "request_id": request_id,
            "caller_host": caller_host,
            "caller_pid": caller_pid,
            "active_queues_by_worker": active_queues_by_worker,
            "registered_tasks_by_worker": registered_tasks_by_worker,
            "topology_issues": topology_issues,
            "probes": probe_results,
        },
    )
    return 0


def cmd_queue_depth(_args: argparse.Namespace) -> int:
    """读取 Redis 中全部声明任务队列的当前积压深度（LLEN）。"""
    cfg = _reload_config()
    redis_client = Redis.from_url(cfg.redis_transport_url, decode_responses=True, socket_connect_timeout=5.0, socket_timeout=5.0)
    try:
        depths: dict[str, int] = {}
        for queue_name in EXPECTED_TASK_QUEUES:
            raw_depth: Any = redis_client.llen(queue_name)
            depths[queue_name] = int(raw_depth)
    finally:
        redis_client.close()

    _write_json(
        {
            "status": "ok",
            "queues": depths,
            "total": sum(depths.values()),
        },
    )
    return 0


def _collect_pinned_image_list(app_image: str) -> list[dict[str, str]]:
    """构造离线交付镜像清单（应用镜像 + 2 个构建基础镜像 + 4 个基础设施锁定镜像）。"""
    items = [
        {
            "role": "app",
            "image": app_image,
        },
    ]
    for role, image_ref in PINNED_BASE_AND_INFRA_IMAGES:
        items.append(
            {
                "role": role,
                "image": image_ref,
            },
        )
    return items


def _inspect_docker_image(image_ref: str) -> dict[str, Any]:
    """调用 docker image inspect 读取本地镜像 ID、摘要与大小。"""
    proc = subprocess.run(  # noqa: S603
        ["docker", "image", "inspect", image_ref],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"本地镜像缺失或不可检视: {image_ref} ({proc.stderr.strip()})")
    parsed = json.loads(proc.stdout)
    entry = parsed[0] if isinstance(parsed, list) and parsed else {}
    return {
        "image": image_ref,
        "id": str(entry.get("Id", "")),
        "repo_tags": list(entry.get("RepoTags") or []),
        "repo_digests": list(entry.get("RepoDigests") or []),
        "size_bytes": int(entry.get("Size", 0) or 0),
    }


def cmd_offline_bundle(args: argparse.Namespace) -> int:
    """检视、导出或校验加载离线镜像交付包（支持 inspect / export / load 三种模式）。"""
    mode = str(args.mode)
    output_dir = Path(str(args.output_dir)).resolve()
    app_image = str(args.app_image or os.getenv("RAGPRO_APP_IMAGE", "loom-rag:pr20-local"))
    pinned_images = _collect_pinned_image_list(app_image)
    if args.with_qdrant:
        pinned_images.append({"role": "qdrant", "image": "mirror.gcr.io/qdrant/qdrant@sha256:53d8c371bc3ae99e4353897ee594bfcfab7f72c4925f74471ebb34d9f6103a3e"})
    archive_name = "ragpro-pr20-images.tar"
    manifest_name = "images.manifest.json"
    checksum_name = "SHA256SUMS"
    deployment_files = ("docker-compose.yml", ".env.compose.example")

    if mode == "inspect":
        inspected = [
            {
                "role": item["role"],
                **_inspect_docker_image(item["image"]),
            }
            for item in pinned_images
        ]
        _write_json(
            {
                "status": "ok",
                "mode": "inspect",
                "image_count": len(inspected),
                "images": inspected,
            },
        )
        return 0

    if mode == "export":
        output_dir.mkdir(parents=True, exist_ok=True)
        inspected = [
            {
                "role": item["role"],
                **_inspect_docker_image(item["image"]),
            }
            for item in pinned_images
        ]
        archive_path = output_dir / archive_name
        image_refs = [item["image"] for item in pinned_images]
        subprocess.run(  # noqa: S603
            ["docker", "save", "-o", str(archive_path), *image_refs],  # noqa: S607
            check=True,
        )
        manifest_path = output_dir / manifest_name
        manifest_payload = {
            "generated_at_utc": datetime.now(tz=UTC).isoformat(),
            "archive": archive_name,
            "images": inspected,
        }
        manifest_path.write_text(json.dumps(manifest_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        archive_sha = _sha256_file(archive_path)
        for filename in deployment_files:
            shutil.copyfile(BASE_DIR / filename, output_dir / filename)
        checksums = {archive_name: archive_sha}
        for filename in (manifest_name, *deployment_files):
            checksums[filename] = _sha256_file(output_dir / filename)
        checksum_path = output_dir / checksum_name
        checksum_path.write_text("".join(f"{digest}  {name}\n" for name, digest in checksums.items()), encoding="utf-8")
        _write_json(
            {
                "status": "ok",
                "mode": "export",
                "output_dir": str(output_dir),
                "archive": str(archive_path),
                "archive_sha256": archive_sha,
                "manifest": str(manifest_path),
                "checksum_file": str(checksum_path),
                "image_count": len(inspected),
            },
        )
        return 0

    if mode == "load":
        checksum_path = output_dir / checksum_name
        if not checksum_path.is_file():
            raise FileNotFoundError(f"离线镜像包缺少校验文件: {checksum_path}")
        required = {archive_name, manifest_name, *deployment_files}
        verified_files: dict[str, str] = {}
        for line in checksum_path.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            parts = stripped.split(None, 1)
            if len(parts) != 2:
                raise RuntimeError(f"SHA256SUMS 行格式非法: {stripped!r}")
            expected_sha, filename = parts[0].strip().lower(), parts[1].strip()
            if filename not in required or filename in verified_files:
                raise RuntimeError(f"SHA256SUMS 文件名非法或重复: {filename}")
            target_file = output_dir / filename
            if not target_file.is_file():
                raise FileNotFoundError(f"离线镜像包缺少文件: {target_file}")
            actual_sha = _sha256_file(target_file)
            if actual_sha != expected_sha:
                raise RuntimeError(f"文件 SHA-256 校验失败: {filename} (expected={expected_sha}, actual={actual_sha})")
            verified_files[filename] = actual_sha

        archive_path = output_dir / archive_name
        if set(verified_files) != required:
            raise RuntimeError(f"SHA256SUMS 未覆盖全部交付文件: {sorted(required - verified_files.keys())}")
        manifest = json.loads((output_dir / manifest_name).read_text(encoding="utf-8"))
        images = manifest["images"]
        if manifest["archive"] != archive_name or len(images) != len(pinned_images):
            raise RuntimeError("离线归档或镜像数量不匹配")
        for expected, image in zip(pinned_images, images, strict=True):
            if image["role"] != expected["role"] or image["image"] != expected["image"] or not re.fullmatch(r"sha256:[0-9a-f]{64}", image["id"]):
                raise RuntimeError(f"离线镜像清单不匹配: {expected['role']}")

        subprocess.run(  # noqa: S603
            ["docker", "load", "-i", str(archive_path)],  # noqa: S607
            check=True,
        )
        for image in images:
            if _inspect_docker_image(image["image"])["id"] != image["id"]:
                raise RuntimeError(f"加载后的镜像 ID 不匹配: {image['role']}")
        _write_json(
            {
                "status": "ok",
                "mode": "load",
                "output_dir": str(output_dir),
                "verified_files": verified_files,
            },
        )
        return 0

    raise ValueError(f"不支持的 offline-bundle 模式: {mode}")


class _ConsoleAssetParser(HTMLParser):
    """解析控制台 HTML 中的脚本、样式与资源链接，用于离线零外链检查。"""

    def __init__(self) -> None:
        """初始化本地资源与外部 CDN 链接收集容器。"""
        super().__init__()
        self.asset_urls: list[str] = []
        self.external_urls: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """记录 script/link 标签引用的静态资源路径与潜在外网 CDN 链接。"""
        attr_map = {k.lower(): (v or "").strip() for k, v in attrs}
        lower_tag = tag.lower()
        ref = ""
        if lower_tag == "script":
            ref = attr_map.get("src", "")
        elif lower_tag == "link":
            rel = attr_map.get("rel", "").lower()
            if any(token in rel for token in ("stylesheet", "modulepreload", "preload", "icon")):
                ref = attr_map.get("href", "")
        if not ref or ref.startswith(("data:", "blob:")):
            return
        if ref.startswith(("http://", "https://", "//")):
            self.external_urls.append(ref)
        else:
            self.asset_urls.append(ref)


def _discover_chromium_binary(explicit_bin: str = "") -> str:
    """按显式参数、环境变量、Playwright 本地缓存与系统 PATH 发现无头 Chromium 可执行文件。"""
    candidates: list[Path] = []
    if explicit_bin.strip():
        candidates.append(Path(explicit_bin.strip()))
    env_bin = os.getenv("CHROME_BIN", "").strip()
    if env_bin:
        candidates.append(Path(env_bin))

    cache_roots = [
        Path.home() / ".cache" / "ms-playwright",
    ]
    seen_roots: set[Path] = set()
    for root in cache_roots:
        if root in seen_roots or not root.is_dir():
            continue
        seen_roots.add(root)
        candidates.extend(sorted(root.glob("chromium-*/chrome-linux64/chrome"), reverse=True))
        candidates.extend(sorted(root.glob("chromium_headless_shell-*/chrome-headless-shell-linux64/chrome-headless-shell"), reverse=True))

    for name in ("chromium", "chromium-browser", "google-chrome", "google-chrome-stable"):
        resolved = shutil.which(name)
        if resolved:
            candidates.append(Path(resolved))

    for candidate in candidates:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    raise RuntimeError("未找到可用的无头 Chromium 浏览器（请通过 --chrome-bin 或 CHROME_BIN 指定）")


def _extract_root_inner_html(dumped_dom: str) -> str:
    """从 Chromium --dump-dom 输出中提取 <div id='root'> 内部渲染内容。"""
    match = re.search(r"<div\b[^>]*\bid=[\"']root[\"'][^>]*>(.*?)</div>\s*(?:<script|</body>)", dumped_dom, flags=re.IGNORECASE | re.DOTALL)
    if match:
        return match.group(1).strip()
    fallback = re.search(r"<div\b[^>]*\bid=[\"']root[\"'][^>]*>(.*)", dumped_dom, flags=re.IGNORECASE | re.DOTALL)
    if fallback:
        return fallback.group(1).strip()
    return ""


def cmd_verify_console_browser(args: argparse.Namespace) -> int:
    """校验离线静态控制台资源零外链及无头 Chromium DOM 水合渲染。"""
    url = str(args.url)
    parsed_url = urlparse(url)
    origin = f"{parsed_url.scheme}://{parsed_url.netloc}"

    with httpx.Client(timeout=httpx.Timeout(connect=10.0, read=20.0, write=10.0, pool=10.0), follow_redirects=True) as client:
        index_resp = client.get(url)
        if index_resp.status_code != 200 or not index_resp.text.strip():
            raise RuntimeError(f"控制台入口不可用: url={url}, status={index_resp.status_code}")

        parser = _ConsoleAssetParser()
        parser.feed(index_resp.text)
        if parser.external_urls:
            raise RuntimeError(f"控制台 HTML 包含禁止的外网 CDN 资源引用: {parser.external_urls}")

        checked_assets: list[dict[str, Any]] = []
        for asset_ref in dict.fromkeys(parser.asset_urls):
            asset_url = urljoin(url if url.endswith("/") else f"{url}/", asset_ref) if not asset_ref.startswith("/") else f"{origin}{asset_ref}"
            asset_resp = client.get(asset_url)
            if asset_resp.status_code != 200 or not asset_resp.content:
                raise RuntimeError(f"控制台本地静态资源加载失败: url={asset_url}, status={asset_resp.status_code}, bytes={len(asset_resp.content)}")
            checked_assets.append(
                {
                    "url": asset_url,
                    "status": asset_resp.status_code,
                    "bytes": len(asset_resp.content),
                },
            )
        if not checked_assets:
            raise RuntimeError(f"控制台入口未发现本地打包静态资源: url={url}")

    chrome_bin = _discover_chromium_binary(str(args.chrome_bin or ""))
    proc = subprocess.run(  # noqa: S603
        [
            chrome_bin,
            "--headless",
            "--disable-gpu",
            "--no-sandbox",
            "--virtual-time-budget=4000",
            "--dump-dom",
            url,
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"无头 Chromium 渲染失败 (exit={proc.returncode}): {proc.stderr.strip()[:500]}")

    root_inner = _extract_root_inner_html(proc.stdout)
    root_text = re.sub(r"<[^>]+>", " ", root_inner)
    root_text = re.sub(r"\s+", " ", root_text).strip()
    if len(root_inner) < 64 or not root_text:
        raise RuntimeError(f"控制台 #root 未完成前端水合渲染: root_inner_length={len(root_inner)}, sample={root_inner[:200]!r}")

    _write_json(
        {
            "status": "ok",
            "url": url,
            "chrome_bin": chrome_bin,
            "external_cdn_refs": parser.external_urls,
            "assets_checked_count": len(checked_assets),
            "assets": checked_assets,
            "root_inner_length": len(root_inner),
            "root_text_preview": root_text[:120],
            "hydrated": True,
        },
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """构建 PR02 运行时管理命令行解析器。"""
    parser = argparse.ArgumentParser(
        prog="pr02_runtime.py",
        description="RAG-Pro PR02 运行环境预检、锁文件校验、离线镜像包、初始化、样本冒烟、浏览器校验与队列探针脚本",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    p_verify_lock = subparsers.add_parser("verify-lockfile", help="校验已安装运行时包与 uv.lock 及传输驱动一致性")
    p_verify_lock.add_argument("--uv-lock", default=str(BASE_DIR / "uv.lock"), help="uv.lock 文件路径")
    p_verify_lock.add_argument("--metadata-path", default="", help="可选既有 BUILD_METADATA.json 校验路径")
    p_verify_lock.add_argument("--write-metadata", default="", help="可选写出 BUILD_METADATA.json 的目标路径")
    p_verify_lock.add_argument("--git-sha", default="unknown", help="写入构建元数据的 Git 提交 SHA")
    p_verify_lock.add_argument("--app-version", default="0.1.0", help="写入构建元数据的应用版本号")
    p_verify_lock.set_defaults(func=cmd_verify_lockfile)

    p_preflight = subparsers.add_parser("preflight", help="校验启动安全、严格真实集成配置及锁文件一致性")
    p_preflight.set_defaults(func=cmd_preflight)

    p_bootstrap = subparsers.add_parser("bootstrap", help="执行迁移、RustFS 建桶与 OpenSearch/Redis 连通校验")
    p_bootstrap.set_defaults(func=cmd_bootstrap)

    p_seed = subparsers.add_parser("seed-samples", help="上传 PR01 基线样本并验证真实 OpenSearch 检索命中")
    p_seed.add_argument("--api-base", default="http://127.0.0.1:28080", help="API 服务地址")
    p_seed.add_argument("--trace-id", default="", help="可选链路追踪 ID")
    p_seed.add_argument("--timeout", type=float, default=60.0, help="等待异步入库完成超时秒数")
    p_seed.set_defaults(func=cmd_seed_samples)

    p_probe = subparsers.add_parser("probe-queues", help="校验 Worker 拓扑与远端注册并逐队列派发脱敏探针")
    p_probe.add_argument("--trace-id", default="", help="链路追踪 ID")
    p_probe.add_argument("--request-id", default="", help="可选请求 ID")
    p_probe.add_argument("--timeout", type=float, default=30.0, help="等待探针结果超时秒数")
    p_probe.add_argument("--wait-workers-seconds", type=float, default=30.0, help="等待三队列 Worker 上线超时秒数")
    p_probe.add_argument("--enqueue-only", action="store_true", help="仅向三队列入队探针而不等待消费结果")
    p_probe.set_defaults(func=cmd_probe_queues)

    p_depth = subparsers.add_parser("queue-depth", help="查询 Redis 三队列当前 LLEN 深度")
    p_depth.set_defaults(func=cmd_queue_depth)

    p_bundle = subparsers.add_parser("offline-bundle", help="检视、导出或校验加载离线镜像包")
    p_bundle.add_argument("--mode", choices=["inspect", "export", "load"], required=True, help="操作模式")
    p_bundle.add_argument("--output-dir", default="./offline-bundle", help="离线包目录")
    p_bundle.add_argument("--app-image", default="", help="应用镜像引用（默认取 RAGPRO_APP_IMAGE 或 loom-rag:pr20-local）")
    p_bundle.add_argument("--with-qdrant", action="store_true", help="包含分离部署的 Qdrant 镜像")
    p_bundle.set_defaults(func=cmd_offline_bundle)

    p_browser = subparsers.add_parser("verify-console-browser", help="验证离线控制台零外链静态资源与无头 Chromium 渲染")
    p_browser.add_argument("--url", default="http://127.0.0.1:28080/console/", help="控制台 URL")
    p_browser.add_argument("--chrome-bin", default="", help="可选无头 Chromium 可执行文件路径")
    p_browser.set_defaults(func=cmd_verify_console_browser)

    return parser


def main(argv: list[str] | None = None) -> int:
    """命令行主入口。"""
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
