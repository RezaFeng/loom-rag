# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:05:00
# @Author  : yangyuexiong
# @File    : config.py
"""应用配置定义与多环境加载。"""

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote

from pydantic import PrivateAttr
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.enums import AuthMode, Environment

BASE_DIR = Path(__file__).resolve().parents[2]
DEFAULT_ENV = Environment.DEVELOPMENT.value
ENV_FILE_ENV_VAR = "ENV_FILE"
ENV_FILE_MAP = {
    Environment.DEVELOPMENT.value: ".env.development",
    Environment.TEST.value: ".env.test",
    Environment.STAGING.value: ".env.staging",
    Environment.PRODUCTION.value: ".env.production",
}


def normalize_env(env: str | None) -> str:
    """将环境名称或别名规范化为受支持的配置环境。"""
    value = (env or "").strip().lower()
    mapping = {
        "dev": Environment.DEVELOPMENT.value,
        "development": Environment.DEVELOPMENT.value,
        "test": Environment.TEST.value,
        "testing": Environment.TEST.value,
        "prod": Environment.PRODUCTION.value,
        "production": Environment.PRODUCTION.value,
        "stage": Environment.STAGING.value,
        "staging": Environment.STAGING.value,
    }
    return mapping.get(value, value or DEFAULT_ENV)


def resolve_env_files(env_name: str) -> list[Path]:
    """按优先级装载环境配置，开发者本地配置最后覆盖。"""
    if env_name not in ENV_FILE_MAP:
        raise ValueError(f"不支持的运行环境 ENV: {env_name}")

    paths: list[Path] = []

    explicit = os.getenv(ENV_FILE_ENV_VAR)
    if explicit:
        explicit_path = Path(explicit)
        if not explicit_path.is_absolute():
            explicit_path = BASE_DIR / explicit_path
        if not explicit_path.exists():
            raise FileNotFoundError(f"{ENV_FILE_ENV_VAR} 指定的文件不存在: {explicit_path}")
        paths.append(explicit_path)

    base_env = BASE_DIR / ".env"
    if base_env.exists():
        paths.append(base_env)

    env_specific = BASE_DIR / ENV_FILE_MAP[env_name]
    if env_specific.exists():
        paths.append(env_specific)

    local_env = BASE_DIR / ".env.development.local"
    if env_name == Environment.DEVELOPMENT.value and local_env.exists():
        paths.append(local_env)

    return paths


@dataclass(frozen=True)
class ServiceCredential:
    """服务令牌绑定的不可变租户、主体身份、角色与知识库授权凭据。"""

    tenant_id: str
    authorized_kb_ids: tuple[str, ...]
    allow_historical: bool = False
    kb_id: str | None = None
    principal_id: str | None = None
    role: str = "admin"


class BaseConfig(BaseSettings):
    """应用全局配置模型，参数按前缀分组顺序声明。"""

    model_config = SettingsConfigDict(
        env_file_encoding="utf-8",
        extra="ignore",
    )

    DOCS_TITLE: str = "Loom RAG 企业知识库服务"
    DOCS_DESCRIPTION: str = "企业级外部多模态知识库引擎 API"
    DOCS_SUMMARY: str = "可编排文档解析、混合检索与版本生命周期治理"
    DOCS_VERSION: str = "0.1.0"
    DOCS_OPENAPI_URL: str = "/openapi.json"
    DOCS_ENABLE: bool = True

    APP_NAME: str = "loom-rag"
    ENV: str = Environment.DEVELOPMENT.value
    SECRET_KEY: str = ""
    DEBUG: bool = False
    RUN_HOST: str = "127.0.0.1"
    RUN_PORT: int = 8080

    ALLOW_ORIGINS: list[str] = ["*"]
    ALLOW_CREDENTIALS: bool = False
    ALLOW_METHODS: list[str] = ["*"]
    ALLOW_HEADERS: list[str] = ["*"]

    DB_BACKEND: str = "sqlite"
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20
    DB_POOL_TIMEOUT_SECONDS: int = 30
    DB_POOL_RECYCLE_SECONDS: int = 3600

    POSTGRESQL_HOSTNAME: str = "127.0.0.1"
    POSTGRESQL_USERNAME: str = "postgres"
    POSTGRESQL_PASSWORD: str = ""
    POSTGRESQL_PORT: int = 5432
    POSTGRESQL_DATABASE: str = "loom_rag"

    SQLITE_DATABASE: str = "loom_rag.db"

    REDIS_HOST: str = "127.0.0.1"
    REDIS_PORT: int = 6379
    REDIS_PWD: str = ""
    REDIS_DB: int = 0
    REDIS_ENABLED: bool = False
    DECODE_RESPONSES: bool = True

    CELERY_BROKER_URL: str | None = None
    CELERY_RESULT_BACKEND: str | None = None
    CELERY_TASK_QUEUE: str = "maintenance"

    SENSITIVE_HEADERS: str = "authorization,cookie,set-cookie,x-api-key"

    KB_DEFAULT_TENANT_ID: str = "default-tenant"
    KB_DEFAULT_KB_ID: str = "default-kb"
    KB_OFFLINE_STRICT: bool = True
    KB_LLM_TAGGING_ENABLED: bool = False
    KB_ENABLE_CONSOLE: bool = True
    KB_MAX_CONCURRENT_UPLOADS: int = 4
    KB_BULK_MAX_PENDING_PER_TENANT: int = 10000
    KB_BULK_ADMISSION_LEASE_SECONDS: int = 300
    KB_BULK_ADMISSION_RETRY_SECONDS: int = 5
    KB_INGEST_TOTAL_SLOTS: int = 4
    KB_INGEST_RESERVED_P1_SLOTS: int = 1
    KB_INGEST_P2_STARVATION_AGE_SECONDS: int = 60
    KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS: float = 10.0
    KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS: float = 3600.0
    KB_MAX_UPLOAD_BYTES: int = 104857600
    KB_MULTIPART_OVERHEAD_BYTES: int = 2097152
    KB_MAX_INLINE_JSON_BYTES: int = 10485760
    KB_UPLOAD_TEMP_DIR: str = str(Path(tempfile.gettempdir()) / "loom-rag")
    KB_TEMP_DISK_BUDGET_BYTES: int = 536870912
    KB_DEFAULT_WAIT_TIMEOUT_MS: int = 0
    KB_MAX_WAIT_TIMEOUT_MS: int = 60000
    KB_UPLOAD_MIN_BANDWIDTH_BPS: int = 131072
    KB_UPLOAD_STALL_TIMEOUT_SECONDS: float = 30.0
    KB_RAW_OBJECT_LEASE_GRACE_SECONDS: int = 120
    KB_VISION_PROVIDERS: list[str] = []
    KB_CONSOLE_DIST_DIR: str = "web/dist"
    KB_STRICT_INTEGRATION: bool = False

    VECTOR_DEFAULT_PROVIDER: str = "qdrant"
    QDRANT_ENABLED: bool = False
    QDRANT_URL: str = ""
    QDRANT_API_KEY: str = ""
    QDRANT_TIMEOUT_SECONDS: int = 10
    QDRANT_GRPC_PORT: int = 6334
    QDRANT_PREFER_GRPC: bool = True

    RUSTFS_ENDPOINT_URL: str = "http://127.0.0.1:9000"
    RUSTFS_ACCESS_KEY: str = ""
    RUSTFS_SECRET_KEY: str = ""
    RUSTFS_REGION: str = "cn-north-1"
    RUSTFS_BUCKET_RAW: str = "kb-raw"
    RUSTFS_BUCKET_DOCPACK: str = "kb-docpack"
    RUSTFS_BUCKET_PARQUET: str = "kb-parquet"
    RUSTFS_MAX_POOL_CONNECTIONS: int = 32
    RUSTFS_ENABLED: bool = False
    RUSTFS_LOCAL_DIR: str = ".loom_storage"

    MODEL_GATEWAY_BASE_URL: str = ""
    MODEL_GATEWAY_API_KEY: str = ""
    MODEL_LLM_NAME: str = ""
    MODEL_LLM_TAGGING_NAME: str = ""
    MODEL_CHAT_CANDIDATES: list[str] = []
    VISION_PADDLEOCR_BASE_URL: str = ""
    VISION_PADDLEOCR_API_KEY: str = ""
    VISION_PADDLEOCR_MODEL: str = ""
    VISION_PADDLEOCR_TIMEOUT_SECONDS: float = 120.0
    VISION_PADDLEOCR_MAX_BATCH_PAGES: int = 8
    VISION_MINERU_BASE_URL: str = ""
    VISION_MINERU_API_KEY: str = ""
    VISION_MINERU_MODEL: str = ""
    VISION_MINERU_TIMEOUT_SECONDS: float = 120.0
    VISION_QWEN_VLM_BASE_URL: str = ""
    VISION_QWEN_VLM_API_KEY: str = ""
    VISION_QWEN_VLM_MODEL: str = ""
    VISION_QWEN_VLM_TIMEOUT_SECONDS: float = 60.0
    MODEL_VISION_MAX_PAGES_PER_DOC: int = 500
    MODEL_VISION_MAX_ELEMENTS_PER_DOC: int = 48
    MODEL_VISION_MAX_VLM_ELEMENTS_PER_DOC: int = 24
    MODEL_EMBEDDING_NAME: str = ""
    MODEL_EMBEDDING_DIMENSIONS: int = 1024
    MODEL_EMBEDDING_QUERY_INSTRUCTION: str = ""
    MODEL_RERANKER_NAME: str = ""
    MODEL_CONNECT_TIMEOUT_SECONDS: float = 3.0
    MODEL_READ_TIMEOUT_SECONDS: float = 30.0
    MODEL_RERANK_TIMEOUT_MS: int = 450

    QOS_TOTAL_WEIGHT_CAPACITY: int = 32
    QOS_RESERVED_P0_WEIGHT: int = 8
    QOS_RESERVED_P1_WEIGHT: int = 8
    QOS_LEASE_TTL_SECONDS: int = 60
    QOS_MODEL_POOL: str = "default"
    QOS_MODEL_POOLS: dict[str, str] = {}
    QOS_REDIS_RECOVERY_SECONDS: float = 120.0
    QOS_SHORT_WAIT_SECONDS: float = 0.25
    QOS_DAY_START_HOUR: int = 8
    QOS_DAY_END_HOUR: int = 20
    QOS_RTT_INFLATION_FACTOR: float = 2.5
    QOS_CIRCUIT_FAILURE_THRESHOLD: int = 5
    QOS_CIRCUIT_RECOVERY_SECONDS: float = 30.0

    EXECUTOR_SYNC_MAX_WORKERS: int = 32
    EXECUTOR_BULK_SYNC_MAX_WORKERS: int = 16

    AUTH_MODE: AuthMode = AuthMode.DEV_PASSTHROUGH
    AUTH_GATEWAY_TOKEN: str = ""
    AUTH_SERVICE_CREDENTIALS_JSON: str = ""
    AUTH_GATEWAY_HMAC_SECRET: str = ""
    AUTH_CLOCK_SKEW_SECONDS: int = 300

    WEBHOOK_HMAC_SECRET: str = ""
    MCP_CURSOR_SECRET: str = ""

    _service_credentials_cache: tuple[str, dict[str, ServiceCredential], dict[str, tuple[str, ServiceCredential]]] | None = PrivateAttr(default=None)

    @property
    def ENV_NAME(self) -> str:
        """返回当前环境的规范名称。"""
        return normalize_env(self.ENV)

    def configured_vision_providers(self) -> list[str]:
        """根据独立视觉算子配置与 KB_VISION_PROVIDERS 汇总当前启用的视觉提供方名称列表。"""
        names: list[str] = []
        if self.VISION_PADDLEOCR_BASE_URL.strip():
            names.append("paddleocr")
        if self.VISION_MINERU_BASE_URL.strip():
            names.append("mineru")
        if self.VISION_QWEN_VLM_BASE_URL.strip():
            names.append("qwen_vlm")
        for item in self.KB_VISION_PROVIDERS:
            name = str(item).strip().lower()
            if name and name not in names:
                names.append(name)
        return names

    @property
    def IS_DEV(self) -> bool:
        """判断当前是否为开发环境。"""
        return self.ENV_NAME == Environment.DEVELOPMENT.value

    @property
    def IS_TEST(self) -> bool:
        """判断当前是否为测试环境。"""
        return self.ENV_NAME == Environment.TEST.value

    @property
    def IS_STAGING(self) -> bool:
        """判断当前是否为预发布环境。"""
        return self.ENV_NAME == Environment.STAGING.value

    @property
    def IS_PROD(self) -> bool:
        """判断当前是否为生产环境。"""
        return self.ENV_NAME == Environment.PRODUCTION.value

    @property
    def MASK_SENSITIVE_HEADERS(self) -> bool:
        """判断日志中是否屏蔽敏感请求头。"""
        return True

    @property
    def sensitive_header_set(self) -> set[str]:
        """解析敏感请求头名称集合。"""
        return {item.strip().lower() for item in self.SENSITIVE_HEADERS.split(",") if item.strip()}

    @property
    def redis_url(self) -> str:
        """构建包含解码选项的 Redis 连接地址。"""
        auth = f":{quote(self.REDIS_PWD, safe='')}@" if self.REDIS_PWD else ""
        return f"redis://{auth}{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}?decode_responses={self.DECODE_RESPONSES}"

    @property
    def redis_transport_url(self) -> str:
        """构建供 Celery 使用的 Redis 传输地址。"""
        auth = f":{quote(self.REDIS_PWD, safe='')}@" if self.REDIS_PWD else ""
        return f"redis://{auth}{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}"

    @property
    def celery_broker_url(self) -> str:
        """返回显式配置或基于 Redis 的任务代理地址。"""
        return self.CELERY_BROKER_URL or self.redis_transport_url

    @property
    def celery_result_backend(self) -> str:
        """返回显式配置或基于 Redis 的任务结果存储地址。"""
        return self.CELERY_RESULT_BACKEND or self.redis_transport_url

    @property
    def pg_async_url(self) -> str:
        """构建 PostgreSQL 异步连接地址。"""
        return (
            f"postgresql+asyncpg://{self.POSTGRESQL_USERNAME}:{quote(self.POSTGRESQL_PASSWORD, safe='')}"
            f"@{self.POSTGRESQL_HOSTNAME}:{self.POSTGRESQL_PORT}/{self.POSTGRESQL_DATABASE}"
        )

    @property
    def sqlite_async_url(self) -> str:
        """构建 SQLite 异步连接地址。"""
        if self.SQLITE_DATABASE == ":memory:":
            return "sqlite+aiosqlite:///:memory:"
        path = Path(self.SQLITE_DATABASE).expanduser()
        if not path.is_absolute():
            path = BASE_DIR / path
        return f"sqlite+aiosqlite:///{path}"

    @property
    def database_url(self) -> str:
        """根据数据库后端配置返回异步数据库连接串。"""
        backend = (self.DB_BACKEND or "sqlite").strip().lower()
        if backend in ("postgresql", "postgres", "opengauss"):
            return self.pg_async_url
        if backend == "sqlite":
            return self.sqlite_async_url
        raise ValueError(f"不支持的数据库后端 DB_BACKEND: {backend}")

    def _load_service_credentials_cache(self) -> tuple[dict[str, ServiceCredential], dict[str, tuple[str, ServiceCredential]]]:
        """按当前 AUTH_SERVICE_CREDENTIALS_JSON 解析并缓存明文映射与 SHA-256 索引。"""
        raw_source = self.AUTH_SERVICE_CREDENTIALS_JSON
        cached = self._service_credentials_cache
        if cached is not None and cached[0] == raw_source:
            return cached[1], cached[2]

        raw = raw_source.strip()
        if not raw:
            empty_creds: dict[str, ServiceCredential] = {}
            empty_index: dict[str, tuple[str, ServiceCredential]] = {}
            self._service_credentials_cache = (raw_source, empty_creds, empty_index)
            return empty_creds, empty_index
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("AUTH_SERVICE_CREDENTIALS_JSON 不是合法的 JSON 字符串") from exc

        if not isinstance(payload, dict):
            raise ValueError("AUTH_SERVICE_CREDENTIALS_JSON 必须是 JSON 对象映射")

        credentials: dict[str, ServiceCredential] = {}
        sha256_index: dict[str, tuple[str, ServiceCredential]] = {}
        for token_key, entry in payload.items():
            if not isinstance(token_key, str) or not token_key.strip():
                raise ValueError("AUTH_SERVICE_CREDENTIALS_JSON 中的服务令牌键必须为非空字符串")
            if not isinstance(entry, dict):
                raise ValueError("AUTH_SERVICE_CREDENTIALS_JSON 中的每项凭据必须为 JSON 对象")

            raw_tenant = entry.get("tenant_id")
            if not isinstance(raw_tenant, str) or not raw_tenant.strip() or len(raw_tenant.strip()) > 64:
                raise ValueError("服务凭据 tenant_id 必须为 1~64 字符的非空字符串")
            tenant_id = raw_tenant.strip()

            raw_kbs = entry.get("authorized_kb_ids")
            if not isinstance(raw_kbs, list) or not raw_kbs:
                raise ValueError("服务凭据 authorized_kb_ids 必须为非空字符串列表")
            deduped_kbs: list[str] = []
            seen_kbs: set[str] = set()
            for kb_item in raw_kbs:
                if not isinstance(kb_item, str) or not kb_item.strip() or len(kb_item.strip()) > 64:
                    raise ValueError("服务凭据 authorized_kb_ids 元素必须为 1~64 字符的非空字符串")
                cleaned_kb = kb_item.strip()
                if cleaned_kb not in seen_kbs:
                    seen_kbs.add(cleaned_kb)
                    deduped_kbs.append(cleaned_kb)

            raw_allow_historical = entry.get("allow_historical", False)
            if not isinstance(raw_allow_historical, bool):
                raise ValueError("服务凭据 allow_historical 必须为布尔值")

            raw_kb_id = entry.get("kb_id")
            kb_id: str | None = None
            if raw_kb_id is not None:
                if not isinstance(raw_kb_id, str) or not raw_kb_id.strip() or len(raw_kb_id.strip()) > 64:
                    raise ValueError("服务凭据 kb_id 必须为 1~64 字符的非空字符串")
                kb_id = raw_kb_id.strip()
                if kb_id not in seen_kbs:
                    raise ValueError("服务凭据 kb_id 必须包含在 authorized_kb_ids 中")

            cleaned_token = token_key.strip()
            token_digest = hashlib.sha256(cleaned_token.encode("utf-8")).hexdigest()

            raw_principal_id = entry.get("principal_id")
            if raw_principal_id is not None:
                if not isinstance(raw_principal_id, str) or not raw_principal_id.strip() or len(raw_principal_id.strip()) > 64:
                    raise ValueError("服务凭据 principal_id 必须为 1~64 字符的非空字符串")
                principal_id = raw_principal_id.strip()
            else:
                principal_id = f"svc-{token_digest[:12]}"

            raw_role = entry.get("role", entry.get("scope", "admin"))
            if not isinstance(raw_role, str) or not raw_role.strip() or len(raw_role.strip()) > 32:
                raise ValueError("服务凭据 role/scope 必须为 1~32 字符的非空字符串")
            role = raw_role.strip().lower()

            cred = ServiceCredential(
                tenant_id=tenant_id,
                authorized_kb_ids=tuple(deduped_kbs),
                allow_historical=raw_allow_historical,
                kb_id=kb_id,
                principal_id=principal_id,
                role=role,
            )
            credentials[cleaned_token] = cred
            sha256_index[token_digest] = (cleaned_token, cred)

        self._service_credentials_cache = (raw_source, credentials, sha256_index)
        return credentials, sha256_index

    def parse_service_credentials(self) -> dict[str, ServiceCredential]:
        """解析 AUTH_SERVICE_CREDENTIALS_JSON 为强类型服务凭据映射。

        Returns:
            以服务令牌为键、ServiceCredential 为值的字典；配置为空时返回空字典。

        Raises:
            ValueError: 当 JSON 格式非法或凭据字段不满足契约时抛出。
        """
        credentials, _ = self._load_service_credentials_cache()
        return credentials

    def get_service_credentials_sha256_index(self) -> dict[str, tuple[str, ServiceCredential]]:
        """返回预计算的静态服务凭据 SHA-256 索引（token_sha256 -> (明文令牌, 凭据)）。"""
        _, sha256_index = self._load_service_credentials_cache()
        return sha256_index


@lru_cache
def get_config() -> BaseConfig:
    """按当前环境变量装载并缓存应用配置。"""
    env_name = normalize_env(os.getenv("FAST_API_ENV") or os.getenv("ENV"))
    env_files = resolve_env_files(env_name)
    return BaseConfig(_env_file=env_files if env_files else None)
