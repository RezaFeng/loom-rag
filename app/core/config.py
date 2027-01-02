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
from typing import Any
from urllib.parse import quote

from pydantic.fields import FieldInfo
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict

from app.core.enums import AuthMode, Environment

BASE_DIR = Path(__file__).resolve().parents[2]
DEFAULT_ENV = Environment.DEVELOPMENT.value
ENV_FILE_ENV_VAR = "ENV_FILE"
SUPPORTED_ENVS: frozenset[str] = frozenset(env.value for env in Environment)

_PROTECTED_ENV_PRESET: dict[str, Any] = {
    "RUN_HOST": "0.0.0.0",  # noqa: S104
    "ALLOW_ORIGINS": [],
    "ALLOW_METHODS": ["GET", "POST", "PUT", "DELETE"],
    "DB_BACKEND": "postgresql",
    "POSTGRESQL_HOSTNAME": "postgres",
    "REDIS_HOST": "redis",
    "KB_ENABLE_CONSOLE": False,
    "QDRANT_URL": "http://qdrant:6333",
    "RUSTFS_ENDPOINT_URL": "http://rustfs:9000",
    "AUTH_MODE": AuthMode.SERVICE_TOKEN,
}

ENV_PRESETS: dict[str, dict[str, Any]] = {
    Environment.DEVELOPMENT.value: {
        "SECRET_KEY": "dev-only-secret-key",
    },
    Environment.TEST.value: {
        "SECRET_KEY": "test-only-secret-key",
        "RUN_PORT": 8081,
        "SQLITE_DATABASE": "loom_rag_test.db",
        "POSTGRESQL_DATABASE": "loom_rag_test",
    },
    Environment.STAGING.value: dict(_PROTECTED_ENV_PRESET),
    Environment.PRODUCTION.value: dict(_PROTECTED_ENV_PRESET),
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
    """按优先级装载环境配置，开发者本地配置与显式 ENV_FILE 依次覆盖。"""
    normalized = normalize_env(env_name)
    if normalized not in SUPPORTED_ENVS:
        raise ValueError(f"不支持的运行环境 ENV: {env_name}")

    paths: list[Path] = []

    base_env = BASE_DIR / ".env"
    if base_env.exists():
        paths.append(base_env)

    local_env = BASE_DIR / ".env.local"
    if local_env.exists():
        paths.append(local_env)

    explicit = os.getenv(ENV_FILE_ENV_VAR)
    if explicit:
        explicit_path = Path(explicit)
        if not explicit_path.is_absolute():
            explicit_path = BASE_DIR / explicit_path
        if not explicit_path.exists():
            raise FileNotFoundError(f"{ENV_FILE_ENV_VAR} 指定的文件不存在: {explicit_path}")
        paths.append(explicit_path)

    return paths


class _EnvPresetSettingsSource(PydanticBaseSettingsSource):
    """按当前解析出的运行环境提供内置默认预设（优先级低于 .env 文件、高于字段默认值）。"""

    def __init__(
        self,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
    ) -> None:
        """初始化环境预设配置源并记录上游高优先级配置源。"""
        super().__init__(settings_cls)
        self._init_settings = init_settings
        self._env_settings = env_settings
        self._dotenv_settings = dotenv_settings

    def _resolve_env(self) -> str:
        """按 显式入参 > 进程环境变量（含 FAST_API_ENV）> .env 文件 > 默认环境 顺序解析 ENV。"""
        init_data = self._init_settings()
        raw_init = init_data.get("ENV") or init_data.get("env")
        if raw_init:
            return normalize_env(str(raw_init))

        env_data = self._env_settings()
        raw_env = os.getenv("FAST_API_ENV") or env_data.get("ENV") or env_data.get("env")
        if raw_env:
            return normalize_env(str(raw_env))

        dotenv_data = self._dotenv_settings()
        raw_dotenv = dotenv_data.get("ENV") or dotenv_data.get("env")
        if raw_dotenv:
            return normalize_env(str(raw_dotenv))

        return DEFAULT_ENV

    def get_field_value(self, field: FieldInfo, field_name: str) -> tuple[Any, str, bool]:
        """读取指定字段在当前运行环境预设中的默认值。"""
        del field
        preset = ENV_PRESETS.get(self._resolve_env(), {})
        if field_name in preset:
            value = preset[field_name]
            return (list(value) if isinstance(value, list) else value), field_name, False
        return None, field_name, False

    def __call__(self) -> dict[str, Any]:
        """返回当前运行环境对应的全部预设键值对副本。"""
        preset = ENV_PRESETS.get(self._resolve_env(), {})
        return {k: (list(v) if isinstance(v, list) else v) for k, v in preset.items()}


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

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """自定义配置源优先级：显式入参 > 进程环境变量 > .env 文件 > 内置环境预设 > 字段默认值。"""
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            _EnvPresetSettingsSource(settings_cls, init_settings, env_settings, dotenv_settings),
            file_secret_settings,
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
    KB_DISPATCH_P1_IN_FLIGHT: int = 32
    KB_DISPATCH_P2_IN_FLIGHT: int = 64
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
    QDRANT_PREFER_GRPC: bool = False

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
    VISION_LOCAL_OCR_ENABLED: bool = True
    VISION_LOCAL_OCR_MODEL_DIR: str = ""
    VISION_LOCAL_OCR_INTRA_THREADS: int = 2
    VISION_LOCAL_OCR_INTER_THREADS: int = 1
    VISION_LOCAL_OCR_MAX_CONCURRENCY: int = 1
    VISION_LOCAL_OCR_LAYOUT_ENABLED: bool = True
    VISION_LOCAL_OCR_DET_AREA_BUDGET: int = 12_000_000
    VISION_LOCAL_OCR_REC_AREA_BUDGET: int = 4_000_000
    VISION_LOCAL_OCR_MAX_CROPS: int = 24
    VISION_LOCAL_OCR_PAGE_DEADLINE_MS: int = 30_000
    PDF_ONNX_LAYOUT_ENABLED: bool = True
    PDF_ONNX_LAYOUT_MODEL_PATH: str = ""
    PDF_ONNX_TABLE_MODEL_DIR: str = ""
    PDF_ONNX_INTRA_THREADS: int = 2
    PDF_ONNX_INTER_THREADS: int = 1
    MODEL_VISION_MAX_PAGES_PER_DOC: int = 500
    MODEL_VISION_MAX_ELEMENTS_PER_DOC: int = 48
    MODEL_VISION_MAX_VLM_ELEMENTS_PER_DOC: int = 24
    MODEL_EMBEDDING_NAME: str = ""
    MODEL_EMBEDDING_DIMENSIONS: int = 1024
    MODEL_EMBEDDING_QUERY_INSTRUCTION: str = ""
    MODEL_RERANKER_NAME: str = ""
    MODEL_CONNECT_TIMEOUT_SECONDS: float = 3.0
    MODEL_READ_TIMEOUT_SECONDS: float = 30.0
    MODEL_RERANK_TIMEOUT_MS: int = 1500
    MODEL_RERANK_WINDOW_SIZE: int = 24
    MODEL_RERANK_MAX_PAIR_TOKENS: int = 512
    MODEL_RERANK_MAX_QUERY_TOKENS: int = 128
    RETRIEVE_REQUEST_BUDGET_MS: int = 3000
    RETRIEVE_DELIVERY_RESERVE_MS: int = 120
    MCP_WILDCARD_MAX_KBS: int = 16
    RETRIEVE_MULTI_KB_MAX_CONCURRENCY: int = 4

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

    EXECUTOR_SYNC_MAX_WORKERS: int = 16

    AUTH_MODE: AuthMode = AuthMode.DEV_PASSTHROUGH
    AUTH_GATEWAY_TOKEN: str = ""
    AUTH_SERVICE_CREDENTIALS_JSON: str = ""
    AUTH_GATEWAY_HMAC_SECRET: str = ""
    AUTH_CLOCK_SKEW_SECONDS: int = 300

    WEBHOOK_HMAC_SECRET: str = ""
    MCP_CURSOR_SECRET: str = ""

    @property
    def ENV_NAME(self) -> str:
        """返回当前环境的规范名称。"""
        return normalize_env(self.ENV)

    def configured_vision_providers(self) -> list[str]:
        """根据独立视觉算子配置与 KB_VISION_PROVIDERS 汇总当前启用的视觉提供方名称列表（远端 GPU 存在时严格排除 local_ocr）。"""
        remote_names: list[str] = []
        if self.VISION_PADDLEOCR_BASE_URL.strip():
            remote_names.append("paddleocr")
        if self.VISION_MINERU_BASE_URL.strip():
            remote_names.append("mineru")
        if self.VISION_QWEN_VLM_BASE_URL.strip():
            remote_names.append("qwen_vlm")
        explicit_local = False
        for item in self.KB_VISION_PROVIDERS:
            name = str(item).strip().lower()
            if not name:
                continue
            if name == "local_ocr":
                explicit_local = True
                continue
            if name not in remote_names:
                remote_names.append(name)
        if remote_names:
            return remote_names
        if self.VISION_LOCAL_OCR_ENABLED or explicit_local:
            return ["local_ocr"]
        return []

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

    def parse_service_credentials(self) -> dict[str, ServiceCredential]:
        """解析 AUTH_SERVICE_CREDENTIALS_JSON 为强类型服务凭据映射。

        Returns:
            以服务令牌为键、ServiceCredential 为值的字典；配置为空时返回空字典。

        Raises:
            ValueError: 当 JSON 格式非法或凭据字段不满足契约时抛出。
        """
        raw = self.AUTH_SERVICE_CREDENTIALS_JSON.strip()
        if not raw:
            return {}
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError("AUTH_SERVICE_CREDENTIALS_JSON 不是合法的 JSON 字符串") from exc

        if not isinstance(payload, dict):
            raise ValueError("AUTH_SERVICE_CREDENTIALS_JSON 必须是 JSON 对象映射")

        credentials: dict[str, ServiceCredential] = {}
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

            raw_principal_id = entry.get("principal_id")
            if raw_principal_id is not None:
                if not isinstance(raw_principal_id, str) or not raw_principal_id.strip() or len(raw_principal_id.strip()) > 64:
                    raise ValueError("服务凭据 principal_id 必须为 1~64 字符的非空字符串")
                principal_id = raw_principal_id.strip()
            else:
                principal_id = f"svc-{hashlib.sha256(token_key.strip().encode('utf-8')).hexdigest()[:12]}"

            raw_role = entry.get("role", entry.get("scope", "admin"))
            if not isinstance(raw_role, str) or not raw_role.strip() or len(raw_role.strip()) > 32:
                raise ValueError("服务凭据 role/scope 必须为 1~32 字符的非空字符串")
            role = raw_role.strip().lower()

            credentials[token_key.strip()] = ServiceCredential(
                tenant_id=tenant_id,
                authorized_kb_ids=tuple(deduped_kbs),
                allow_historical=raw_allow_historical,
                kb_id=kb_id,
                principal_id=principal_id,
                role=role,
            )

        return credentials


@lru_cache
def get_config() -> BaseConfig:
    """按当前环境变量装载并缓存应用配置。"""
    env_name = normalize_env(os.getenv("FAST_API_ENV") or os.getenv("ENV"))
    env_files = resolve_env_files(env_name)
    return BaseConfig(_env_file=env_files if env_files else None)
