# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : storage.py
"""RustFS（S3 兼容）冷对象存储客户端与内容寻址对象键构造器。"""

from collections.abc import Awaitable, Callable
from typing import Any

from loguru import logger

from app.core.executor import run_in_sync_executor

SyncRunner = Callable[..., Awaitable[Any]]


def _normalize_sha256(sha256: str) -> str:
    """校验并规范化内容摘要十六进制字符串。"""
    digest = sha256.strip().lower()
    if len(digest) < 4:
        raise ValueError("sha256 长度不能少于 4 个字符")
    return digest


def build_raw_key(sha256: str) -> str:
    """构造原始文件去重存储对象键（对应 kb-raw 桶）。"""
    digest = _normalize_sha256(sha256)
    return f"{digest[0:2]}/{digest[2:4]}/{digest}"


def build_docpack_key(sha256: str, doc_uid: str, doc_version: int) -> str:
    """构造单文档 Indexed ZIP64 归档包对象键（对应 kb-docpack 桶）。"""
    digest = _normalize_sha256(sha256)
    normalized_uid = str(doc_uid).strip()
    if not normalized_uid:
        raise ValueError("doc_uid 不能为空")
    if doc_version < 1:
        raise ValueError("doc_version 必须大于等于 1")
    return f"{digest[0:2]}/{digest[2:4]}/{normalized_uid}_v{doc_version}.zip"


def build_parquet_key(tenant_id: str, kb_id: str, table_uid: str) -> str:
    """构造结构化明细表 Parquet 对象键（对应 kb-parquet 桶）。"""
    normalized_tenant = tenant_id.strip()
    normalized_kb = kb_id.strip()
    normalized_table = str(table_uid).strip()
    if not normalized_tenant or not normalized_kb or not normalized_table:
        raise ValueError("tenant_id、kb_id 与 table_uid 均不能为空")
    return f"{normalized_tenant}/{normalized_kb}/{normalized_table}.parquet"


class RustFSClient:
    """封装 boto3 S3 客户端的异步 RustFS 访问门面。"""

    def __init__(
        self,
        endpoint_url: str = "http://127.0.0.1:9000",
        access_key: str = "",
        secret_key: str = "",
        region: str = "cn-north-1",
        bucket_raw: str = "kb-raw",
        bucket_docpack: str = "kb-docpack",
        bucket_parquet: str = "kb-parquet",
        max_pool_connections: int = 32,
        connect_timeout: float = 5.0,
        read_timeout: float = 30.0,
        client: Any | None = None,
        sync_runner: SyncRunner | None = None,
    ) -> None:
        """初始化 RustFS 客户端配置与可选的外部 SDK 实例。"""
        self.endpoint_url = endpoint_url
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.bucket_raw = bucket_raw
        self.bucket_docpack = bucket_docpack
        self.bucket_parquet = bucket_parquet
        self.max_pool_connections = max(1, int(max_pool_connections))
        self.connect_timeout = float(connect_timeout)
        self.read_timeout = float(read_timeout)
        self._client = client
        self._sync_runner = sync_runner

    @classmethod
    def from_settings(cls, settings: Any, sync_runner: SyncRunner | None = None) -> "RustFSClient":
        """根据应用配置构造 RustFSClient 实例。"""
        return cls(
            endpoint_url=getattr(settings, "RUSTFS_ENDPOINT_URL", "http://127.0.0.1:9000"),
            access_key=getattr(settings, "RUSTFS_ACCESS_KEY", ""),
            secret_key=getattr(settings, "RUSTFS_SECRET_KEY", ""),
            region=getattr(settings, "RUSTFS_REGION", "cn-north-1"),
            bucket_raw=getattr(settings, "RUSTFS_BUCKET_RAW", "kb-raw"),
            bucket_docpack=getattr(settings, "RUSTFS_BUCKET_DOCPACK", "kb-docpack"),
            bucket_parquet=getattr(settings, "RUSTFS_BUCKET_PARQUET", "kb-parquet"),
            max_pool_connections=getattr(settings, "RUSTFS_MAX_POOL_CONNECTIONS", 32),
            sync_runner=sync_runner,
        )

    @staticmethod
    def build_raw_key(sha256: str) -> str:
        """构造原始文件去重对象键。"""
        return build_raw_key(sha256)

    @staticmethod
    def build_docpack_key(sha256: str, doc_uid: str, doc_version: int) -> str:
        """构造文档归档包对象键。"""
        return build_docpack_key(sha256, doc_uid, doc_version)

    @staticmethod
    def build_parquet_key(tenant_id: str, kb_id: str, table_uid: str) -> str:
        """构造结构化明细表对象键。"""
        return build_parquet_key(tenant_id, kb_id, table_uid)

    def _get_client(self) -> Any:
        """延迟初始化底层 boto3 S3 客户端以保持模块导入轻量。"""
        if self._client is None:
            import boto3
            from botocore.config import Config

            boto_config = Config(
                max_pool_connections=self.max_pool_connections,
                connect_timeout=self.connect_timeout,
                read_timeout=self.read_timeout,
                retries={
                    "max_attempts": 3,
                    "mode": "standard",
                },
            )
            self._client = boto3.client(
                "s3",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key or None,
                aws_secret_access_key=self.secret_key or None,
                region_name=self.region,
                config=boto_config,
            )
        return self._client

    async def _run_sync(self, func: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """将阻塞 SDK 调用卸载至受限同步线程池执行。"""
        runner = self._sync_runner or run_in_sync_executor
        return await runner(func, *args, **kwargs)

    async def put_object(
        self,
        bucket: str,
        key: str,
        body: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """异步上传字节对象到指定桶与对象键。"""

        def _put() -> dict[str, Any]:
            """在同步线程中执行 S3 put_object 上传。"""
            client = self._get_client()
            params: dict[str, Any] = {
                "Bucket": bucket,
                "Key": key,
                "Body": body,
                "ContentType": content_type,
            }
            if metadata:
                params["Metadata"] = metadata
            return dict(client.put_object(**params))

        return await self._run_sync(_put)

    async def get_object_range(
        self,
        bucket: str,
        key: str,
        start: int | None = None,
        end: int | None = None,
    ) -> bytes:
        """异步读取对象完整内容或指定 HTTP Range 字节片段。"""
        if start is not None and start < 0:
            raise ValueError("start 不能小于 0")
        if start is not None and end is not None and end < start:
            raise ValueError("end 不能小于 start")

        range_header: str | None = None
        if start is not None and end is not None:
            range_header = f"bytes={start}-{end}"
        elif start is not None:
            range_header = f"bytes={start}-"
        elif end is not None:
            range_header = f"bytes=0-{end}"

        def _get() -> bytes:
            """在同步线程中执行 S3 get_object 读取并关闭响应流。"""
            client = self._get_client()
            params: dict[str, Any] = {
                "Bucket": bucket,
                "Key": key,
            }
            if range_header is not None:
                params["Range"] = range_header
            response = client.get_object(**params)
            stream = response["Body"]
            try:
                return bytes(stream.read())
            finally:
                close_method = getattr(stream, "close", None)
                if callable(close_method):
                    close_method()

        return await self._run_sync(_get)

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        """异步查询对象元信息与内容长度。"""

        def _head() -> dict[str, Any]:
            """在同步线程中执行 S3 head_object 元信息查询。"""
            client = self._get_client()
            return dict(
                client.head_object(
                    Bucket=bucket,
                    Key=key,
                ),
            )

        return await self._run_sync(_head)

    async def ping(self) -> bool:
        """探测 RustFS 服务连通性。"""

        def _ping() -> bool:
            """在同步线程中执行 S3 list_buckets 连通性探测。"""
            client = self._get_client()
            client.list_buckets()
            return True

        try:
            return bool(await self._run_sync(_ping))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"RustFS 连通性探测失败: {exc}")
            return False

    async def close(self) -> None:
        """关闭底层 boto3 客户端并释放连接池。"""
        if self._client is None:
            return
        client = self._client
        self._client = None
        close_method = getattr(client, "close", None)
        if callable(close_method):
            await self._run_sync(close_method)
