# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : storage.py
"""RustFS（S3 兼容）冷对象存储客户端、本地持久化后端与内容寻址对象键构造器。"""

import hashlib
import os
import tempfile
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from loguru import logger

from app.core.config import BASE_DIR, get_config
from app.core.executor import run_in_sync_executor

SyncRunner = Callable[..., Awaitable[Any]]
DEFAULT_LOCAL_DIR = ".loom_storage"
S3_DELETE_OBJECTS_MAX_KEYS = 1000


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


def build_docpack_key(sha256: str, doc_uid: str, doc_version: int, build_uid: str) -> str:
    """构造单文档按 build_uid 隔离的 Indexed ZIP64 归档包对象键（对应 kb-docpack 桶）。"""
    digest = _normalize_sha256(sha256)
    normalized_uid = str(doc_uid).strip()
    normalized_build = str(build_uid).strip()
    if not normalized_uid:
        raise ValueError("doc_uid 不能为空")
    if doc_version < 1:
        raise ValueError("doc_version 必须大于等于 1")
    if not normalized_build:
        raise ValueError("build_uid 不能为空")
    return f"{digest[0:2]}/{digest[2:4]}/{normalized_uid}_v{doc_version}_{normalized_build}.zip"


def build_parquet_key(tenant_id: str, kb_id: str, build_uid: str, table_uid: str) -> str:
    """构造按 build_uid 隔离的结构化明细表 Parquet 对象键（对应 kb-parquet 桶）。"""
    normalized_tenant = tenant_id.strip()
    normalized_kb = kb_id.strip()
    normalized_build = str(build_uid).strip()
    normalized_table = str(table_uid).strip()
    if not normalized_tenant or not normalized_kb or not normalized_build or not normalized_table:
        raise ValueError("tenant_id、kb_id、build_uid 与 table_uid 均不能为空")
    return f"{normalized_tenant}/{normalized_kb}/{normalized_build}/{normalized_table}.parquet"


def _is_not_found_s3_error(exc: Exception) -> bool:
    """判断 boto3/botocore 异常是否对应对象不存在（404 / NoSuchKey / NotFound）。"""
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    error_info = response.get("Error")
    if isinstance(error_info, dict):
        code = str(error_info.get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound", "NoSuchBucket"}:
            return True
    meta = response.get("ResponseMetadata")
    return isinstance(meta, dict) and meta.get("HTTPStatusCode") == 404


class RustFSClient:
    """封装 boto3 S3 客户端与本地磁盘持久化后端的异步 RustFS 访问门面。"""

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
        enabled: bool = False,
        local_dir: str | Path | None = None,
        client: Any | None = None,
        sync_runner: SyncRunner | None = None,
    ) -> None:
        """初始化 RustFS 客户端配置、本地持久化根目录与可选外部 SDK 实例。"""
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
        self.enabled = bool(enabled)
        resolved_dir = local_dir if local_dir is not None else getattr(get_config(), "RUSTFS_LOCAL_DIR", DEFAULT_LOCAL_DIR)
        raw_path = Path(resolved_dir).expanduser()
        if not raw_path.is_absolute():
            raw_path = BASE_DIR / raw_path
        self.local_root = raw_path.resolve()
        self._client = client
        self._probe_client: Any | None = None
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
            enabled=bool(getattr(settings, "RUSTFS_ENABLED", False)),
            local_dir=getattr(settings, "RUSTFS_LOCAL_DIR", DEFAULT_LOCAL_DIR),
            sync_runner=sync_runner,
        )

    @property
    def use_local_backend(self) -> bool:
        """判断是否启用本地磁盘持久化模式（未启用远端 RustFS 且未注入外部 S3 客户端）。"""
        return (not self.enabled) and (self._client is None)

    @staticmethod
    def build_raw_key(sha256: str) -> str:
        """构造原始文件去重对象键。"""
        return build_raw_key(sha256)

    @staticmethod
    def build_docpack_key(sha256: str, doc_uid: str, doc_version: int, build_uid: str) -> str:
        """构造按 build_uid 隔离的文档归档包对象键。"""
        return build_docpack_key(sha256, doc_uid, doc_version, build_uid)

    @staticmethod
    def build_parquet_key(tenant_id: str, kb_id: str, build_uid: str, table_uid: str) -> str:
        """构造按 build_uid 隔离的结构化明细表对象键。"""
        return build_parquet_key(tenant_id, kb_id, build_uid, table_uid)

    def resolve_local_path(self, bucket: str, key: str) -> Path:
        """解析并严格校验本地磁盘对象路径，防止路径穿越逃逸根目录。

        Args:
            bucket: 目标存储桶名称。
            key: 存储对象键。

        Returns:
            受限在 ``local_root / bucket`` 之下的安全绝对路径。

        Raises:
            ValueError: 当桶名或对象键为空、为绝对路径或包含 ``..`` 穿越片段时抛出。
        """
        bucket_clean = bucket.strip()
        if not bucket_clean or "/" in bucket_clean or "\\" in bucket_clean or "\x00" in bucket_clean or bucket_clean in {".", ".."}:
            raise ValueError(f"非法的存储桶名称: {bucket!r}")

        if not key or "\x00" in key:
            raise ValueError(f"非法的对象键: {key!r}")

        normalized_key = key.replace("\\", "/")
        if normalized_key.startswith("/") or normalized_key.endswith("/"):
            raise ValueError(f"对象键不能为绝对路径或目录路径: {key!r}")

        parts = normalized_key.split("/")
        if any(part in {"", ".", ".."} for part in parts):
            raise ValueError(f"对象键包含非法路径穿越片段: {key!r}")

        bucket_root = (self.local_root / bucket_clean).resolve()
        if not bucket_root.is_relative_to(self.local_root) or bucket_root == self.local_root:
            raise ValueError(f"存储桶路径越界: {bucket!r}")

        target_path = (bucket_root / Path(*parts)).resolve()
        if not target_path.is_relative_to(bucket_root) or target_path == bucket_root:
            raise ValueError(f"对象路径越界，拒绝访问: bucket={bucket!r}, key={key!r}")
        return target_path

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
        """将阻塞 SDK 或磁盘 I/O 调用卸载至受限同步线程池执行。"""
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
        """异步上传字节对象到指定桶与对象键（远端 S3 或本地持久化磁盘）。"""
        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)

            def _put_local() -> dict[str, Any]:
                """在同步线程中以原子替换方式写入本地持久化文件。"""
                target_path.parent.mkdir(parents=True, exist_ok=True)
                fd, tmp_name = tempfile.mkstemp(prefix=".loom_tmp_", dir=str(target_path.parent))
                tmp_path = Path(tmp_name)
                try:
                    with os.fdopen(fd, "wb") as handle:
                        handle.write(body)
                        handle.flush()
                        os.fsync(handle.fileno())
                    os.replace(tmp_path, target_path)
                except Exception:
                    tmp_path.unlink(missing_ok=True)
                    raise

                digest = hashlib.sha256(body).hexdigest()
                return {
                    "ETag": f'"{digest}"',
                    "ContentLength": len(body),
                    "ContentType": content_type,
                    "Metadata": dict(metadata or {}),
                    "LocalPath": str(target_path),
                }

            return await self._run_sync(_put_local)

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

    async def put_file(
        self,
        bucket: str,
        key: str,
        file_path: Path,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
        *,
        chunk_size: int = 1024 * 1024,
    ) -> dict[str, Any]:
        """从本地临时文件流式上传对象到指定桶与对象键，避免大文件整份载入内存。"""
        source_path = Path(file_path)

        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)

            def _put_file_local() -> dict[str, Any]:
                """在同步线程中按固定块流式复制并原子替换本地持久化对象。"""
                if not source_path.is_file():
                    raise FileNotFoundError(f"待上传临时文件不存在: {source_path}")
                target_path.parent.mkdir(parents=True, exist_ok=True)
                fd, tmp_name = tempfile.mkstemp(prefix=".loom_tmp_", dir=str(target_path.parent))
                tmp_path = Path(tmp_name)
                hasher = hashlib.sha256()
                total_bytes = 0
                try:
                    with source_path.open("rb") as src, os.fdopen(fd, "wb") as dst:
                        while True:
                            chunk = src.read(chunk_size)
                            if not chunk:
                                break
                            dst.write(chunk)
                            hasher.update(chunk)
                            total_bytes += len(chunk)
                        dst.flush()
                        os.fsync(dst.fileno())
                    os.replace(tmp_path, target_path)
                except Exception:
                    tmp_path.unlink(missing_ok=True)
                    raise

                return {
                    "ETag": f'"{hasher.hexdigest()}"',
                    "ContentLength": total_bytes,
                    "ContentType": content_type,
                    "Metadata": dict(metadata or {}),
                    "LocalPath": str(target_path),
                }

            return await self._run_sync(_put_file_local)

        def _put_file_s3() -> dict[str, Any]:
            """在同步线程中通过 boto3 upload_fileobj 流式分片上传对象。"""
            if not source_path.is_file():
                raise FileNotFoundError(f"待上传临时文件不存在: {source_path}")
            client = self._get_client()
            extra_args: dict[str, Any] = {"ContentType": content_type}
            if metadata:
                extra_args["Metadata"] = dict(metadata)
            total_bytes = source_path.stat().st_size
            with source_path.open("rb") as handle:
                client.upload_fileobj(handle, bucket, key, ExtraArgs=extra_args)
            return {
                "ContentLength": total_bytes,
                "ContentType": content_type,
                "Metadata": dict(metadata or {}),
            }

        return await self._run_sync(_put_file_s3)

    async def get_object(self, bucket: str, key: str) -> bytes:
        """异步读取指定桶与对象键的完整字节内容。"""
        return await self.get_object_range(bucket=bucket, key=key)

    async def get_object_to_file(
        self,
        bucket: str,
        key: str,
        dest_path: Path,
        *,
        chunk_size: int = 1024 * 1024,
    ) -> int:
        """流式下载指定对象到本地目标文件，避免大文件整份载入内存。"""
        target_dest = Path(dest_path)

        if self.use_local_backend:
            source_path = self.resolve_local_path(bucket, key)

            def _copy_local() -> int:
                if not source_path.is_file():
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}")
                target_dest.parent.mkdir(parents=True, exist_ok=True)
                total_bytes = 0
                with source_path.open("rb") as src, target_dest.open("wb") as dst:
                    while True:
                        chunk = src.read(chunk_size)
                        if not chunk:
                            break
                        dst.write(chunk)
                        total_bytes += len(chunk)
                    dst.flush()
                return total_bytes

            return int(await self._run_sync(_copy_local))

        def _download_s3() -> int:
            client = self._get_client()
            target_dest.parent.mkdir(parents=True, exist_ok=True)
            with target_dest.open("wb") as dst:
                client.download_fileobj(bucket, key, dst)
            return int(target_dest.stat().st_size)

        return int(await self._run_sync(_download_s3))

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

        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)

            def _get_local() -> bytes:
                """在同步线程中按需读取本地持久化对象字节或区间片段。"""
                if not target_path.is_file():
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}")
                if start is None and end is None:
                    return target_path.read_bytes()
                offset = start or 0
                with target_path.open("rb") as handle:
                    handle.seek(offset)
                    if end is None:
                        return handle.read()
                    length = end - offset + 1
                    return handle.read(max(0, length))

            return await self._run_sync(_get_local)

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
            try:
                response = client.get_object(**params)
            except Exception as exc:
                if _is_not_found_s3_error(exc):
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}") from exc
                raise
            stream = response["Body"]
            try:
                return bytes(stream.read())
            finally:
                close_method = getattr(stream, "close", None)
                if callable(close_method):
                    close_method()

        return await self._run_sync(_get)

    async def get_object_suffix(
        self,
        bucket: str,
        key: str,
        suffix_bytes: int = 4096,
    ) -> tuple[bytes, int]:
        """单次请求读取对象尾部至多 ``suffix_bytes`` 字节并返回 ``(tail_bytes, total_size)``。"""
        probe_size = max(1, int(suffix_bytes))

        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)

            def _get_local_suffix() -> tuple[bytes, int]:
                if not target_path.is_file():
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}")
                total_size = int(target_path.stat().st_size)
                if total_size <= 0:
                    return b"", 0
                start = max(0, total_size - probe_size)
                with target_path.open("rb") as handle:
                    handle.seek(start)
                    return handle.read(), total_size

            tail_data, total_size = await self._run_sync(_get_local_suffix)
            return bytes(tail_data), int(total_size)

        def _get_s3_suffix() -> tuple[bytes, int]:
            client = self._get_client()
            try:
                response = client.get_object(
                    Bucket=bucket,
                    Key=key,
                    Range=f"bytes=-{probe_size}",
                )
            except Exception as exc:
                if _is_not_found_s3_error(exc):
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}") from exc
                raise
            stream = response["Body"]
            try:
                payload = bytes(stream.read())
            finally:
                close_method = getattr(stream, "close", None)
                if callable(close_method):
                    close_method()
            total = len(payload)
            content_range = str(response.get("ContentRange") or "")
            if "/" in content_range:
                raw_total = content_range.rsplit("/", 1)[-1].strip()
                if raw_total.isdigit():
                    total = int(raw_total)
            elif isinstance(response.get("ContentLength"), int):
                total = max(total, int(response["ContentLength"]))
            return payload, total

        tail_data, total_size = await self._run_sync(_get_s3_suffix)
        return bytes(tail_data), int(total_size)

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        """异步查询对象元信息与内容长度，对象缺失时抛出 FileNotFoundError。"""
        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)

            def _head_local() -> dict[str, Any]:
                """在同步线程中查询本地对象文件元数据。"""
                if not target_path.is_file():
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}")
                stat = target_path.stat()
                return {
                    "ContentLength": stat.st_size,
                    "LastModified": datetime.fromtimestamp(stat.st_mtime, tz=UTC),
                    "LocalPath": str(target_path),
                }

            return await self._run_sync(_head_local)

        def _head() -> dict[str, Any]:
            """在同步线程中执行 S3 head_object 元信息查询。"""
            client = self._get_client()
            try:
                return dict(
                    client.head_object(
                        Bucket=bucket,
                        Key=key,
                    ),
                )
            except Exception as exc:
                if _is_not_found_s3_error(exc):
                    raise FileNotFoundError(f"对象不存在: {bucket}/{key}") from exc
                raise

        return await self._run_sync(_head)

    async def exists(self, bucket: str, key: str) -> bool:
        """异步探测对象是否存在，不存在时返回 False。"""
        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)
            return bool(await self._run_sync(target_path.is_file))
        try:
            await self.head_object(bucket=bucket, key=key)
            return True
        except FileNotFoundError:
            return False

    async def delete_object(self, bucket: str, key: str) -> bool:
        """异步删除指定桶与对象键；对象不存在时幂等返回 False。"""
        if self.use_local_backend:
            target_path = self.resolve_local_path(bucket, key)

            def _delete_local() -> bool:
                """在同步线程中删除本地持久化对象文件。"""
                if not target_path.is_file():
                    return False
                target_path.unlink()
                return True

            return bool(await self._run_sync(_delete_local))

        def _delete() -> bool:
            """在同步线程中执行 S3 delete_object 删除。"""
            client = self._get_client()
            client.delete_object(
                Bucket=bucket,
                Key=key,
            )
            return True

        return bool(await self._run_sync(_delete))

    async def delete_objects(self, bucket: str, keys: Sequence[str]) -> tuple[list[str], list[tuple[str, str]]]:
        """批量删除对象（S3 每批至多 1,000 键，本地后端单线程批量 unlink）。

        对象不存在视为已删除（与 S3 ``DeleteObjects`` 幂等语义一致）。

        Returns:
            ``(deleted_keys, failed)``：``failed`` 为 ``(key, error)`` 列表，逐键上报且绝不计入已删除。
        """
        unique_keys = list(dict.fromkeys(str(key) for key in keys if key))
        if not unique_keys:
            return [], []

        if self.use_local_backend:
            resolved: list[tuple[str, Path]] = []
            failed: list[tuple[str, str]] = []
            for key in unique_keys:
                try:
                    resolved.append((key, self.resolve_local_path(bucket, key)))
                except ValueError as exc:
                    failed.append((key, str(exc)))

            def _delete_local_batch() -> tuple[list[str], list[tuple[str, str]]]:
                """在单个同步线程内批量 unlink 本地持久化对象。"""
                deleted_local: list[str] = []
                failed_local: list[tuple[str, str]] = []
                for key, path in resolved:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError as exc:
                        failed_local.append((key, f"{type(exc).__name__}: {exc}"))
                    else:
                        deleted_local.append(key)
                return deleted_local, failed_local

            deleted_keys, local_failed = await self._run_sync(_delete_local_batch)
            return list(deleted_keys), failed + list(local_failed)

        def _delete_s3_batches() -> tuple[list[str], list[tuple[str, str]]]:
            """在同步线程中按 1,000 键分批执行 S3 delete_objects 并逐键收集结果。"""
            client = self._get_client()
            deleted_s3: list[str] = []
            failed_s3: list[tuple[str, str]] = []
            for start in range(0, len(unique_keys), S3_DELETE_OBJECTS_MAX_KEYS):
                batch = unique_keys[start : start + S3_DELETE_OBJECTS_MAX_KEYS]
                try:
                    response = client.delete_objects(
                        Bucket=bucket,
                        Delete={"Objects": [{"Key": key} for key in batch], "Quiet": False},
                    )
                except Exception as exc:  # noqa: BLE001
                    failed_s3.extend((key, f"{type(exc).__name__}: {exc}") for key in batch)
                    continue
                errors = {
                    str(item.get("Key")): f"{item.get('Code', 'Error')}: {item.get('Message', '')}".strip()
                    for item in response.get("Errors") or []
                    if item.get("Key")
                }
                confirmed = {str(item.get("Key")) for item in response.get("Deleted") or [] if item.get("Key")}
                for key in batch:
                    if key in errors:
                        failed_s3.append((key, errors[key]))
                    elif key in confirmed:
                        deleted_s3.append(key)
                    else:
                        failed_s3.append((key, "NotConfirmed: delete_objects 未确认删除"))
            return deleted_s3, failed_s3

        deleted_remote, failed_remote = await self._run_sync(_delete_s3_batches)
        return list(deleted_remote), list(failed_remote)

    async def list_objects(
        self,
        bucket: str,
        prefix: str = "",
    ) -> list[dict[str, Any]]:
        """异步列举指定存储桶及前缀下的全部持久化对象元数据（不含写入中临时文件）。

        Args:
            bucket: 目标存储桶名称。
            prefix: 可选对象键前缀过滤条件。

        Returns:
            包含 ``key``、``size_bytes`` 与 UTC ``last_modified`` 的对象元数据列表。
        """
        bucket_clean = bucket.strip()
        if not bucket_clean or "/" in bucket_clean or "\\" in bucket_clean or "\x00" in bucket_clean or bucket_clean in {".", ".."}:
            raise ValueError(f"非法的存储桶名称: {bucket!r}")
        normalized_prefix = prefix.replace("\\", "/").lstrip("/")

        if self.use_local_backend:
            bucket_root = (self.local_root / bucket_clean).resolve()
            if not bucket_root.is_relative_to(self.local_root) or bucket_root == self.local_root:
                raise ValueError(f"存储桶路径越界: {bucket!r}")

            def _list_local() -> list[dict[str, Any]]:
                """在同步线程中遍历本地存储桶并收集非临时文件元数据。"""
                if not bucket_root.is_dir():
                    return []
                items: list[dict[str, Any]] = []
                for path in bucket_root.rglob("*"):
                    if not path.is_file() or path.name.startswith(".loom_tmp_"):
                        continue
                    rel_key = path.relative_to(bucket_root).as_posix()
                    if normalized_prefix and not rel_key.startswith(normalized_prefix):
                        continue
                    stat = path.stat()
                    items.append(
                        {
                            "key": rel_key,
                            "size_bytes": int(stat.st_size),
                            "last_modified": datetime.fromtimestamp(stat.st_mtime, tz=UTC),
                        },
                    )
                return items

            return list(await self._run_sync(_list_local))

        def _list_s3() -> list[dict[str, Any]]:
            """在同步线程中分页执行 S3 list_objects_v2 列举对象。"""
            client = self._get_client()
            items: list[dict[str, Any]] = []
            continuation_token: str | None = None
            while True:
                params: dict[str, Any] = {
                    "Bucket": bucket_clean,
                }
                if normalized_prefix:
                    params["Prefix"] = normalized_prefix
                if continuation_token:
                    params["ContinuationToken"] = continuation_token
                try:
                    response = client.list_objects_v2(**params)
                except Exception as exc:
                    if _is_not_found_s3_error(exc):
                        return []
                    raise
                for entry in response.get("Contents") or []:
                    key = str(entry.get("Key") or "")
                    if not key:
                        continue
                    last_mod = entry.get("LastModified")
                    if isinstance(last_mod, datetime):
                        last_mod_utc = last_mod.astimezone(UTC) if last_mod.tzinfo is not None else last_mod.replace(tzinfo=UTC)
                    else:
                        last_mod_utc = datetime.now(tz=UTC)
                    items.append(
                        {
                            "key": key,
                            "size_bytes": int(entry.get("Size") or 0),
                            "last_modified": last_mod_utc,
                        },
                    )
                if not response.get("IsTruncated"):
                    break
                continuation_token = response.get("NextContinuationToken")
                if not continuation_token:
                    break
            return items

        return list(await self._run_sync(_list_s3))

    async def ping(self) -> bool:
        """探测 RustFS 服务或本地持久化目录连通性。"""
        if self.use_local_backend:

            def _ping_local() -> bool:
                """确保本地持久化根目录存在且可访问。"""
                self.local_root.mkdir(parents=True, exist_ok=True)
                return self.local_root.is_dir()

            try:
                return bool(await self._run_sync(_ping_local))
            except OSError as exc:
                logger.warning(f"本地对象存储目录不可用: {exc}")
                return False

        def _get_probe_client() -> Any:
            """延迟初始化低超时、零重试的健康探测专用 boto3 S3 客户端。"""
            if self._client is not None:
                return self._client
            if self._probe_client is None:
                import boto3
                from botocore.config import Config

                probe_config = Config(
                    max_pool_connections=4,
                    connect_timeout=min(self.connect_timeout, 1.5),
                    read_timeout=min(self.read_timeout, 1.5),
                    retries={
                        "max_attempts": 1,
                        "mode": "standard",
                    },
                )
                self._probe_client = boto3.client(
                    "s3",
                    endpoint_url=self.endpoint_url,
                    aws_access_key_id=self.access_key or None,
                    aws_secret_access_key=self.secret_key or None,
                    region_name=self.region,
                    config=probe_config,
                )
            return self._probe_client

        def _ping() -> bool:
            """在同步线程中执行低超时 S3 list_buckets 连通性探测。"""
            client = _get_probe_client()
            client.list_buckets()
            return True

        try:
            return bool(await self._run_sync(_ping))
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"RustFS 连通性探测失败: {exc}")
            return False

    async def close(self) -> None:
        """关闭底层 boto3 客户端并释放连接池。"""
        clients_to_close = []
        if self._client is not None:
            clients_to_close.append(self._client)
            self._client = None
        if self._probe_client is not None:
            clients_to_close.append(self._probe_client)
            self._probe_client = None
        for client in clients_to_close:
            close_method = getattr(client, "close", None)
            if callable(close_method):
                await self._run_sync(close_method)
