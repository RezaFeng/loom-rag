# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : docpack.py
"""显式 Indexed ZIP64 归档包（DocPack）构建器与 HTTP Range 随机访问读取器。"""

from __future__ import annotations

import hashlib
import io
import json
import struct
import zlib
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

import zstandard

DOCPACK_SCHEMA_VERSION = "docpack/v1"
DOCPACK_INDEX_ENTRY_NAME = "_index.json"
DOCPACK_EOCD_COMMENT_PREFIX = "LOOM_DOCPACK_IDX:"

ZIP_METHOD_STORE = 0
ZIP_METHOD_DEFLATE = 8
ZIP_METHOD_ZSTD = 93

DEFAULT_MAX_ZSTD_UNCOMPRESSED_BYTES = 128 * 1024 * 1024
_ZSTD_STREAM_CHUNK_SIZE = 65536
_ZSTD_DEFAULT_LEVEL = 3

_ZIP_LOCAL_HEADER_SIG = b"PK\x03\x04"
_ZIP_CENTRAL_HEADER_SIG = b"PK\x01\x02"
_ZIP_EOCD64_SIG = b"PK\x06\x06"
_ZIP_EOCD64_LOCATOR_SIG = b"PK\x06\x07"
_ZIP_EOCD_SIG = b"PK\x05\x06"

_ZIP64_VERSION_NEEDED = 45
_ZIP64_VERSION_MADE_BY = (3 << 8) | _ZIP64_VERSION_NEEDED
_ZIP_UTF8_FLAG = 0x0800
_ZIP_DOS_TIME = 0
_ZIP_DOS_DATE = 0x0021
_ZIP_UINT16_MAX = 0xFFFF
_ZIP_UINT32_MAX = 0xFFFFFFFF
_ZIP64_EXTRA_TAG = 0x0001
_ZIP_DEFAULT_EXTERNAL_ATTR = 0o644 << 16

_MIN_COMPRESS_BYTES = 256
_ALWAYS_STORE_NAMES: frozenset[str] = frozenset(
    {
        "manifest.json",
        DOCPACK_INDEX_ENTRY_NAME,
    },
)
_PRECOMPRESSED_EXTENSIONS: tuple[str, ...] = (
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".webp",
)

_METHOD_NAMES: dict[int, str] = {
    ZIP_METHOD_STORE: "store",
    ZIP_METHOD_DEFLATE: "deflate",
    ZIP_METHOD_ZSTD: "zstd",
}

_CONTENT_TYPE_BY_EXT: dict[str, str] = {
    ".json": "application/json",
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".svg": "image/svg+xml",
}


@runtime_checkable
class RangeReadableStorage(Protocol):
    """支持元数据查询与 HTTP Range 区间读取的对象存储协议。"""

    async def get_object_range(
        self,
        bucket: str,
        key: str,
        start: int | None = None,
        end: int | None = None,
    ) -> bytes:
        """按字节闭区间 ``[start, end]`` 读取对象内容。"""
        ...

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        """查询对象元数据（至少包含 ``ContentLength`` 或 ``content_length``）。"""
        ...


def zstd_compress(raw_bytes: bytes, *, level: int = _ZSTD_DEFAULT_LEVEL) -> bytes:
    """使用原生 ``zstandard`` 以指定压缩级别压缩字节流（ZIP64 Codec 93）。"""
    compressor = zstandard.ZstdCompressor(level=level)
    return bytes(compressor.compress(raw_bytes))


def zstd_decompress_bounded(
    compressed_bytes: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_ZSTD_UNCOMPRESSED_BYTES,
) -> bytes:
    """使用 ``zstandard`` 执行严格有界流式解压，阻断 Zstd 解压炸弹。"""
    if max_uncompressed_bytes <= 0:
        raise ValueError(f"max_uncompressed_bytes 必须大于 0: {max_uncompressed_bytes}")
    if not compressed_bytes:
        return b""

    try:
        frame_params = zstandard.get_frame_parameters(compressed_bytes)
    except zstandard.ZstdError as exc:
        raise ValueError(f"非法 Zstd 压缩帧头: {exc}") from exc

    if frame_params.content_size != zstandard.CONTENTSIZE_UNKNOWN and frame_params.content_size > max_uncompressed_bytes:
        raise ValueError(f"Zstd 解压声明体积 {frame_params.content_size} 字节超出上限 {max_uncompressed_bytes} 字节")

    dctx = zstandard.ZstdDecompressor()
    output = bytearray()
    try:
        with dctx.stream_reader(io.BytesIO(compressed_bytes), read_across_frames=True) as reader:
            while True:
                remaining = max_uncompressed_bytes - len(output)
                chunk = reader.read(min(_ZSTD_STREAM_CHUNK_SIZE, remaining + 1))
                if not chunk:
                    break
                output.extend(chunk)
                if len(output) > max_uncompressed_bytes:
                    raise ValueError(f"Zstd 流式解压体积超出上限 {max_uncompressed_bytes} 字节，疑似解压炸弹")
    except zstandard.ZstdError as exc:
        raise ValueError(f"Zstd 解压失败: {exc}") from exc

    return bytes(output)


@dataclass(frozen=True)
class CompressionCodec:
    """可插拔的归档条目压缩编解码器（内置注册原生 Zstd method 93）。"""

    method_id: int
    name: str
    compress: Callable[[bytes], bytes]
    decompress: Callable[[bytes], bytes]


DEFAULT_ZSTD_CODEC = CompressionCodec(
    method_id=ZIP_METHOD_ZSTD,
    name="zstd",
    compress=zstd_compress,
    decompress=zstd_decompress_bounded,
)

_CUSTOM_CODECS: dict[int, CompressionCodec] = {
    ZIP_METHOD_ZSTD: DEFAULT_ZSTD_CODEC,
}


def register_docpack_codec(codec: CompressionCodec) -> None:
    """注册自定义归档压缩编解码器（如可选的 Zstd 93 编解码器）。"""
    if codec.method_id in (ZIP_METHOD_STORE, ZIP_METHOD_DEFLATE):
        raise ValueError(f"不允许覆盖内置 ZIP 压缩方式: {codec.method_id}")
    _CUSTOM_CODECS[codec.method_id] = codec


def unregister_docpack_codec(method_id: int) -> None:
    """注销已注册的自定义归档压缩编解码器。"""
    _CUSTOM_CODECS.pop(method_id, None)


def get_docpack_codec(method_id: int) -> CompressionCodec | None:
    """按 ZIP 压缩方式编号查询已注册的自定义编解码器。"""
    return _CUSTOM_CODECS.get(method_id)


@dataclass(frozen=True)
class DocPackEntryMeta:
    """DocPack 归档包中单个条目的精确偏移、压缩方式与完整性元数据。"""

    name: str
    local_header_offset: int
    data_offset: int
    compressed_size: int
    uncompressed_size: int
    compression_method: int
    codec_name: str
    crc32: int
    sha256: str
    content_type: str

    def to_dict(self) -> dict[str, Any]:
        """序列化为可写入 ``_index.json`` 的字典。"""
        return {
            "name": self.name,
            "local_header_offset": self.local_header_offset,
            "data_offset": self.data_offset,
            "compressed_size": self.compressed_size,
            "uncompressed_size": self.uncompressed_size,
            "compression_method": self.compression_method,
            "codec_name": self.codec_name,
            "crc32": self.crc32,
            "sha256": self.sha256,
            "content_type": self.content_type,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DocPackEntryMeta:
        """从索引字典反序列化为 ``DocPackEntryMeta`` 实例。"""
        method = int(payload["compression_method"])
        codec_name = str(payload.get("codec_name") or _METHOD_NAMES.get(method, f"method-{method}"))
        return cls(
            name=str(payload["name"]),
            local_header_offset=int(payload["local_header_offset"]),
            data_offset=int(payload["data_offset"]),
            compressed_size=int(payload["compressed_size"]),
            uncompressed_size=int(payload["uncompressed_size"]),
            compression_method=method,
            codec_name=codec_name,
            crc32=int(payload["crc32"]),
            sha256=str(payload["sha256"]),
            content_type=str(payload.get("content_type") or "application/octet-stream"),
        )


@dataclass(frozen=True)
class DocPackIndex:
    """DocPack 尾部索引结构（对应归档末尾的 ``_index.json``）。"""

    schema_version: str = DOCPACK_SCHEMA_VERSION
    entries: dict[str, DocPackEntryMeta] = field(default_factory=dict)
    index_entry_name: str = DOCPACK_INDEX_ENTRY_NAME
    index_data_offset: int = 0
    index_length: int = 0
    index_sha256: str = ""
    total_size: int = 0

    def get(self, entry_name: str) -> DocPackEntryMeta | None:
        """按规范化条目名查询条目元数据。"""
        normalized = _normalize_entry_name(entry_name)
        return self.entries.get(normalized)

    def entry_names(self) -> list[str]:
        """返回索引中记录的全部条目名称列表。"""
        return list(self.entries.keys())

    def to_dict(self) -> dict[str, Any]:
        """序列化为结构化字典。"""
        return {
            "schema_version": self.schema_version,
            "index_entry_name": self.index_entry_name,
            "index_data_offset": self.index_data_offset,
            "index_length": self.index_length,
            "index_sha256": self.index_sha256,
            "total_size": self.total_size,
            "entries": {name: meta.to_dict() for name, meta in self.entries.items()},
        }

    @classmethod
    def from_dict(
        cls,
        payload: dict[str, Any],
        *,
        index_data_offset: int = 0,
        index_length: int = 0,
        index_sha256: str = "",
        total_size: int = 0,
    ) -> DocPackIndex:
        """从 ``_index.json`` 解析结果构建 ``DocPackIndex``。"""
        raw_entries = payload.get("entries", {})
        entries: dict[str, DocPackEntryMeta] = {}
        if isinstance(raw_entries, dict):
            for key, item in raw_entries.items():
                if isinstance(item, dict):
                    meta = DocPackEntryMeta.from_dict(item)
                    entries[_normalize_entry_name(str(key))] = meta
        elif isinstance(raw_entries, list):
            for item in raw_entries:
                if isinstance(item, dict):
                    meta = DocPackEntryMeta.from_dict(item)
                    entries[_normalize_entry_name(meta.name)] = meta

        return cls(
            schema_version=str(payload.get("schema_version") or DOCPACK_SCHEMA_VERSION),
            entries=entries,
            index_entry_name=str(payload.get("index_entry_name") or DOCPACK_INDEX_ENTRY_NAME),
            index_data_offset=index_data_offset,
            index_length=index_length,
            index_sha256=index_sha256,
            total_size=total_size,
        )


def _normalize_entry_name(name: str) -> str:
    """规范化 ZIP 条目路径并拒绝路径穿越。"""
    normalized = name.replace("\\", "/").lstrip("/")
    if not normalized or normalized.endswith("/"):
        raise ValueError(f"非法 DocPack 条目名称: {name!r}")
    parts = normalized.split("/")
    if any(part in ("", ".", "..") for part in parts) or ":" in parts[0]:
        raise ValueError(f"检测到非法 DocPack 条目路径: {name!r}")
    return normalized


def _guess_content_type(entry_name: str) -> str:
    """按条目扩展名推断 MIME Content-Type。"""
    lower = entry_name.lower()
    for ext, content_type in _CONTENT_TYPE_BY_EXT.items():
        if lower.endswith(ext):
            return content_type
    return "application/octet-stream"


def _raw_deflate_compress(raw_bytes: bytes) -> bytes:
    """执行标准 ZIP 原始 Deflate（wbits=-15）压缩。"""
    compressor = zlib.compressobj(6, zlib.DEFLATED, -zlib.MAX_WBITS)
    return compressor.compress(raw_bytes) + compressor.flush()


def _select_compression(
    entry_name: str,
    raw_bytes: bytes,
    *,
    preferred_compression: int = ZIP_METHOD_ZSTD,
) -> tuple[int, str, bytes]:
    """按条目类型与体积执行自适应压缩选择（元数据/小载荷/预压缩媒体直存，文本/JSON 默认 Zstd Codec 93）。"""
    lower = entry_name.lower()
    if lower in _ALWAYS_STORE_NAMES or len(raw_bytes) < _MIN_COMPRESS_BYTES or lower.endswith(_PRECOMPRESSED_EXTENSIONS):
        return ZIP_METHOD_STORE, "store", raw_bytes

    if preferred_compression == ZIP_METHOD_STORE:
        return ZIP_METHOD_STORE, "store", raw_bytes

    if preferred_compression == ZIP_METHOD_ZSTD:
        zstd_codec = get_docpack_codec(ZIP_METHOD_ZSTD)
        if zstd_codec is not None:
            zstd_data = zstd_codec.compress(raw_bytes)
            if len(zstd_data) < len(raw_bytes):
                return zstd_codec.method_id, zstd_codec.name, zstd_data
            return ZIP_METHOD_STORE, "store", raw_bytes
    elif preferred_compression not in (ZIP_METHOD_DEFLATE, ZIP_METHOD_STORE):
        custom_codec = get_docpack_codec(preferred_compression)
        if custom_codec is not None:
            compressed = custom_codec.compress(raw_bytes)
            if len(compressed) < len(raw_bytes):
                return custom_codec.method_id, custom_codec.name, compressed
            return ZIP_METHOD_STORE, "store", raw_bytes

    deflated = _raw_deflate_compress(raw_bytes)
    if len(deflated) < len(raw_bytes):
        return ZIP_METHOD_DEFLATE, "deflate", deflated
    return ZIP_METHOD_STORE, "store", raw_bytes


def _decompress_entry_payload(
    method: int,
    compressed_bytes: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_ZSTD_UNCOMPRESSED_BYTES,
) -> bytes:
    """按 ZIP 压缩方式有界解压单个条目载荷，防解压炸弹。"""
    if method == ZIP_METHOD_STORE:
        if len(compressed_bytes) > max_uncompressed_bytes:
            raise ValueError(f"DocPack STORE 条目体积 {len(compressed_bytes)} 超出上限 {max_uncompressed_bytes}")
        return compressed_bytes
    if method == ZIP_METHOD_DEFLATE:
        decompressor = zlib.decompressobj(-zlib.MAX_WBITS)
        out = decompressor.decompress(compressed_bytes, max_uncompressed_bytes + 1)
        if len(out) > max_uncompressed_bytes or decompressor.unconsumed_tail:
            raise ValueError(f"Deflate 解压体积超出上限 {max_uncompressed_bytes} 字节")
        tail = decompressor.flush()
        if len(out) + len(tail) > max_uncompressed_bytes:
            raise ValueError(f"Deflate 解压体积超出上限 {max_uncompressed_bytes} 字节")
        return out + tail

    codec = get_docpack_codec(method)
    if codec is not None:
        if codec is DEFAULT_ZSTD_CODEC:
            return zstd_decompress_bounded(compressed_bytes, max_uncompressed_bytes=max_uncompressed_bytes)
        decompressed = codec.decompress(compressed_bytes)
        if len(decompressed) > max_uncompressed_bytes:
            raise ValueError(f"DocPack 自定义编解码器 {codec.name} 解压体积超出上限 {max_uncompressed_bytes} 字节")
        return decompressed

    raise ValueError(f"不支持的 DocPack 压缩方式: {method}")


def _pack_local_header(
    name_bytes: bytes,
    *,
    method: int,
    crc32: int,
    compressed_size: int,
    uncompressed_size: int,
) -> bytes:
    """编码带显式 16 字节 ZIP64 扩展字段（0x0001）的 Local File Header。"""
    zip64_extra = struct.pack(
        "<HHQQ",
        _ZIP64_EXTRA_TAG,
        16,
        uncompressed_size,
        compressed_size,
    )
    fixed_header = struct.pack(
        "<4sHHHHHIIIHH",
        _ZIP_LOCAL_HEADER_SIG,
        _ZIP64_VERSION_NEEDED,
        _ZIP_UTF8_FLAG,
        method,
        _ZIP_DOS_TIME,
        _ZIP_DOS_DATE,
        crc32,
        _ZIP_UINT32_MAX,
        _ZIP_UINT32_MAX,
        len(name_bytes),
        len(zip64_extra),
    )
    return fixed_header + name_bytes + zip64_extra


def _pack_central_header(
    name_bytes: bytes,
    *,
    method: int,
    crc32: int,
    compressed_size: int,
    uncompressed_size: int,
    local_header_offset: int,
) -> bytes:
    """编码带显式 24 字节 ZIP64 扩展字段（0x0001）的 Central Directory Header。"""
    zip64_extra = struct.pack(
        "<HHQQQ",
        _ZIP64_EXTRA_TAG,
        24,
        uncompressed_size,
        compressed_size,
        local_header_offset,
    )
    fixed_header = struct.pack(
        "<4sHHHHHHIIIHHHHHII",
        _ZIP_CENTRAL_HEADER_SIG,
        _ZIP64_VERSION_MADE_BY,
        _ZIP64_VERSION_NEEDED,
        _ZIP_UTF8_FLAG,
        method,
        _ZIP_DOS_TIME,
        _ZIP_DOS_DATE,
        crc32,
        _ZIP_UINT32_MAX,
        _ZIP_UINT32_MAX,
        len(name_bytes),
        len(zip64_extra),
        0,
        0,
        0,
        _ZIP_DEFAULT_EXTERNAL_ATTR,
        _ZIP_UINT32_MAX,
    )
    return fixed_header + name_bytes + zip64_extra


def _pack_zip64_eocd_and_tail(
    *,
    entry_count: int,
    cd_size: int,
    cd_offset: int,
    zip64_eocd_offset: int,
    comment_bytes: bytes,
) -> bytes:
    r"""编码 ZIP64 EOCD（PK\x06\x06）、ZIP64 EOCD Locator（PK\x06\x07）与标准 EOCD（PK\x05\x06）。"""
    if len(comment_bytes) > _ZIP_UINT16_MAX:
        raise ValueError("EOCD 注释长度超过 65535 字节上限")

    zip64_eocd = struct.pack(
        "<4sQHHIIQQQQ",
        _ZIP_EOCD64_SIG,
        44,
        _ZIP64_VERSION_MADE_BY,
        _ZIP64_VERSION_NEEDED,
        0,
        0,
        entry_count,
        entry_count,
        cd_size,
        cd_offset,
    )
    zip64_locator = struct.pack(
        "<4sIQI",
        _ZIP_EOCD64_LOCATOR_SIG,
        0,
        zip64_eocd_offset,
        1,
    )
    standard_eocd = struct.pack(
        "<4sHHHHIIH",
        _ZIP_EOCD_SIG,
        0,
        0,
        _ZIP_UINT16_MAX,
        _ZIP_UINT16_MAX,
        _ZIP_UINT32_MAX,
        _ZIP_UINT32_MAX,
        len(comment_bytes),
    )
    return zip64_eocd + zip64_locator + standard_eocd + comment_bytes


def build_indexed_zip64_docpack(
    *,
    manifest: dict[str, Any],
    dom_payload: dict[str, Any],
    chunks_payload: list[dict[str, Any]],
    extra_entries: dict[str, bytes] | None = None,
    preferred_compression: int = ZIP_METHOD_ZSTD,
    prefer_zstd: bool | None = None,
) -> bytes:
    """构建显式标准 ZIP64 结构的 Indexed DocPack 归档字节流。

    每个条目均写入标准 ZIP64 Local Header 与 Central Directory 扩展字段，
    默认对可压缩条目使用原生 Zstd Codec 93（同时兼容 DEFLATE 与 STORE），
    归档末尾以无压缩（``ZIP_STORED``）方式追加 ``_index.json`` 并在 EOCD 注释中写入
    ``LOOM_DOCPACK_IDX:<data_offset>:<length>:<sha256_16>`` 指针，支持单次尾部 Range 读取索引。

    Args:
        manifest: 文档归档基础清单字典。
        dom_payload: 序列化后的 Unified DOM 字典。
        chunks_payload: 序列化后的文档切块列表。
        extra_entries: 可选附加条目字典（如 ``tables/{node_id}.html`` 或图片资产）。
        preferred_compression: 可压缩条目的首选 ZIP 压缩方式，默认 ``ZIP_METHOD_ZSTD`` (93)。
        prefer_zstd: 向后兼容开关；显式传入 ``True``/``False`` 时覆盖 ``preferred_compression``。

    Returns:
        可通过 ``DocPackRangeReader`` 按 Range 随机访问的标准 ZIP64 字节流。
    """
    effective_compression = preferred_compression
    if prefer_zstd is True:
        effective_compression = ZIP_METHOD_ZSTD
    elif prefer_zstd is False:
        effective_compression = ZIP_METHOD_DEFLATE

    dom_bytes = json.dumps(dom_payload, ensure_ascii=False, indent=2).encode("utf-8")
    chunks_bytes = json.dumps(chunks_payload, ensure_ascii=False, indent=2).encode("utf-8")

    normalized_extras: list[tuple[str, bytes]] = []
    seen_names: set[str] = {
        "manifest.json",
        "dom.json",
        "chunks.json",
        DOCPACK_INDEX_ENTRY_NAME,
    }
    if extra_entries:
        for raw_name, raw_data in extra_entries.items():
            norm_name = _normalize_entry_name(raw_name)
            if norm_name in seen_names:
                raise ValueError(f"重复或保留的 DocPack 条目名: {norm_name}")
            seen_names.add(norm_name)
            normalized_extras.append((norm_name, bytes(raw_data)))

    files_summary: dict[str, dict[str, Any]] = {
        "dom.json": {
            "size_bytes": len(dom_bytes),
            "sha256": hashlib.sha256(dom_bytes).hexdigest(),
        },
        "chunks.json": {
            "size_bytes": len(chunks_bytes),
            "sha256": hashlib.sha256(chunks_bytes).hexdigest(),
        },
    }
    for extra_name, extra_data in normalized_extras:
        files_summary[extra_name] = {
            "size_bytes": len(extra_data),
            "sha256": hashlib.sha256(extra_data).hexdigest(),
        }

    indexed_manifest = {
        **manifest,
        "schema_version": DOCPACK_SCHEMA_VERSION,
        "files": files_summary,
    }
    manifest_bytes = json.dumps(indexed_manifest, ensure_ascii=False, indent=2).encode("utf-8")

    ordered_payloads: list[tuple[str, bytes]] = [
        ("manifest.json", manifest_bytes),
        ("dom.json", dom_bytes),
        ("chunks.json", chunks_bytes),
        *normalized_extras,
    ]

    output = bytearray()
    entry_metas: list[DocPackEntryMeta] = []

    for entry_name, raw_bytes in ordered_payloads:
        method, codec_name, compressed_bytes = _select_compression(
            entry_name,
            raw_bytes,
            preferred_compression=effective_compression,
        )
        crc_val = zlib.crc32(raw_bytes) & _ZIP_UINT32_MAX
        sha_val = hashlib.sha256(raw_bytes).hexdigest()
        name_bytes = entry_name.encode("utf-8")

        local_header_offset = len(output)
        local_header = _pack_local_header(
            name_bytes,
            method=method,
            crc32=crc_val,
            compressed_size=len(compressed_bytes),
            uncompressed_size=len(raw_bytes),
        )
        output.extend(local_header)
        data_offset = len(output)
        output.extend(compressed_bytes)

        entry_metas.append(
            DocPackEntryMeta(
                name=entry_name,
                local_header_offset=local_header_offset,
                data_offset=data_offset,
                compressed_size=len(compressed_bytes),
                uncompressed_size=len(raw_bytes),
                compression_method=method,
                codec_name=codec_name,
                crc32=crc_val,
                sha256=sha_val,
                content_type=_guess_content_type(entry_name),
            ),
        )

    index_payload = {
        "schema_version": DOCPACK_SCHEMA_VERSION,
        "entries": {meta.name: meta.to_dict() for meta in entry_metas},
    }
    index_bytes = json.dumps(index_payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    index_crc = zlib.crc32(index_bytes) & _ZIP_UINT32_MAX
    index_sha256 = hashlib.sha256(index_bytes).hexdigest()
    index_name_bytes = DOCPACK_INDEX_ENTRY_NAME.encode("utf-8")

    index_local_offset = len(output)
    index_local_header = _pack_local_header(
        index_name_bytes,
        method=ZIP_METHOD_STORE,
        crc32=index_crc,
        compressed_size=len(index_bytes),
        uncompressed_size=len(index_bytes),
    )
    output.extend(index_local_header)
    index_data_offset = len(output)
    output.extend(index_bytes)

    all_cd_metas: list[DocPackEntryMeta] = [
        *entry_metas,
        DocPackEntryMeta(
            name=DOCPACK_INDEX_ENTRY_NAME,
            local_header_offset=index_local_offset,
            data_offset=index_data_offset,
            compressed_size=len(index_bytes),
            uncompressed_size=len(index_bytes),
            compression_method=ZIP_METHOD_STORE,
            codec_name="store",
            crc32=index_crc,
            sha256=index_sha256,
            content_type="application/json",
        ),
    ]

    cd_offset = len(output)
    for meta in all_cd_metas:
        output.extend(
            _pack_central_header(
                meta.name.encode("utf-8"),
                method=meta.compression_method,
                crc32=meta.crc32,
                compressed_size=meta.compressed_size,
                uncompressed_size=meta.uncompressed_size,
                local_header_offset=meta.local_header_offset,
            ),
        )
    cd_size = len(output) - cd_offset

    zip64_eocd_offset = len(output)
    comment_str = f"{DOCPACK_EOCD_COMMENT_PREFIX}{index_data_offset}:{len(index_bytes)}:{index_sha256[:16]}"
    comment_bytes = comment_str.encode("ascii")

    output.extend(
        _pack_zip64_eocd_and_tail(
            entry_count=len(all_cd_metas),
            cd_size=cd_size,
            cd_offset=cd_offset,
            zip64_eocd_offset=zip64_eocd_offset,
            comment_bytes=comment_bytes,
        ),
    )
    return bytes(output)


def _extract_eocd_comment(tail_bytes: bytes) -> str:
    """从尾部字节窗口定位标准 EOCD 记录并提取注释文本。"""
    search_end = len(tail_bytes)
    while search_end >= 22:
        eocd_pos = tail_bytes.rfind(_ZIP_EOCD_SIG, 0, search_end)
        if eocd_pos == -1:
            break
        if eocd_pos + 22 <= len(tail_bytes):
            comment_len = struct.unpack_from("<H", tail_bytes, eocd_pos + 20)[0]
            if eocd_pos + 22 + comment_len == len(tail_bytes):
                return tail_bytes[eocd_pos + 22 :].decode("utf-8", errors="strict")
        search_end = eocd_pos
    raise ValueError("无法在 DocPack 尾部定位有效的 ZIP EOCD 记录")


def _parse_index_pointer_comment(comment: str) -> tuple[int, int, str]:
    """解析 EOCD 注释中的 ``LOOM_DOCPACK_IDX:<offset>:<length>:<sha256_16>`` 指针。"""
    stripped = comment.strip()
    if not stripped.startswith(DOCPACK_EOCD_COMMENT_PREFIX):
        raise ValueError(f"DocPack EOCD 缺少索引指针前缀: {stripped!r}")
    body = stripped[len(DOCPACK_EOCD_COMMENT_PREFIX) :]
    parts = body.split(":")
    if len(parts) != 3:
        raise ValueError(f"DocPack EOCD 索引指针格式非法: {stripped!r}")
    offset = int(parts[0])
    length = int(parts[1])
    sha_prefix = parts[2].lower()
    if offset < 0 or length <= 0 or len(sha_prefix) != 16:
        raise ValueError(f"DocPack EOCD 索引指针字段越界: {stripped!r}")
    return offset, length, sha_prefix


class DocPackRangeReader:
    """基于 HTTP Range 协议的 DocPack 随机访问读取器（永不整包下载）。"""

    @staticmethod
    async def read_index(
        storage: RangeReadableStorage,
        bucket: str,
        key: str,
        tail_bytes: int = 4096,
    ) -> DocPackIndex:
        """通过 ``head_object`` 与单次尾部 Range 读取解析 ``_index.json``。

        Args:
            storage: 实现 ``RangeReadableStorage`` 协议的对象存储客户端。
            bucket: 目标存储桶名。
            key: DocPack 对象键。
            tail_bytes: 首次尾部探测窗口大小（默认 4096 字节）。

        Returns:
            解析并校验完整性后的 ``DocPackIndex`` 对象。

        Raises:
            ValueError: 当对象元信息缺失、EOCD 指针非法或索引摘要校验失败时抛出。
        """
        head_meta = await storage.head_object(bucket, key)
        raw_length = head_meta.get("ContentLength")
        if raw_length is None:
            raw_length = head_meta.get("content_length")
        if not isinstance(raw_length, int) or raw_length <= 0:
            raise ValueError(f"DocPack head_object 未返回有效对象长度: {head_meta!r}")

        total_size = raw_length
        probe_size = max(int(tail_bytes), 256)
        tail_start = max(0, total_size - probe_size)
        tail_end = total_size - 1
        tail_buf = await storage.get_object_range(bucket, key, start=tail_start, end=tail_end)

        comment = _extract_eocd_comment(tail_buf)
        index_offset, index_length, expected_sha16 = _parse_index_pointer_comment(comment)
        if index_offset + index_length > total_size:
            raise ValueError(f"DocPack 索引区间 [{index_offset}, {index_offset + index_length}) 超出对象大小 {total_size}")

        if index_offset >= tail_start and index_offset + index_length <= tail_start + len(tail_buf):
            rel_start = index_offset - tail_start
            index_bytes = tail_buf[rel_start : rel_start + index_length]
        else:
            index_bytes = await storage.get_object_range(
                bucket,
                key,
                start=index_offset,
                end=index_offset + index_length - 1,
            )

        if len(index_bytes) != index_length:
            raise ValueError(f"读取 DocPack 索引长度不匹配: 期望 {index_length}，实际 {len(index_bytes)}")

        actual_sha256 = hashlib.sha256(index_bytes).hexdigest()
        if actual_sha256[:16] != expected_sha16:
            raise ValueError(f"DocPack 索引 SHA-256 校验失败: 期望前缀 {expected_sha16}，实际 {actual_sha256[:16]}")

        parsed = json.loads(index_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("DocPack _index.json 顶层结构必须为 JSON 对象")

        return DocPackIndex.from_dict(
            parsed,
            index_data_offset=index_offset,
            index_length=index_length,
            index_sha256=actual_sha256,
            total_size=total_size,
        )

    @staticmethod
    async def read_entry(
        storage: RangeReadableStorage,
        bucket: str,
        key: str,
        entry_name: str,
        index: DocPackIndex | None = None,
        *,
        max_uncompressed_bytes: int = DEFAULT_MAX_ZSTD_UNCOMPRESSED_BYTES,
    ) -> bytes:
        """按条目精确偏移单次 Range 读取、有界按需解压并校验 CRC32 与 SHA-256。

        Args:
            storage: 实现 ``RangeReadableStorage`` 协议的对象存储客户端。
            bucket: 目标存储桶名。
            key: DocPack 对象键。
            entry_name: 目标条目名（如 ``manifest.json``、``dom.json``、``tables/t1.html``）。
            index: 可选已读取的 ``DocPackIndex``；传入时跳过索引读取直接单次切片。
            max_uncompressed_bytes: 单条目允许的最大解压字节上限（解压炸弹防线）。

        Returns:
            解压并通过 CRC32 与 SHA-256 双重校验的原始条目字节流。

        Raises:
            KeyError: 当目标条目不存在于索引中时抛出。
            ValueError: 当读取长度、压缩算法、解压体积上限、CRC32 或 SHA-256 校验失败时抛出。
        """
        normalized_name = _normalize_entry_name(entry_name)
        active_index = index if index is not None else await DocPackRangeReader.read_index(storage, bucket, key)

        if normalized_name == active_index.index_entry_name and normalized_name not in active_index.entries:
            if active_index.index_length <= 0:
                raise KeyError(f"DocPack 条目不存在: {entry_name}")
            index_slice = await storage.get_object_range(
                bucket,
                key,
                start=active_index.index_data_offset,
                end=active_index.index_data_offset + active_index.index_length - 1,
            )
            if active_index.index_sha256 and hashlib.sha256(index_slice).hexdigest() != active_index.index_sha256:
                raise ValueError("DocPack _index.json SHA-256 校验失败")
            return index_slice

        meta = active_index.entries.get(normalized_name)
        if meta is None:
            raise KeyError(f"DocPack 条目不存在: {entry_name}")

        if meta.uncompressed_size > max_uncompressed_bytes:
            raise ValueError(f"DocPack 条目 {normalized_name} 声明解压体积 {meta.uncompressed_size} 字节超出上限 {max_uncompressed_bytes} 字节")

        if meta.compressed_size == 0:
            compressed_bytes = b""
        else:
            compressed_bytes = await storage.get_object_range(
                bucket,
                key,
                start=meta.data_offset,
                end=meta.data_offset + meta.compressed_size - 1,
            )
            if len(compressed_bytes) != meta.compressed_size:
                raise ValueError(f"DocPack 条目 {normalized_name} Range 长度不匹配: 期望 {meta.compressed_size}，实际 {len(compressed_bytes)}")

        raw_bytes = _decompress_entry_payload(
            meta.compression_method,
            compressed_bytes,
            max_uncompressed_bytes=max_uncompressed_bytes,
        )
        if len(raw_bytes) != meta.uncompressed_size:
            raise ValueError(f"DocPack 条目 {normalized_name} 解压长度不匹配: 期望 {meta.uncompressed_size}，实际 {len(raw_bytes)}")

        actual_crc = zlib.crc32(raw_bytes) & _ZIP_UINT32_MAX
        if actual_crc != meta.crc32:
            raise ValueError(f"DocPack 条目 {normalized_name} CRC32 校验失败: 期望 {meta.crc32:#x}，实际 {actual_crc:#x}")

        actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha256 != meta.sha256:
            raise ValueError(f"DocPack 条目 {normalized_name} SHA-256 校验失败")

        return raw_bytes


__all__ = [
    "DEFAULT_MAX_ZSTD_UNCOMPRESSED_BYTES",
    "DEFAULT_ZSTD_CODEC",
    "DOCPACK_EOCD_COMMENT_PREFIX",
    "DOCPACK_INDEX_ENTRY_NAME",
    "DOCPACK_SCHEMA_VERSION",
    "ZIP_METHOD_DEFLATE",
    "ZIP_METHOD_STORE",
    "ZIP_METHOD_ZSTD",
    "CompressionCodec",
    "DocPackEntryMeta",
    "DocPackIndex",
    "DocPackRangeReader",
    "RangeReadableStorage",
    "build_indexed_zip64_docpack",
    "get_docpack_codec",
    "register_docpack_codec",
    "unregister_docpack_codec",
    "zstd_compress",
    "zstd_decompress_bounded",
]
