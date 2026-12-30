# -*- coding: utf-8 -*-
"""视觉解析录制回放磁带（VisionCassette）与阶段中间态热缓存（IntermediateCache），零业务依赖。"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

CassetteMode = Literal["replay", "record", "passthrough"]
LiveVisionFetcher = Callable[[int, bytes, str], Awaitable[dict[str, Any] | None]]


def compute_bytes_sha256(payload: bytes) -> str:
    """计算字节流 SHA-256 十六进制摘要。"""
    return hashlib.sha256(payload).hexdigest()


@dataclass(slots=True)
class VisionCassette:
    """按 ``(provider, page_sha256)`` 持久化录制并离线回放视觉解析结果的轻量 VCR。"""

    cassette_dir: Path
    mode: CassetteMode = "replay"
    provider_label: str = "default"
    strict_replay: bool = False
    hits: int = 0
    misses: int = 0
    recorded: int = 0
    live_calls: int = 0
    _in_memory: dict[str, dict[str, Any]] = field(default_factory=dict)

    def _entry_path(self, content_sha256: str) -> Path:
        safe_provider = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in self.provider_label)
        return self.cassette_dir / f"{safe_provider}_{content_sha256[:24]}.json"

    def put_record(self, image_bytes: bytes, payload: dict[str, Any]) -> Path:
        """显式写入一条视觉录制磁带记录（常用于离线合成样本或实网录制）。"""
        sha = compute_bytes_sha256(image_bytes)
        self.cassette_dir.mkdir(parents=True, exist_ok=True)
        path = self._entry_path(sha)
        envelope = {
            "provider": self.provider_label,
            "sha256": sha,
            "payload": payload,
        }
        tmp_path = path.with_suffix(".json.tmp")
        tmp_path.write_text(json.dumps(envelope, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
        tmp_path.replace(path)
        self._in_memory[sha] = payload
        self.recorded += 1
        return path

    def load_record(self, image_bytes: bytes) -> dict[str, Any] | None:
        """按字节摘要查找本地视觉录制记录。"""
        sha = compute_bytes_sha256(image_bytes)
        if sha in self._in_memory:
            self.hits += 1
            return dict(self._in_memory[sha])
        path = self._entry_path(sha)
        if path.exists():
            envelope = json.loads(path.read_text(encoding="utf-8"))
            payload = dict(envelope.get("payload") or {})
            self._in_memory[sha] = payload
            self.hits += 1
            return dict(payload)
        self.misses += 1
        return None

    async def resolve_page(
        self,
        page_no: int,
        image_bytes: bytes,
        mime_type: str,
        *,
        live_fetcher: LiveVisionFetcher | None = None,
    ) -> dict[str, Any] | None:
        """按当前磁带模式解析单页图像：replay 优先读本地，record 落盘真实返回。"""
        if self.mode == "replay":
            cached = self.load_record(image_bytes)
            if cached is not None:
                return cached
            if self.strict_replay:
                sha = compute_bytes_sha256(image_bytes)
                msg = f"VisionCassette 离线回放未命中: page={page_no}, sha256={sha[:16]}"
                raise KeyError(msg)
            return None

        if self.mode == "record":
            cached = self.load_record(image_bytes)
            if cached is not None:
                return cached
            if live_fetcher is None:
                return None
            self.live_calls += 1
            result = await live_fetcher(page_no, image_bytes, mime_type)
            if result is not None:
                self.put_record(image_bytes, result)
            return result

        # passthrough
        if live_fetcher is None:
            return None
        self.live_calls += 1
        return await live_fetcher(page_no, image_bytes, mime_type)


@dataclass(slots=True)
class IntermediateCache:
    """阶段中间产物文件缓存（按原件摘要与阶段名索引），支持跳过前半段解码实现毫秒级热回放。"""

    cache_dir: Path
    hits: int = 0
    writes: int = 0

    def _key_path(self, doc_sha256: str, stage_name: str) -> Path:
        safe_stage = "".join(ch if ch.isalnum() or ch in ("-", "_", ".") else "_" for ch in stage_name)
        return self.cache_dir / f"{doc_sha256[:24]}_{safe_stage}.json"

    def load(self, doc_sha256: str, stage_name: str) -> dict[str, Any] | None:
        """读取已缓存的阶段 JSON 载荷。"""
        path = self._key_path(doc_sha256, stage_name)
        if not path.exists():
            return None
        self.hits += 1
        return dict(json.loads(path.read_text(encoding="utf-8")))

    def save(self, doc_sha256: str, stage_name: str, payload: dict[str, Any]) -> Path:
        """原子写入阶段 JSON 载荷。"""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        path = self._key_path(doc_sha256, stage_name)
        tmp_path = path.with_suffix(".json.tmp")
        tmp_path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        tmp_path.replace(path)
        self.writes += 1
        return path
