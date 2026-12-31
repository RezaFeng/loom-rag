# -*- coding: utf-8 -*-
"""单元测试：DocPack 归档包 EMF/WMF 预览转换（preview=true vs 默认下载原件）。"""

from __future__ import annotations

import asyncio
import base64
import hashlib
from collections.abc import AsyncIterator
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.api.v1.routes import documents as documents_routes
from app.core.custom_exception import CustomException
from app.services.evidence import reader as evidence_reader

_MINIMAL_EMF = b"\x01\x00\x00\x00" + b"\x00" * 36 + b" EMF" + b"\x00" * 64
_FAKE_PNG = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDRfake-png"
_FAKE_EMBEDDED_PNG = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDRembedded-png"
_FAKE_JPG = b"\xff\xd8\xff\xe0fake-jpeg\xff\xd9"


class _FakeEntryMeta:
    def __init__(self, name: str, content_type: str, data: bytes) -> None:
        self.name = name
        self.content_type = content_type
        self.sha256 = hashlib.sha256(data).hexdigest()

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "content_type": self.content_type,
            "sha256": self.sha256,
            "uncompressed_size": 100,
        }


class _FakeDocPackIndex:
    def __init__(self, entries: dict[str, _FakeEntryMeta]) -> None:
        self.entries = entries

    def get(self, name: str) -> _FakeEntryMeta | None:
        return self.entries.get(name)


class _FakeDb:
    def in_transaction(self) -> bool:
        return False

    async def rollback(self) -> None:
        return None


def _patch_docpack(
    monkeypatch: pytest.MonkeyPatch,
    entry_map: dict[str, tuple[str, bytes]],
) -> None:
    visible = SimpleNamespace(
        doc_uid="doc-emf-001",
        active_version=1,
        active_build_uid="bld-001",
        docpack_object_key="docpacks/doc-emf-001.zip",
    )
    index = _FakeDocPackIndex({name: _FakeEntryMeta(name, mime, data) for name, (mime, data) in entry_map.items()})
    fake_storage = SimpleNamespace(bucket_docpack="docpacks", close=AsyncMock())

    monkeypatch.setattr(evidence_reader, "resolve_visible_document", AsyncMock(return_value=visible))
    monkeypatch.setattr(evidence_reader.DocPackRangeReader, "read_index", AsyncMock(return_value=index))

    async def _read_entry(_storage: object, _bucket: str, _key: str, entry_name: str, index: object = None) -> bytes:
        if entry_name not in entry_map:
            raise KeyError(entry_name)
        return entry_map[entry_name][1]

    monkeypatch.setattr(evidence_reader.DocPackRangeReader, "read_entry", _read_entry)
    monkeypatch.setattr(evidence_reader, "_resolve_storage_client", lambda *_args, **_kwargs: fake_storage)


def test_docpack_emf_preview_converts_to_png(monkeypatch: pytest.MonkeyPatch) -> None:
    """preview=True 时将 EMF 转换为 PNG base64 返回并更新 size_bytes 与 sha256。"""
    _patch_docpack(monkeypatch, {"assets/fig1.emf": ("image/x-emf", _MINIMAL_EMF)})
    calls: list[bytes] = []

    def _fake_render(raw: bytes) -> bytes:
        calls.append(raw)
        return _FAKE_PNG

    monkeypatch.setattr(evidence_reader, "render_metafile_to_png", _fake_render)

    result = asyncio.run(
        evidence_reader.read_document_docpack(
            _FakeDb(),  # type: ignore[arg-type]
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="doc-emf-001",
            entry_name="assets/fig1.emf",
            render_preview=True,
        )
    )

    assert calls == [_MINIMAL_EMF]
    assert result["content_type"] == "image/png"
    assert result["content_encoding"] == "base64"
    decoded = base64.b64decode(result["content"])
    assert decoded == _FAKE_PNG
    assert decoded.startswith(b"\x89PNG\r\n\x1a\n")
    assert result["size_bytes"] == len(_FAKE_PNG)
    assert result["sha256"] == hashlib.sha256(_FAKE_PNG).hexdigest()


def test_docpack_emf_download_returns_raw_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    """preview=False 时原样返回 EMF 字节，不调用转换函数。"""
    _patch_docpack(monkeypatch, {"assets/fig1.emf": ("image/x-emf", _MINIMAL_EMF)})

    def _must_not_call(_raw: bytes) -> bytes:
        raise AssertionError("render_preview=False must not convert EMF")

    monkeypatch.setattr(evidence_reader, "render_metafile_to_png", _must_not_call)

    result = asyncio.run(
        evidence_reader.read_document_docpack(
            _FakeDb(),  # type: ignore[arg-type]
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="doc-emf-001",
            entry_name="assets/fig1.emf",
            render_preview=False,
        )
    )

    assert result["content_type"] == "image/x-emf"
    assert result["content_encoding"] == "base64"
    assert base64.b64decode(result["content"]) == _MINIMAL_EMF


def test_docpack_emf_preview_fallback_and_413_passthrough(monkeypatch: pytest.MonkeyPatch) -> None:
    """转换失败时回退内嵌 PNG 提取，遇到 413/41302 预算异常时原样透传。"""
    _patch_docpack(monkeypatch, {"assets/fig1.emf": ("image/x-emf", _MINIMAL_EMF)})

    def _fail_render(_raw: bytes) -> bytes:
        raise RuntimeError("metafile-render failed")

    monkeypatch.setattr(evidence_reader, "render_metafile_to_png", _fail_render)
    monkeypatch.setattr(evidence_reader, "extract_emf_embedded_png", lambda _raw: _FAKE_EMBEDDED_PNG)

    fallback = asyncio.run(
        evidence_reader.read_document_docpack(
            _FakeDb(),  # type: ignore[arg-type]
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="doc-emf-001",
            entry_name="assets/fig1.emf",
            render_preview=True,
        )
    )
    assert fallback["content_type"] == "image/png"
    assert base64.b64decode(fallback["content"]) == _FAKE_EMBEDDED_PNG

    def _too_large(_raw: bytes) -> bytes:
        raise CustomException(status_code=413, detail="too large", custom_code=41302)

    monkeypatch.setattr(evidence_reader, "render_metafile_to_png", _too_large)
    with pytest.raises(CustomException) as exc_info:
        asyncio.run(
            evidence_reader.read_document_docpack(
                _FakeDb(),  # type: ignore[arg-type]
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="doc-emf-001",
                entry_name="assets/fig1.emf",
                render_preview=True,
            )
        )
    assert exc_info.value.status_code == 413
    assert exc_info.value.custom_code == 41302


def test_docpack_non_emf_skips_conversion(monkeypatch: pytest.MonkeyPatch) -> None:
    """非 EMF/WMF 资源（如 JPEG）即使 preview=True 也不触发图元转换。"""
    _patch_docpack(monkeypatch, {"assets/photo.jpg": ("image/jpeg", _FAKE_JPG)})

    def _must_not_call(_raw: bytes) -> bytes:
        raise AssertionError("JPEG must not call metafile converter")

    monkeypatch.setattr(evidence_reader, "render_metafile_to_png", _must_not_call)

    result = asyncio.run(
        evidence_reader.read_document_docpack(
            _FakeDb(),  # type: ignore[arg-type]
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="doc-emf-001",
            entry_name="assets/photo.jpg",
            render_preview=True,
        )
    )
    assert result["content_type"] == "image/jpeg"
    assert result["content_encoding"] == "base64"
    assert base64.b64decode(result["content"]) == _FAKE_JPG


def test_docpack_route_forwards_preview_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """HTTP 路由正确透传 preview=true 到 read_document_docpack。"""
    captured: dict[str, object] = {}

    async def _fake_read_docpack(_db: object, **kwargs: object) -> dict[str, object]:
        captured.update(kwargs)
        return {
            "doc_uid": "doc-emf-001",
            "doc_version": 1,
            "build_uid": "bld-001",
            "active_build_uid": "bld-001",
            "docpack_object_key": "docpacks/doc-emf-001.zip",
            "entries": [],
            "entry_name": "assets/fig1.emf",
            "content_type": "image/png",
            "content_encoding": "base64",
            "size_bytes": len(_FAKE_PNG),
            "sha256": hashlib.sha256(_FAKE_PNG).hexdigest(),
            "content": base64.b64encode(_FAKE_PNG).decode("ascii"),
        }

    monkeypatch.setattr(documents_routes, "read_document_docpack", _fake_read_docpack)

    app = FastAPI()
    app.include_router(documents_routes.router, prefix="/v1")
    app.dependency_overrides[get_tenant_scope] = lambda: TenantScope(
        tenant_id="t1",
        kb_id="kb1",
        authorized_kb_ids=frozenset({"kb1"}),
    )

    async def _fake_db_dep() -> AsyncIterator[_FakeDb]:
        yield _FakeDb()

    app.dependency_overrides[get_db_session] = _fake_db_dep

    client = TestClient(app)
    resp = client.get("/v1/documents/doc-emf-001/docpack?entry=assets/fig1.emf&preview=true")
    assert resp.status_code == 200
    assert captured["render_preview"] is True
    assert captured["entry_name"] == "assets/fig1.emf"
    assert resp.json()["data"]["content_type"] == "image/png"
