# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:09:00
# @Author  : yangyuexiong
# @File    : conftest.py
"""全局测试夹具：隔离 SQLite 数据库、RustFS 本地目录，并提供显式注入的内存混合向量存储 / Embedding 测试替身。"""

import asyncio
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from app.core import config as config_module
from app.db import session as db_session
from app.models.base import Base
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore


@pytest.fixture(autouse=True)
def isolated_rustfs_local_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """为每个测试隔离 RUSTFS_LOCAL_DIR 并默认关闭 ONNX PDF 版面推理（解析测试按需显式开启）。"""
    storage_dir = tmp_path / "loom_storage"
    monkeypatch.setenv("RUSTFS_LOCAL_DIR", str(storage_dir))
    monkeypatch.setenv("PDF_ONNX_LAYOUT_ENABLED", "false")
    config_module.get_config.cache_clear()
    try:
        yield storage_dir
    finally:
        config_module.get_config.cache_clear()


@pytest.fixture
def isolated_db(tmp_path: Path) -> Iterator[Path]:
    """为每个依赖数据库的测试提供独立临时 SQLite 数据库。"""
    db_file = tmp_path / "test_loom_rag.db"
    test_engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")

    async def _setup() -> None:
        """创建当前元数据对应的全部数据表。"""
        async with test_engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    asyncio.run(_setup())
    old_engine = db_session.engine
    db_session.configure_engine(test_engine)
    config_module.get_config.cache_clear()
    try:
        yield db_file
    finally:
        asyncio.run(test_engine.dispose())
        db_session.configure_engine(old_engine)
        config_module.get_config.cache_clear()


@pytest.fixture
def fake_vector_store() -> InMemoryHybridVectorStore:
    """显式注入的内存混合向量存储测试替身（实现 HybridVectorStore 协议）。"""
    return InMemoryHybridVectorStore()


@pytest.fixture
def fake_embedding() -> DeterministicEmbeddingGateway:
    """显式注入的确定性 Embedding 网关测试替身（1024 维，无伪向量本地回退）。"""
    return DeterministicEmbeddingGateway(dimensions=1024)
