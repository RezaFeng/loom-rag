# -*- coding: utf-8 -*-
"""PR31 在线检索证据打包邻块窗口与章节导言附着单元测试。"""

from __future__ import annotations

import asyncio
import inspect
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.components.builtin import ensure_builtin_operators_registered
from app.components.retrieval import build_retrieve_handlers
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus
from app.models.document import KbChunkEvidence
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, DocVisibilitySnapshot, EvidenceSet, RecallHit
from app.retrieval.citations import _estimate_text_tokens, validate_and_pack_evidence
from app.services.evidence.search import _attach_neighbor_and_preamble_context


def _make_chunk(
    chunk_uid: str,
    *,
    doc_uid: str = "doc-1",
    build_uid: str = "build-1",
    chunk_index: int = 8,
    node_id: str = "node-8",
    parent_node_id: str | None = "sec-2",
    heading_path: str = "第2章 操作细则",
    chunk_text: str = "主命中条款正文内容",
    raw_text: str | None = None,
    page_start: int = 3,
    token_count: int = 32,
) -> ChunkRecord:
    resolved_raw = chunk_text if raw_text is None else raw_text
    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id="tenant-pr31",
        kb_id="kb-pr31",
        doc_uid=doc_uid,
        doc_version=1,
        build_uid=build_uid,
        chunk_index=chunk_index,
        node_id=node_id,
        parent_node_id=parent_node_id,
        doc_title="通用运维管理规范",
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=resolved_raw,
        page_start=page_start,
        std_code="STD_2026_01",
        doc_year=2026,
        tag_facets=["doc_type:规范"],
        prov_boxes=[{"page_no": page_start, "bbox": [10, 20, 300, 400], "precision": "exact"}],
        token_count=token_count,
    )


def _make_evidence_row(
    *,
    chunk_uid: str,
    point_id: str,
    chunk_index: int,
    node_id: str,
    parent_node_id: str | None,
    heading_path: str,
    chunk_text: str,
    raw_text: str | None = None,
    raw_text_offset: int = 0,
    doc_uid: str = "doc-1",
    build_uid: str = "build-1",
    tenant_id: str = "tenant-pr31",
    kb_id: str = "kb-pr31",
    page_start: int = 3,
) -> KbChunkEvidence:
    return KbChunkEvidence(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=1,
        generation=1,
        build_uid=build_uid,
        point_id=point_id,
        chunk_uid=chunk_uid,
        chunk_index=chunk_index,
        node_id=node_id,
        parent_node_id=parent_node_id,
        doc_title="通用运维管理规范",
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=raw_text,
        raw_text_offset=raw_text_offset,
        page_start=page_start,
        std_code="STD_2026_01",
        clause_no=None,
        doc_year=2026,
        tag_facets_json=["doc_type:规范"],
        prov_boxes_json=[{"page_no": page_start, "bbox": [10, 20, 300, 400], "precision": "exact"}],
        token_count=max(1, _estimate_text_tokens(chunk_text)),
    )


def test_pr31_ac01_same_section_neighbors_preamble_and_isolation(tmp_path: Path) -> None:
    """PR31-AC01: 同章节前后邻块与章节导言精准附着，严格隔离跨章节、异构建块，并还原偏移压缩 raw_text。"""

    async def _run() -> None:
        db_file = tmp_path / "pr31_ac01.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
        async with engine.begin() as conn:
            await conn.run_sync(KbChunkEvidence.__table__.create)

        session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        try:
            prefix = "【第2章 操作细则】\n"
            c7_raw = "第七块前邻操作准备要求"
            c9_raw = "第九块后邻验收复核要求"
            c1_raw = "第二章导言概述本章适用范围与基本原则"

            async with session_factory() as db:
                db.add_all(
                    [
                        _make_evidence_row(
                            chunk_uid="chk-1",
                            point_id="pt-1",
                            chunk_index=1,
                            node_id="sec-2",
                            parent_node_id=None,
                            heading_path="第2章 操作细则",
                            chunk_text=f"{prefix}{c1_raw}",
                            raw_text=None,
                            raw_text_offset=len(prefix),
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-6-other-sec",
                            point_id="pt-6",
                            chunk_index=6,
                            node_id="node-6",
                            parent_node_id="sec-1",
                            heading_path="第1章 总则",
                            chunk_text="跨章节第六块绝不应串入",
                            raw_text="跨章节第六块绝不应串入",
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-7",
                            point_id="pt-7",
                            chunk_index=7,
                            node_id="node-7",
                            parent_node_id="sec-2",
                            heading_path="第2章 操作细则",
                            chunk_text=f"{prefix}{c7_raw}",
                            raw_text=None,
                            raw_text_offset=len(prefix),
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-8",
                            point_id="pt-8",
                            chunk_index=8,
                            node_id="node-8",
                            parent_node_id="sec-2",
                            heading_path="第2章 操作细则",
                            chunk_text="第八块核心命中条款",
                            raw_text="第八块核心命中条款",
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-9",
                            point_id="pt-9",
                            chunk_index=9,
                            node_id="node-9",
                            parent_node_id="sec-2",
                            heading_path="第2章 操作细则",
                            chunk_text=f"{prefix}{c9_raw}",
                            raw_text=None,
                            raw_text_offset=len(prefix),
                        ),
                        # 异构建同 index 干扰行，绝不允许泄漏
                        _make_evidence_row(
                            chunk_uid="chk-7-stale-build",
                            point_id="pt-7-stale",
                            chunk_index=7,
                            node_id="node-7",
                            parent_node_id="sec-2",
                            heading_path="第2章 操作细则",
                            chunk_text="旧构建残留文本禁止泄漏",
                            raw_text="旧构建残留文本禁止泄漏",
                            build_uid="build-stale",
                        ),
                    ],
                )
                await db.commit()

                hit8 = RecallHit(
                    chunk=_make_chunk(
                        "chk-8",
                        chunk_index=8,
                        node_id="node-8",
                        parent_node_id="sec-2",
                        heading_path="第2章 操作细则",
                        chunk_text="第八块核心命中条款",
                    ),
                    score=0.92,
                    channel="dense",
                    rank=1,
                )
                evidence_set = validate_and_pack_evidence(
                    [hit8],
                    top_k=8,
                    max_tokens=3500,
                    enforce_current_version=False,
                    enforce_source_required=True,
                )

                # neighbor_window=2 会尝试查 6,7 与 9,10；第 6 块跨章节必须被过滤掉
                enriched = await _attach_neighbor_and_preamble_context(
                    db,
                    tenant_id="tenant-pr31",
                    kb_id="kb-pr31",
                    evidence_set=evidence_set,
                    attach_neighbors=True,
                    neighbor_window=2,
                    attach_section_preamble=True,
                    max_context_tokens_per_hit=240,
                )

                assert len(enriched.evidences) == 1
                ev0 = enriched.evidences[0]
                assert ev0["ref_id"] == "c1"
                assert ev0["anchor"] == "[ref:c1]"
                assert ev0["content"] == "[ref:c1] 第八块核心命中条款"
                assert ev0["raw_text"] == "第八块核心命中条款"
                assert ev0["context_before"] == c7_raw
                assert ev0["context_after"] == c9_raw
                assert ev0["section_preamble"] == c1_raw
                assert "跨章节第六块" not in ev0["context_before"]
                assert "旧构建残留文本" not in ev0["context_before"]
                assert len(enriched.citations) == 1
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr31_ac02_long_doc_chunk_index_2600_single_sql_query(tmp_path: Path) -> None:
    """PR31-AC02: 超长文档 chunk_index=2600（>2000 块）仅发 1 次 SQL 批量查出 2599/2601 邻块与章节导言。"""

    async def _run() -> None:
        db_file = tmp_path / "pr31_ac02.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
        async with engine.begin() as conn:
            await conn.run_sync(KbChunkEvidence.__table__.create)

        session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        executed_sql: list[str] = []

        def _on_before_cursor_execute(
            conn: Any,
            cursor: Any,
            statement: str,
            parameters: Any,
            context: Any,
            executemany: bool,
        ) -> None:
            del conn, cursor, parameters, context, executemany
            if statement.lstrip().upper().startswith("SELECT"):
                executed_sql.append(statement)

        try:
            async with session_factory() as db:
                db.add_all(
                    [
                        _make_evidence_row(
                            chunk_uid="chk-sec26-preamble",
                            point_id="pt-sec26-0",
                            chunk_index=120,
                            node_id="sec-26",
                            parent_node_id=None,
                            heading_path="第26章 超长手册附则",
                            chunk_text="第二十六章导言说明长手册附录规则",
                            raw_text="第二十六章导言说明长手册附录规则",
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-2599",
                            point_id="pt-2599",
                            chunk_index=2599,
                            node_id="node-2599",
                            parent_node_id="sec-26",
                            heading_path="第26章 超长手册附则",
                            chunk_text="第2599块前置参数校验步骤",
                            raw_text="第2599块前置参数校验步骤",
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-2600",
                            point_id="pt-2600",
                            chunk_index=2600,
                            node_id="node-2600",
                            parent_node_id="sec-26",
                            heading_path="第26章 超长手册附则",
                            chunk_text="第2600块核心命中内容",
                            raw_text="第2600块核心命中内容",
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-2601",
                            point_id="pt-2601",
                            chunk_index=2601,
                            node_id="node-2601",
                            parent_node_id="sec-26",
                            heading_path="第26章 超长手册附则",
                            chunk_text="第2601块后置归档与留痕要求",
                            raw_text="第2601块后置归档与留痕要求",
                        ),
                    ],
                )
                await db.commit()

                hit2600 = RecallHit(
                    chunk=_make_chunk(
                        "chk-2600",
                        chunk_index=2600,
                        node_id="node-2600",
                        parent_node_id="sec-26",
                        heading_path="第26章 超长手册附则",
                        chunk_text="第2600块核心命中内容",
                    ),
                    score=0.95,
                    channel="bm25",
                    rank=1,
                )
                evidence_set = validate_and_pack_evidence(
                    [hit2600],
                    top_k=8,
                    max_tokens=3500,
                    enforce_current_version=False,
                    enforce_source_required=True,
                )

                event.listen(engine.sync_engine, "before_cursor_execute", _on_before_cursor_execute)
                try:
                    enriched = await _attach_neighbor_and_preamble_context(
                        db,
                        tenant_id="tenant-pr31",
                        kb_id="kb-pr31",
                        evidence_set=evidence_set,
                        attach_neighbors=True,
                        neighbor_window=1,
                        attach_section_preamble=True,
                        max_context_tokens_per_hit=240,
                    )
                finally:
                    event.remove(engine.sync_engine, "before_cursor_execute", _on_before_cursor_execute)

                assert len(executed_sql) == 1
                ev0 = enriched.evidences[0]
                assert ev0["context_before"] == "第2599块前置参数校验步骤"
                assert ev0["context_after"] == "第2601块后置归档与留痕要求"
                assert ev0["section_preamble"] == "第二十六章导言说明长手册附录规则"
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr31_ac03_token_budget_and_selected_chunk_dedup(tmp_path: Path) -> None:
    """PR31-AC03: 严格执行 max_context_tokens_per_hit=40 预算裁剪，且已入选主列表的邻块不重复附着。"""

    async def _run() -> None:
        db_file = tmp_path / "pr31_ac03.db"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
        async with engine.begin() as conn:
            await conn.run_sync(KbChunkEvidence.__table__.create)

        session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
        try:
            long_before = "前邻上下文详细条款内容" * 10
            long_after = "后邻上下文补充说明内容" * 10
            long_preamble = "章节导言背景目标与范围定义" * 10

            async with session_factory() as db:
                db.add_all(
                    [
                        _make_evidence_row(
                            chunk_uid="chk-p",
                            point_id="pt-p",
                            chunk_index=0,
                            node_id="sec-3",
                            parent_node_id=None,
                            heading_path="第3章 预算裁剪",
                            chunk_text=long_preamble,
                            raw_text=long_preamble,
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-10",
                            point_id="pt-10",
                            chunk_index=10,
                            node_id="node-10",
                            parent_node_id="sec-3",
                            heading_path="第3章 预算裁剪",
                            chunk_text=long_before,
                            raw_text=long_before,
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-11",
                            point_id="pt-11",
                            chunk_index=11,
                            node_id="node-11",
                            parent_node_id="sec-3",
                            heading_path="第3章 预算裁剪",
                            chunk_text="第十一块命中正文",
                            raw_text="第十一块命中正文",
                        ),
                        _make_evidence_row(
                            chunk_uid="chk-12",
                            point_id="pt-12",
                            chunk_index=12,
                            node_id="node-12",
                            parent_node_id="sec-3",
                            heading_path="第3章 预算裁剪",
                            chunk_text=long_after,
                            raw_text=long_after,
                        ),
                    ],
                )
                await db.commit()

                # 场景 A：仅命中第 11 块，三段均超长，验证总 Token 严格 <= 40
                hit11 = RecallHit(
                    chunk=_make_chunk(
                        "chk-11",
                        chunk_index=11,
                        node_id="node-11",
                        parent_node_id="sec-3",
                        heading_path="第3章 预算裁剪",
                        chunk_text="第十一块命中正文",
                    ),
                    score=0.91,
                    channel="dense",
                    rank=1,
                )
                single_set = validate_and_pack_evidence(
                    [hit11],
                    top_k=8,
                    max_tokens=3500,
                    enforce_current_version=False,
                    enforce_source_required=True,
                )
                trimmed = await _attach_neighbor_and_preamble_context(
                    db,
                    tenant_id="tenant-pr31",
                    kb_id="kb-pr31",
                    evidence_set=single_set,
                    attach_neighbors=True,
                    neighbor_window=1,
                    attach_section_preamble=True,
                    max_context_tokens_per_hit=40,
                )
                ev0 = trimmed.evidences[0]
                total_ctx_tokens = (
                    _estimate_text_tokens(ev0.get("context_before", ""))
                    + _estimate_text_tokens(ev0.get("context_after", ""))
                    + _estimate_text_tokens(ev0.get("section_preamble", ""))
                )
                assert total_ctx_tokens > 0
                assert total_ctx_tokens <= 40

                # 场景 B：第 10 块与第 11 块同时入选主证据，第 11 块的 context_before 不得重复附着第 10 块
                hit10 = RecallHit(
                    chunk=_make_chunk(
                        "chk-10",
                        chunk_index=10,
                        node_id="node-10",
                        parent_node_id="sec-3",
                        heading_path="第3章 预算裁剪",
                        chunk_text=long_before,
                    ),
                    score=0.94,
                    channel="dense",
                    rank=1,
                )
                dual_set = validate_and_pack_evidence(
                    [hit10, hit11],
                    top_k=8,
                    max_tokens=3500,
                    enforce_current_version=False,
                    enforce_source_required=True,
                )
                deduped = await _attach_neighbor_and_preamble_context(
                    db,
                    tenant_id="tenant-pr31",
                    kb_id="kb-pr31",
                    evidence_set=dual_set,
                    attach_neighbors=True,
                    neighbor_window=1,
                    attach_section_preamble=True,
                    max_context_tokens_per_hit=240,
                )
                ev_by_uid = {ev["chunk_uid"]: ev for ev in deduped.evidences}
                assert "context_before" not in ev_by_uid["chk-11"]
                assert "context_after" in ev_by_uid["chk-11"]
                assert "context_after" not in ev_by_uid["chk-10"]
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr31_ac04_compile_validation_sync_compat_and_db_fallback() -> None:
    """PR31-AC04: 验证 4 个新参数编译校验、非法 neighbor_window=9 触发 40031、同步/异步回调兼容与 DB 异常降级。"""

    async def _run() -> None:
        ensure_builtin_operators_registered()

        valid_pipeline = {
            "name": "pr31-valid",
            "version": 1,
            "kind": "retrieve",
            "input": "query/v1",
            "output": "pack",
            "nodes": [
                {"id": "analyze", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "analyze"},
                {
                    "id": "pack",
                    "op": "evidence.pack@1.0.0",
                    "from": "bm25",
                    "with": {
                        "top_k": 8,
                        "max_tokens": 3500,
                        "attach_neighbors": True,
                        "neighbor_window": 2,
                        "attach_section_preamble": True,
                        "max_context_tokens_per_hit": 180,
                    },
                },
            ],
        }
        compiled = compile_pipeline(valid_pipeline)
        pack_node = compiled.nodes["pack"]
        assert pack_node.params["attach_neighbors"] is True
        assert pack_node.params["neighbor_window"] == 2
        assert pack_node.params["attach_section_preamble"] is True
        assert pack_node.params["max_context_tokens_per_hit"] == 180

        # 非法 neighbor_window=9 必须触发 40031 编译拒绝
        invalid_pipeline = {
            "name": "pr31-invalid",
            "version": 1,
            "kind": "retrieve",
            "input": "query/v1",
            "output": "pack",
            "nodes": [
                {"id": "analyze", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "analyze"},
                {
                    "id": "pack",
                    "op": "evidence.pack@1.0.0",
                    "from": "bm25",
                    "with": {
                        "neighbor_window": 9,
                    },
                },
            ],
        }
        with pytest.raises(CustomException) as exc_info:
            compile_pipeline(invalid_pipeline)
        assert exc_info.value.custom_code == 40031

        # 无回调时保持纯同步调用兼容
        hit = RecallHit(
            chunk=_make_chunk("chk-sync", chunk_index=3),
            score=0.88,
            channel="bm25",
            rank=1,
        )
        sync_handlers = build_retrieve_handlers()
        sync_pack = sync_handlers["evidence.pack@1.0.0"]
        assert not inspect.iscoroutinefunction(sync_pack)
        ctx: dict[str, Any] = {
            "top_k": 5,
            "max_tokens": 1000,
            "_visibility_map": {
                "doc-1": DocVisibilitySnapshot(
                    doc_uid="doc-1",
                    active_version=1,
                    active_build_uid="build-1",
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    std_series_key="STD_2026_01",
                    std_year=2026,
                    effective_date=None,
                    superseded_by=None,
                ),
            },
        }
        sync_result = sync_pack([hit], {"top_k": 5, "max_tokens": 1000}, ctx)
        assert isinstance(sync_result, EvidenceSet)
        assert len(sync_result.evidences) == 1

        # 注入回调时切换为异步函数并透传参数
        callback_calls: list[dict[str, Any]] = []

        async def _fake_callback(ev_set: EvidenceSet, params: dict[str, Any], call_ctx: dict[str, Any]) -> EvidenceSet:
            del call_ctx
            callback_calls.append(dict(params))
            ev_set.evidences[0]["context_before"] = "模拟前邻上下文"
            return ev_set

        async_handlers = build_retrieve_handlers(neighbor_context_callback=_fake_callback)
        async_pack = async_handlers["evidence.pack@1.0.0"]
        assert inspect.iscoroutinefunction(async_pack)
        async_result = await async_pack(
            [hit],
            {"top_k": 5, "max_tokens": 1000, "neighbor_window": 2, "attach_neighbors": True},
            ctx,
        )
        assert isinstance(async_result, EvidenceSet)
        assert async_result.evidences[0]["context_before"] == "模拟前邻上下文"
        assert len(callback_calls) == 1
        assert callback_calls[0]["neighbor_window"] == 2

        # 数据库瞬时异常时优雅降级返回原始 EvidenceSet
        class _BrokenSession:
            async def execute(self, stmt: Any) -> Any:
                del stmt
                raise OperationalError("SELECT 1", {}, Exception("db down"))

        degraded_result = await _attach_neighbor_and_preamble_context(
            _BrokenSession(),  # type: ignore[arg-type]
            tenant_id="tenant-pr31",
            kb_id="kb-pr31",
            evidence_set=sync_result,
            attach_neighbors=True,
            neighbor_window=1,
            attach_section_preamble=True,
            max_context_tokens_per_hit=240,
        )
        assert degraded_result is sync_result
        assert len(degraded_result.evidences) == 1
        assert "context_before" not in degraded_result.evidences[0]

    asyncio.run(_run())
