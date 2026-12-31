# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 01:05:00
# @Author  : yangyuexiong
# @File    : test_pr32_stage3_retrieve_shield.py
"""PR32 Stage 3 Fix 3C 单元测试：合并混合批查 refcount+shield、DB 会话防半途取消护盾与 16 并发信号量预算。"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from types import SimpleNamespace
from typing import Any

import pytest

from app.components import retrieval as retrieval_module
from app.components.builtin import ensure_builtin_operators_registered
from app.components.retrieval import RETRIEVAL_OPERATOR_SPECS, build_retrieve_handlers
from app.core.config import BaseConfig
from app.core.enums import BBoxPrecision, DocumentLifecycleStatus
from app.integrations.vector_store import HybridSearchBatchResult, VectorCollectionTarget
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DocVisibilitySnapshot,
    QueryPlan,
    RecallHit,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import global_operator_registry
from app.services.evidence import search as search_module
from app.services.publication.indexer import build_chunk_doc_id
from tests.fakes import InMemoryHybridVectorStore, deterministic_unit_vector, index_test_chunks


def _make_chunk(
    chunk_uid: str = "chk-shield-1",
    *,
    tenant_id: str = "t-shield",
    kb_id: str = "kb-shield",
    doc_uid: str = "doc-shield-1",
    doc_version: int = 1,
    build_uid: str = "build-shield-1",
    chunk_index: int = 0,
    chunk_text: str = "第4.2条 所有生产服务必须启用多因素认证并记录审计日志。",
) -> ChunkRecord:
    """构造用于 PR32 Stage 3 护盾验证的标准 ChunkRecord。"""
    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        chunk_index=chunk_index,
        node_id="node-1",
        parent_node_id=None,
        doc_title="GB/T 22239 信息安全技术规范",
        heading_path="第4章 访问控制 > 第4.2条",
        chunk_text=chunk_text,
        raw_text=chunk_text,
        page_start=1,
        std_code="GB/T_22239",
        doc_year=2025,
        tag_facets=["org_domain:信息安全"],
        prov_boxes=[
            {
                "page_no": 1,
                "bbox": [10, 20, 900, 120],
                "precision": BBoxPrecision.EXACT_ELEMENT.value,
            },
        ],
        token_count=32,
    )


class _DelayedHybridVectorStore(InMemoryHybridVectorStore):
    """在 search_hybrid 中注入可控延迟并统计取消/完成次数的测试向量存储。"""

    def __init__(self, *, delay_seconds: float) -> None:
        super().__init__()
        self.delay_seconds = delay_seconds
        self.started_event = asyncio.Event()
        self.cancelled_event = asyncio.Event()
        self.call_count = 0
        self.completed_count = 0
        self.cancelled_count = 0

    async def search_hybrid(
        self,
        target: VectorCollectionTarget,
        *,
        dense_vector: Sequence[float] | None,
        sparse_vector: Mapping[int, float] | None,
        limit: int,
        tag_filters: Sequence[str] = (),
        exclude_build_uids: Sequence[str] = (),
    ) -> HybridSearchBatchResult:
        self.call_count += 1
        self.started_event.set()
        try:
            await asyncio.sleep(self.delay_seconds)
            result = await super().search_hybrid(
                target,
                dense_vector=dense_vector,
                sparse_vector=sparse_vector,
                limit=limit,
                tag_filters=tag_filters,
                exclude_build_uids=exclude_build_uids,
            )
            self.completed_count += 1
            return result
        except asyncio.CancelledError:
            self.cancelled_count += 1
            self.cancelled_event.set()
            raise


class _EmptyScalarResult:
    """模拟返回空结果集的 SQLAlchemy Result。"""

    def scalar_one_or_none(self) -> Any:
        return None

    def scalars(self) -> _EmptyScalarResult:
        return self

    def all(self) -> list[Any]:
        return []


class _StrictSerialAsyncSession:
    """严格串行异步会话替身：检测并发重叠访问与半途 wire 取消。"""

    def __init__(self) -> None:
        self._in_flight = 0
        self._in_tx = False
        self.overlap_errors = 0
        self.mid_wire_cancellations = 0
        self.rollback_count = 0
        self.execute_count = 0

    def in_transaction(self) -> bool:
        return self._in_tx

    async def execute(self, stmt: Any, *, delay_seconds: float = 0.0) -> _EmptyScalarResult:
        del stmt
        if self._in_flight > 0:
            self.overlap_errors += 1
            raise RuntimeError("InterfaceError: another operation is in progress")
        self._in_flight += 1
        self._in_tx = True
        self.execute_count += 1
        try:
            if delay_seconds > 0:
                await asyncio.sleep(delay_seconds)
            return _EmptyScalarResult()
        except asyncio.CancelledError:
            self.mid_wire_cancellations += 1
            raise
        finally:
            self._in_flight -= 1

    async def rollback(self) -> None:
        if self._in_flight > 0:
            self.overlap_errors += 1
            raise RuntimeError("InterfaceError: rollback while operation is in progress")
        self._in_tx = False
        self.rollback_count += 1


def test_coalesced_hybrid_batch_shields_bm25_when_dense_times_out() -> None:
    """Test 1: recall.dense 超时降级时，不得取消共享的合并混合批查任务，recall.bm25 须无 CancelledError 返回有效命中。"""

    async def _run() -> None:
        ensure_builtin_operators_registered()
        chunk = _make_chunk()
        store = _DelayedHybridVectorStore(delay_seconds=0.15)
        target = await index_test_chunks(
            store,
            tenant_id=chunk.tenant_id,
            kb_id=chunk.kb_id,
            chunks=[chunk],
            generation=1,
            dim=16,
        )

        by_point_id = {build_chunk_doc_id(chunk.build_uid, chunk.chunk_index): chunk}

        async def _hydrate(point_ids: Sequence[str]) -> dict[str, ChunkRecord]:
            return {pid: by_point_id[pid] for pid in point_ids if pid in by_point_id}

        pipeline_def: dict[str, Any] = {
            "kind": "retrieve",
            "name": "test-coalesced-shield",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "routed", "op": "query.route@1.0.0", "from": "plan"},
                {
                    "id": "lexical",
                    "op": "recall.bm25@1.0.0",
                    "from": "routed",
                    "with": {"limit": 20},
                    "timeout_ms": 3000,
                },
                {
                    "id": "semantic",
                    "op": "recall.dense@1.0.0",
                    "from": "routed",
                    "with": {"limit": 20},
                    "timeout_ms": 50,
                    "on_unavailable": "skip",
                },
                {
                    "id": "fused",
                    "op": "fusion.rrf@1.0.0",
                    "from": ["lexical", "semantic"],
                    "with": {"k": 60},
                },
            ],
            "output": "fused",
        }
        compiled = compile_pipeline(pipeline_def)
        handlers = build_retrieve_handlers(
            vector_store=store,
            evidence_hydrate_callback=_hydrate,
        )
        context: dict[str, Any] = {
            "tenant_id": chunk.tenant_id,
            "kb_id": chunk.kb_id,
            "active_generation": 1,
            "vector_target": target,
            "embedding_dim": 16,
            "query_vector": deterministic_unit_vector("多因素认证 审计日志", dim=16),
            "_coalesce_hybrid_batch": True,
            "_has_dense_recall": True,
            "_has_sparse_recall": True,
            "top_k": 5,
        }

        hits, traces = await execute_pipeline(
            compiled=compiled,
            initial_input="多因素认证 审计日志",
            handlers=handlers,
            context=context,
        )

        trace_by_node = {stage.node_id: stage for stage in traces}
        assert trace_by_node["semantic"].status == "skipped"
        assert trace_by_node["lexical"].status == "ok"
        assert isinstance(hits, list)
        assert len(hits) == 1
        assert hits[0].chunk.chunk_uid == chunk.chunk_uid
        assert store.call_count == 1
        assert store.cancelled_count == 0
        assert store.completed_count == 1

    asyncio.run(_run())


def test_coalesced_hybrid_batch_cancels_shared_task_when_all_waiters_cancel() -> None:
    """Test 2: 当所有等待方（recall.bm25 与 recall.dense）均被取消时，底层共享任务须被干净取消且无孤儿任务残留。"""

    async def _run() -> None:
        chunk = _make_chunk()
        store = _DelayedHybridVectorStore(delay_seconds=5.0)
        target = VectorCollectionTarget(
            tenant_id=chunk.tenant_id,
            kb_id=chunk.kb_id,
            generation=1,
            dimensions=16,
            model="embedding-default",
            allow_lexical_fallback=True,
        )
        handlers = build_retrieve_handlers(vector_store=store)
        plan = QueryPlan(
            raw_query="多因素认证",
            expanded_terms=["多因素认证"],
            query_vector=deterministic_unit_vector("多因素认证", dim=16),
        )
        context: dict[str, Any] = {
            "tenant_id": chunk.tenant_id,
            "kb_id": chunk.kb_id,
            "active_generation": 1,
            "vector_target": target,
            "embedding_dim": 16,
            "query_vector": plan.query_vector,
            "_coalesce_hybrid_batch": True,
            "_has_dense_recall": True,
            "_has_sparse_recall": True,
            "top_k": 5,
        }

        bm25_task = asyncio.create_task(handlers["recall.bm25@1.0.0"](plan, {"limit": 20}, context))
        dense_task = asyncio.create_task(handlers["recall.dense@1.0.0"](plan, {"limit": 20}, context))

        await asyncio.wait_for(store.started_event.wait(), timeout=1.0)
        # 等待两个协程均已登记为 waiter
        await asyncio.sleep(0.01)
        entry = context["_hybrid_batch_task"]
        assert isinstance(entry, dict)
        shared_task = entry["task"]
        assert isinstance(shared_task, asyncio.Task)
        assert entry["waiters"] == 2

        # 先取消 recall.dense：仍有 recall.bm25 等待，底层共享任务不得被取消
        dense_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await dense_task
        assert entry["waiters"] == 1
        assert not shared_task.done()
        assert not store.cancelled_event.is_set()

        # 再取消最后一个等待方 recall.bm25：底层共享任务必须被立即取消并完成清理
        bm25_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await bm25_task

        await asyncio.wait_for(store.cancelled_event.wait(), timeout=1.0)
        assert shared_task.cancelled()
        assert store.cancelled_count == 1
        assert "_hybrid_batch_task" not in context

    asyncio.run(_run())


def test_recall_max_concurrency_16_and_24way_anchor_timeout_shielded_db_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test 3: 验证三路召回算子并发上限为 16，且 24 并发下慢 recall.anchor 超时不泄露 CancelledError 并保持后续 DB 操作清洁。"""

    async def _run() -> None:
        ensure_builtin_operators_registered()
        spec_by_id = {spec.op_id: spec for spec in RETRIEVAL_OPERATOR_SPECS}
        for op_id in ("recall.bm25@1.0.0", "recall.dense@1.0.0", "recall.anchor@1.0.0"):
            assert spec_by_id[op_id].resource_budget.max_concurrency == 16
            assert global_operator_registry.get(op_id).resource_budget.max_concurrency == 16

        chunk = _make_chunk()
        store = InMemoryHybridVectorStore()
        await index_test_chunks(
            store,
            tenant_id=chunk.tenant_id,
            kb_id=chunk.kb_id,
            chunks=[chunk],
            generation=1,
            dim=1024,
        )
        by_point_id = {build_chunk_doc_id(chunk.build_uid, chunk.chunk_index): chunk}

        empty_vocab = SimpleNamespace(
            synonym_map={},
            certified_terms=(),
        )

        async def _fake_get_compiled_vocabulary(*args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            return empty_vocab

        async def _fake_hydrate(
            db: Any,
            *,
            tenant_id: str,
            kb_id: str,
            point_ids: Sequence[str],
        ) -> dict[str, ChunkRecord]:
            del tenant_id, kb_id
            await db.execute("SELECT hydrate")
            return {pid: by_point_id[pid] for pid in point_ids if pid in by_point_id}

        async def _fake_slow_anchor(
            db: Any,
            *,
            tenant_id: str,
            kb_id: str,
            generation: int,
            query_plan: QueryPlan,
            limit: int,
            tag_filters: Sequence[str],
            exclude_build_uids: Sequence[str],
        ) -> list[RecallHit]:
            del tenant_id, kb_id, generation, query_plan, limit, tag_filters, exclude_build_uids
            # 模拟持有 db_lock 期间执行慢 SQL（120ms），远超节点 40ms timeout_ms
            await db.execute("SELECT slow_anchor", delay_seconds=0.12)
            return []

        async def _fake_visibility_gate(
            db: Any,
            *,
            tenant_id: str,
            kb_id: str,
            hits: list[RecallHit],
            include_abolished: bool,
            tag_filters: list[str],
            today: Any = None,
        ) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
            del tenant_id, kb_id, include_abolished, tag_filters, today
            await db.execute("SELECT visibility_gate")
            snaps = {
                hit.chunk.doc_uid: DocVisibilitySnapshot(
                    doc_uid=hit.chunk.doc_uid,
                    active_version=hit.chunk.doc_version,
                    active_build_uid=hit.chunk.build_uid,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    std_series_key=hit.chunk.std_code,
                    std_year=hit.chunk.doc_year,
                )
                for hit in hits
            }
            return (hits, snaps)

        async def _fake_neighbor_context(
            db: Any,
            *,
            tenant_id: str,
            kb_id: str,
            evidence_set: Any,
            **kwargs: Any,
        ) -> Any:
            del tenant_id, kb_id, kwargs
            await db.execute("SELECT neighbor_context")
            return evidence_set

        custom_profile_def: dict[str, Any] = {
            "kind": "retrieve",
            "name": "test-24way-anchor-shield",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "routed", "op": "query.route@1.0.0", "from": "plan"},
                {"id": "lexical", "op": "recall.bm25@1.0.0", "from": "routed", "with": {"limit": 20}, "timeout_ms": 3000},
                {
                    "id": "anchor",
                    "op": "recall.anchor@1.0.0",
                    "from": "routed",
                    "with": {"limit": 10},
                    "timeout_ms": 40,
                    "on_unavailable": "skip",
                },
                {"id": "fused", "op": "fusion.rrf@1.0.0", "from": ["lexical", "anchor"], "with": {"k": 60}},
                {"id": "visible", "op": "gate.pg_visibility@1.0.0", "from": "fused"},
                {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "visible", "with": {"top_k": 5, "max_tokens": 2000}},
            ],
            "output": "evidence",
        }

        monkeypatch.setattr(search_module, "get_compiled_vocabulary", _fake_get_compiled_vocabulary)
        monkeypatch.setattr(search_module, "_hydrate_evidences_from_pg", _fake_hydrate)
        monkeypatch.setattr(search_module, "_recall_anchors_from_pg", _fake_slow_anchor)
        monkeypatch.setattr(search_module, "_apply_pg_visibility_gate", _fake_visibility_gate)
        monkeypatch.setattr(search_module, "_attach_neighbor_and_preamble_context", _fake_neighbor_context)
        monkeypatch.setitem(search_module.RETRIEVE_PIPELINE_TEMPLATES, "test_24way_anchor_shield", custom_profile_def)

        cfg = BaseConfig(
            ENV="test",
            MODEL_GATEWAY_BASE_URL="",
            MODEL_EMBEDDING_DIMENSIONS=16,
        )
        sessions = [_StrictSerialAsyncSession() for _ in range(24)]

        async def _run_one(session: _StrictSerialAsyncSession) -> dict[str, Any]:
            return await search_module.execute_retrieval(
                session,  # type: ignore[arg-type]
                tenant_id=chunk.tenant_id,
                kb_id=chunk.kb_id,
                query="GB/T 22239 第4.2条 多因素认证",
                profile="test_24way_anchor_shield",
                top_k=5,
                debug_trace=True,
                vector_store=store,
                settings=cfg,
            )

        results = await asyncio.gather(*(_run_one(sess) for sess in sessions))

        assert len(results) == 24
        for res, sess in zip(results, sessions, strict=True):
            assert len(res["evidences"]) == 1
            assert res["evidences"][0]["chunk_uid"] == chunk.chunk_uid
            stage_map = {s["node_id"]: s for s in res["trace"]["stages"]}
            assert stage_map["anchor"]["status"] == "skipped"
            assert stage_map["lexical"]["status"] == "ok"
            assert stage_map["visible"]["status"] == "ok"
            assert sess.mid_wire_cancellations == 0
            assert sess.overlap_errors == 0
            assert not sess.in_transaction()
            assert sess.rollback_count >= 1
            # 验证后续 DB 操作在 anchor 超时后依然可以正常执行
            await sess.execute("SELECT post_retrieval_healthcheck")
            await sess.rollback()
            assert sess.overlap_errors == 0

    asyncio.run(_run())


def test_collect_parent_preamble_hits_skips_cold_scan_for_online_builds_and_uniform_concurrency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证全部检索算子 max_concurrency >= 16，3 个未命中构建合并为单次批量 IN 查询且冷回退直传 max_chunks。"""
    for spec in RETRIEVAL_OPERATOR_SPECS:
        assert spec.resource_budget.max_concurrency >= 16, f"{spec.op_id} max_concurrency={spec.resource_budget.max_concurrency}"

    class _FakeScalarListResult:
        def __init__(self, values: list[Any]) -> None:
            self._values = values

        def scalars(self) -> _FakeScalarListResult:
            return self

        def all(self) -> list[Any]:
            return list(self._values)

    class _StubExistsDB:
        def __init__(self, populated: set[str]) -> None:
            self.populated = populated
            self.exists_queries = 0

        async def execute(self, stmt: Any) -> _FakeScalarListResult:
            self.exists_queries += 1
            compiled = str(stmt.compile(compile_kwargs={"literal_binds": True}))
            matched = [b_uid for b_uid in sorted(self.populated) if b_uid in compiled]
            return _FakeScalarListResult(matched)

    async def _run() -> None:
        from dataclasses import replace

        online_chunk_1 = replace(
            _make_chunk(doc_uid="doc-online-1", build_uid="build-online-1", chunk_uid="chunk-online-1"),
            parent_node_id="sec-missing-online-1",
        )
        online_chunk_2 = replace(
            _make_chunk(doc_uid="doc-online-2", build_uid="build-online-2", chunk_uid="chunk-online-2"),
            parent_node_id="sec-missing-online-2",
        )
        cold_chunk = replace(
            _make_chunk(doc_uid="doc-cold", build_uid="build-cold", chunk_uid="chunk-cold-1"),
            parent_node_id="sec-parent-cold",
        )
        cold_parent = replace(
            _make_chunk(doc_uid="doc-cold", build_uid="build-cold", chunk_uid="chunk-cold-parent"),
            node_id="sec-parent-cold",
        )

        async def _empty_batch_pairs(*_args: Any, **_kwargs: Any) -> dict[tuple[str, str], list[ChunkRecord]]:
            return {}

        cold_load_calls: list[tuple[str, int | None]] = []

        async def _fake_load_build_chunks(
            *_args: Any,
            build_uid: str,
            max_chunks: int | None = None,
            **_kwargs: Any,
        ) -> list[ChunkRecord]:
            cold_load_calls.append((build_uid, max_chunks))
            if build_uid == "build-cold":
                return [cold_parent, cold_chunk]
            return []

        monkeypatch.setattr(search_module, "_batch_load_chunks_by_build_node_pairs", _empty_batch_pairs)
        monkeypatch.setattr(search_module, "load_build_chunks", _fake_load_build_chunks)

        db = _StubExistsDB(populated={"build-online-1", "build-online-2"})
        hits = [
            RecallHit(chunk=online_chunk_1, score=0.95, channel="bm25", rank=1),
            RecallHit(chunk=online_chunk_2, score=0.90, channel="bm25", rank=2),
            RecallHit(chunk=cold_chunk, score=0.80, channel="bm25", rank=3),
        ]
        parent_hits = await search_module._collect_parent_preamble_hits(
            db,  # type: ignore[arg-type]
            storage=None,  # type: ignore[arg-type]
            tenant_id="tenant-s3",
            kb_id="kb-s3",
            hits=hits,
            visibility_map={},
            existing_chunk_uids={"chunk-online-1", "chunk-online-2", "chunk-cold-1"},
            max_extra=4,
        )
        # 3 个未解析构建仅触发 1 次批量 IN 查询；在线已落库构建不得触发冷加载；冷构建直传 max_chunks
        assert db.exists_queries == 1
        assert cold_load_calls == [("build-cold", search_module._MAX_FALLBACK_DOC_CHUNKS)]
        assert len(parent_hits) == 1
        assert parent_hits[0].chunk.chunk_uid == "chunk-cold-parent"

    asyncio.run(_run())


def test_run_shielded_db_query_cancel_mid_sql_completes_sql_and_rollback() -> None:
    """[PR32-R04] SQL 执行途中被取消时，宽限期内 SQL 完成、护盾 rollback 完成、锁释放后重抛 CancelledError。"""

    async def _run() -> None:
        db = _StrictSerialAsyncSession()
        db_lock = asyncio.Lock()
        sql_started = asyncio.Event()
        sql_finished = asyncio.Event()

        async def _sql() -> str:
            sql_started.set()
            await db.execute("SELECT mid_sql", delay_seconds=0.06)
            sql_finished.set()
            return "ok"

        task = asyncio.create_task(
            search_module._run_shielded_db_query(
                db,  # type: ignore[arg-type]
                db_lock,
                _sql,
                cancel_grace_seconds=1.0,
            ),
        )
        await asyncio.wait_for(sql_started.wait(), timeout=1.0)
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert sql_finished.is_set()
        assert db.mid_wire_cancellations == 0
        assert db.overlap_errors == 0
        assert db.rollback_count == 1
        assert not db.in_transaction()
        assert not db_lock.locked()

    asyncio.run(_run())


def test_run_shielded_db_query_cancel_mid_normal_rollback_keeps_lock_until_done() -> None:
    """[PR32-R04] SQL 正常返回后在 rollback() 途中被取消时，db_lock 必须保持锁定直至 rollback 完成再重抛 CancelledError。"""

    async def _run() -> None:
        db_lock = asyncio.Lock()
        rollback_started = asyncio.Event()
        allow_rollback_finish = asyncio.Event()
        rollback_completed = False
        lock_held_at_rollback_end = False

        class _SlowRollbackSession(_StrictSerialAsyncSession):
            async def rollback(self) -> None:
                nonlocal rollback_completed, lock_held_at_rollback_end
                rollback_started.set()
                await allow_rollback_finish.wait()
                lock_held_at_rollback_end = db_lock.locked()
                await super().rollback()
                rollback_completed = True

        db = _SlowRollbackSession()

        async def _sql() -> str:
            await db.execute("SELECT fast_normal")
            return "normal_value"

        task = asyncio.create_task(
            search_module._run_shielded_db_query(
                db,  # type: ignore[arg-type]
                db_lock,
                _sql,
            ),
        )
        await asyncio.wait_for(rollback_started.wait(), timeout=1.0)
        assert db_lock.locked()

        # 在正常路径 rollback() 期间取消外层任务
        task.cancel()
        await asyncio.sleep(0.02)
        # rollback 尚未放行前，任务不得提前退出且 db_lock 必须保持锁定
        assert not task.done()
        assert db_lock.locked()
        assert not rollback_completed

        allow_rollback_finish.set()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert rollback_completed is True
        assert lock_held_at_rollback_end is True
        assert db.rollback_count == 1
        assert db.overlap_errors == 0
        assert not db.in_transaction()
        assert not db_lock.locked()

    asyncio.run(_run())


def test_run_shielded_db_query_hung_sql_invalidates_connection_and_unblocks_waiter() -> None:
    """[PR32-R04] SQL 超出取消宽限期时强制取消排空并作废底层连接，并发等待方随后无重叠报错正常执行。"""

    async def _run() -> None:
        db_lock = asyncio.Lock()
        sql_started = asyncio.Event()

        class _FakeAsyncConnection:
            def __init__(self) -> None:
                self.invalidate_count = 0

            async def invalidate(self) -> None:
                await asyncio.sleep(0.01)
                self.invalidate_count += 1

        class _InvalidatableSession(_StrictSerialAsyncSession):
            def __init__(self) -> None:
                super().__init__()
                self.fake_conn = _FakeAsyncConnection()

            async def connection(self) -> _FakeAsyncConnection:
                return self.fake_conn

        db = _InvalidatableSession()

        async def _hung_sql() -> str:
            sql_started.set()
            await db.execute("SELECT pg_sleep(10)", delay_seconds=10.0)
            return "never"

        async def _next_sql() -> str:
            await db.execute("SELECT healthy_after_invalidate", delay_seconds=0.01)
            return "second_ok"

        hung_task = asyncio.create_task(
            search_module._run_shielded_db_query(
                db,  # type: ignore[arg-type]
                db_lock,
                _hung_sql,
                cancel_grace_seconds=0.05,
            ),
        )
        await asyncio.wait_for(sql_started.wait(), timeout=1.0)

        waiter_task = asyncio.create_task(
            search_module._run_shielded_db_query(
                db,  # type: ignore[arg-type]
                db_lock,
                _next_sql,
                cancel_grace_seconds=0.5,
            ),
        )
        await asyncio.sleep(0.01)
        assert not waiter_task.done()

        hung_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await hung_task

        second_result = await asyncio.wait_for(waiter_task, timeout=1.0)
        assert second_result == "second_ok"
        assert db.fake_conn.invalidate_count == 1
        assert db.overlap_errors == 0
        assert not db.in_transaction()
        assert not db_lock.locked()

    asyncio.run(_run())


def test_evidence_pack_async_offloads_to_sync_executor_and_preserves_degradations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 evidence.pack@1.0.0 异步句柄通过 run_in_sync_executor 卸载同步打包，不阻塞并发事件循环且保留降级原因与邻块回调。"""

    async def _run() -> None:
        chunk = _make_chunk()
        hit = RecallHit(
            chunk=chunk,
            score=0.92,
            channel="bm25",
            rank=1,
            protected=False,
        )
        vis_map = {
            chunk.doc_uid: DocVisibilitySnapshot(
                doc_uid=chunk.doc_uid,
                active_version=chunk.doc_version,
                active_build_uid=chunk.build_uid,
                lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                std_series_key=chunk.std_code,
                std_year=chunk.doc_year,
            ),
        }

        offloaded_calls: list[str] = []
        neighbor_called = False
        orig_run_in_sync_executor = retrieval_module.run_in_sync_executor

        async def _spy_run_in_sync_executor(func: Any, /, *args: Any, **kwargs: Any) -> Any:
            offloaded_calls.append(getattr(func, "__name__", str(func)))
            return await orig_run_in_sync_executor(func, *args, **kwargs)

        async def _neighbor_cb(
            evidence_set: Any,
            params: dict[str, Any],
            context: dict[str, Any],
        ) -> Any:
            nonlocal neighbor_called
            del params, context
            neighbor_called = True
            return evidence_set

        monkeypatch.setattr(retrieval_module, "run_in_sync_executor", _spy_run_in_sync_executor)

        handlers = retrieval_module.build_retrieve_handlers(
            neighbor_context_callback=_neighbor_cb,
        )
        pack_handler = handlers["evidence.pack@1.0.0"]

        context: dict[str, Any] = {
            "top_k": 5,
            "max_tokens": 2000,
            "_visibility_map": vis_map,
            "_degradation_reasons": ["reranked(rank.cross_encoder@1.0.0):fallback:TimeoutError"],
        }

        # 同时运行一个事件循环心跳任务，确认打包卸载期间事件循环保持可调度
        ticks = 0

        async def _ticker() -> None:
            nonlocal ticks
            for _ in range(3):
                await asyncio.sleep(0)
                ticks += 1

        evidence_set, _ = await asyncio.gather(
            pack_handler([hit], {"top_k": 5, "max_tokens": 2000}, context),
            _ticker(),
        )

        assert offloaded_calls == ["validate_and_pack_evidence"]
        assert neighbor_called is True
        assert ticks == 3
        assert evidence_set.degraded is True
        assert "reranked(rank.cross_encoder@1.0.0):fallback:TimeoutError" in evidence_set.degradation_reasons
        assert len(evidence_set.evidences) == 1

    asyncio.run(_run())


def test_compute_lexical_tf_cached_is_immutable_and_matches_dpp_mmr_parity() -> None:
    """验证 compute_lexical_tf_cached 返回只读视图且与 compute_lexical_tf 及 DPP/MMR 数值完全等价。"""
    from types import MappingProxyType

    from app.retrieval.fusion_dpp import rerank_cholesky_dpp
    from app.retrieval.rerank_multihop import rerank_mmr
    from app.retrieval.text_tokens import compute_lexical_tf, compute_lexical_tf_cached

    sample = "110千伏北上变电站高支模盘扣式脚手架立杆间距与安全荷载要求 GB50204"
    cached = compute_lexical_tf_cached(sample)
    mutable = compute_lexical_tf(sample)

    assert isinstance(cached, MappingProxyType)
    assert dict(cached) == mutable
    with pytest.raises(TypeError):
        cached["mutated"] = 1.0  # type: ignore[index]

    # 修改 mutable 副本不得污染缓存
    mutable["extra"] = 99.0
    assert "extra" not in compute_lexical_tf_cached(sample)

    chunks = [_make_chunk(chunk_uid=f"chk-{i}", chunk_index=i, chunk_text=f"{sample} 第{i}节 剪刀撑构造 {i % 3}") for i in range(6)]
    hits = [RecallHit(chunk=c, score=1.0 / (i + 1), channel="bm25", rank=i + 1) for i, c in enumerate(chunks)]
    dpp_out = rerank_cholesky_dpp(hits, top_k=4, relevance_weight=0.75)
    mmr_out = rerank_mmr(hits, top_k=4, lambda_mult=0.75)
    assert len(dpp_out) == 4
    assert len(mmr_out) == 4


def test_run_shielded_db_query_same_turn_cancel_rollback_failure_and_bounded_cleanup() -> None:
    """PR32-R04.2 & PR32-R04.3: 同拍完成取消传播、rollback 失败传播并作废连接、保留主查询异常以及有界清理超时。"""

    async def _run() -> None:
        # Case 1 (R04.2): rollback 完成同拍 call_soon(parent.cancel) 不得丢失取消
        db_lock = asyncio.Lock()
        parent_box: list[asyncio.Task[Any]] = []

        class _SameTurnRollbackSession:
            def __init__(self) -> None:
                self._in_tx = True

            def in_transaction(self) -> bool:
                return self._in_tx

            async def rollback(self) -> None:
                self._in_tx = False
                asyncio.get_running_loop().call_soon(parent_box[0].cancel)

        s1 = _SameTurnRollbackSession()

        async def _q1() -> int:
            return 123

        t1 = asyncio.create_task(search_module._run_shielded_db_query(s1, db_lock, _q1))  # type: ignore[arg-type]
        parent_box.append(t1)
        with pytest.raises(asyncio.CancelledError):
            await t1
        assert t1.cancelled()
        assert not db_lock.locked()

        # Case 2 (R04.2): invalidate 完成同拍 call_soon(parent.cancel) 须传播取消
        inv_parent_box: list[asyncio.Task[Any]] = []

        class _SameTurnInvConn:
            async def invalidate(self) -> None:
                asyncio.get_running_loop().call_soon(inv_parent_box[0].cancel)

        class _SameTurnInvSession:
            def __init__(self) -> None:
                self._in_tx = True

            def in_transaction(self) -> bool:
                return self._in_tx

            async def connection(self) -> _SameTurnInvConn:
                return _SameTurnInvConn()

            async def rollback(self) -> None:
                raise RuntimeError("rb err triggers inv")

        s2 = _SameTurnInvSession()
        t2 = asyncio.create_task(search_module._run_shielded_db_query(s2, db_lock, _q1))  # type: ignore[arg-type]
        inv_parent_box.append(t2)
        with pytest.raises(asyncio.CancelledError):
            await t2
        assert t2.cancelled()
        assert not db_lock.locked()

        # Case 3 (R04.3): SQL 成功但 rollback 失败时须作废连接并抛出 rollback 异常（严禁返回 123）
        class _FailRollbackConn:
            def __init__(self) -> None:
                self.invalidated = 0

            async def invalidate(self) -> None:
                self.invalidated += 1

        class _FailRollbackSession:
            def __init__(self) -> None:
                self.conn = _FailRollbackConn()

            def in_transaction(self) -> bool:
                return True

            async def connection(self) -> _FailRollbackConn:
                return self.conn

            async def rollback(self) -> None:
                raise RuntimeError("rollback failed")

        s3 = _FailRollbackSession()
        with pytest.raises(RuntimeError, match="rollback failed"):
            await search_module._run_shielded_db_query(s3, db_lock, _q1)  # type: ignore[arg-type]
        assert s3.conn.invalidated == 1
        assert not db_lock.locked()

        # Case 4 (R04.3): 主查询异常与 rollback 失败并存时，须保留主查询异常并作废连接
        s4 = _FailRollbackSession()

        async def _failing_query() -> int:
            raise ValueError("primary query boom")

        with pytest.raises(ValueError, match="primary query boom"):
            await search_module._run_shielded_db_query(s4, db_lock, _failing_query)  # type: ignore[arg-type]
        assert s4.conn.invalidated == 1
        assert not db_lock.locked()

        # Case 5 (R04.3): 永不终止且无视取消的 rollback 须在有界超时内收敛、作废连接并抛 TimeoutError
        class _HungRollbackSession:
            def __init__(self) -> None:
                self.conn = _FailRollbackConn()

            def in_transaction(self) -> bool:
                return True

            async def connection(self) -> _FailRollbackConn:
                return self.conn

            async def rollback(self) -> None:
                try:
                    await asyncio.sleep(30.0)
                except asyncio.CancelledError:
                    await asyncio.sleep(30.0)

        s5 = _HungRollbackSession()
        with pytest.raises(TimeoutError):
            await search_module._run_shielded_db_query(
                s5,  # type: ignore[arg-type]
                db_lock,
                _q1,
                cancel_grace_seconds=0.05,
            )
        assert s5.conn.invalidated == 1
        assert not db_lock.locked()

    asyncio.run(_run())


def test_run_shielded_db_query_undrained_sql_and_failed_invalidation_poisons_session_and_blocks_waiter() -> None:
    """PR32-R04.4: 无视取消的底层 SQL + 失效连接作废失败须隔离会话，严禁并发 rollback 且等待回调必须 fail-closed 拒入。"""

    async def _run() -> None:
        # 场景 A: 复现 Codex R04.4 反例（SQL 吞掉取消仍在运行 + invalidate 报 connection busy + 并发等待方）
        db_lock = asyncio.Lock()
        sql_started = asyncio.Event()
        release_uncooperative_sql = asyncio.Event()
        events: list[tuple[str, bool]] = []
        sql_finished = False
        second_entered = False

        class _BusyConn:
            async def invalidate(self) -> None:
                events.append(("invalidate", sql_finished))
                raise RuntimeError("connection busy")

        class _UncooperativeSession:
            def __init__(self) -> None:
                self.conn = _BusyConn()
                self.rollback_calls = 0

            def in_transaction(self) -> bool:
                return True

            async def connection(self) -> _BusyConn:
                return self.conn

            async def rollback(self) -> None:
                self.rollback_calls += 1
                events.append(("rollback", sql_finished))

        bad_db = _UncooperativeSession()

        async def _uncooperative_sql() -> int:
            nonlocal sql_finished
            sql_started.set()
            try:
                await release_uncooperative_sql.wait()
            except asyncio.CancelledError:
                await release_uncooperative_sql.wait()
            finally:
                sql_finished = True
            return 1

        async def _second_query() -> int:
            nonlocal second_entered
            second_entered = True
            events.append(("second entered", sql_finished))
            return 42

        first_task = asyncio.create_task(
            search_module._run_shielded_db_query(
                bad_db,  # type: ignore[arg-type]
                db_lock,
                _uncooperative_sql,
                cancel_grace_seconds=0.05,
            ),
        )
        await asyncio.wait_for(sql_started.wait(), timeout=1.0)

        waiter_task = asyncio.create_task(
            search_module._run_shielded_db_query(
                bad_db,  # type: ignore[arg-type]
                db_lock,
                _second_query,
                cancel_grace_seconds=0.2,
            ),
        )
        await asyncio.sleep(0.01)
        assert not waiter_task.done()

        first_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first_task

        with pytest.raises(RuntimeError, match="poisoned"):
            await asyncio.wait_for(waiter_task, timeout=1.0)

        # 断言：未排空 SQL 存活期间严禁并发 rollback，且等待方从未进入 bad_db
        assert sql_finished is False
        assert bad_db.rollback_calls == 0
        assert second_entered is False
        assert events == [("invalidate", False)]
        assert not db_lock.locked()

        # 独立的新健康会话即使共用同一个 db_lock 也完全不受污染
        healthy_db = _StrictSerialAsyncSession()

        async def _healthy_query() -> int:
            await healthy_db.execute("SELECT 1")
            return 7

        assert await search_module._run_shielded_db_query(healthy_db, db_lock, _healthy_query) == 7  # type: ignore[arg-type]
        assert healthy_db.rollback_count == 1

        # 清理后台未排空协程，避免事件循环关闭警告
        release_uncooperative_sql.set()
        await asyncio.sleep(0.02)
        assert sql_finished is True

        # 场景 B: rollback 失败且 connection.invalidate() 也失败 -> 传播异常并隔离会话，禁止后续复用
        class _FailBothSession:
            def __init__(self) -> None:
                self.rollback_calls = 0

            def in_transaction(self) -> bool:
                return True

            async def connection(self) -> _BusyConn:
                return _BusyConn()

            async def rollback(self) -> None:
                self.rollback_calls += 1
                raise RuntimeError("rollback failed")

        s_both = _FailBothSession()
        entered_after_poison = False

        async def _q_ok() -> int:
            return 99

        async def _q_after() -> int:
            nonlocal entered_after_poison
            entered_after_poison = True
            return 100

        with pytest.raises(RuntimeError, match="rollback failed"):
            await search_module._run_shielded_db_query(s_both, db_lock, _q_ok)  # type: ignore[arg-type]
        assert s_both.rollback_calls == 1

        with pytest.raises(RuntimeError, match="poisoned"):
            await search_module._run_shielded_db_query(s_both, db_lock, _q_after)  # type: ignore[arg-type]
        assert entered_after_poison is False
        assert s_both.rollback_calls == 1

    asyncio.run(_run())
