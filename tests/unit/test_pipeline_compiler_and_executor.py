# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:38:00
# @Author  : yangyuexiong
# @File    : test_pipeline_compiler_and_executor.py
"""验证声明式流水线编译器（YAML/字典、并发层、环检测、端口契约、在线写禁令）与异步执行器降级策略。"""

import asyncio
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.components.builtin import ensure_builtin_operators_registered
from app.core.custom_exception import CustomException
from app.pipelines.compiler import compile_pipeline
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry, OperatorSpec
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
)

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"


def test_compile_yaml_templates_and_default_release() -> None:
    """验证根目录 pipelines/*.yaml 与 DEFAULT_RELEASE_DEFINITION 均可静态编译且检索层并发分层正确。"""
    registry = ensure_builtin_operators_registered()

    for filename in (
        "structured-text.yaml",
        "native-pdf.yaml",
        "enterprise-hybrid.yaml",
    ):
        yaml_text = (_PIPELINES_DIR / filename).read_text(encoding="utf-8")
        compiled = compile_pipeline(yaml_text, registry=registry)
        assert compiled.compiled_digest
        assert len(compiled.compiled_digest) == 64
        assert compiled.output_node_id in compiled.nodes

    hybrid_yaml = (_PIPELINES_DIR / "enterprise-hybrid.yaml").read_text(encoding="utf-8")
    compiled_hybrid_yaml = compile_pipeline(hybrid_yaml, registry=registry)
    compiled_hybrid_dict = compile_pipeline(DEFAULT_HYBRID_RETRIEVE_PIPELINE, registry=registry)
    assert compiled_hybrid_yaml.compiled_digest == compiled_hybrid_dict.compiled_digest

    # 验证 BM25、Dense、Anchor 三路召回落入同一并发拓扑层
    parallel_layer = next(
        (layer for layer in compiled_hybrid_yaml.layers if "lexical" in layer),
        (),
    )
    assert set(parallel_layer) == {
        "anchor",
        "lexical",
        "semantic",
    }

    # 验证 default-release.yaml 结构与 DEFAULT_RELEASE_DEFINITION 全部子图可编译
    release_yaml_obj = yaml.safe_load((_PIPELINES_DIR / "default-release.yaml").read_text(encoding="utf-8"))
    assert release_yaml_obj["kind"] == "release"
    assert release_yaml_obj["name"] == "default-enterprise"
    assert "amends-co-recall@1" in release_yaml_obj["policies"]

    for ingest_def in DEFAULT_RELEASE_DEFINITION["ingest_routes"].values():
        compiled_ingest = compile_pipeline(ingest_def, registry=registry)
        assert compiled_ingest.kind == "ingest"
    for retrieve_def in DEFAULT_RELEASE_DEFINITION["retrieve_profiles"].values():
        compiled_retrieve = compile_pipeline(retrieve_def, registry=registry)
        assert compiled_retrieve.kind == "retrieve"


def test_compiler_rejects_cycle_port_mismatch_and_online_write_op() -> None:
    """验证编译器精确拦截有向环（40027）、端口类型不兼容（40025）与在线检索写算子（40018）。"""
    registry = ensure_builtin_operators_registered()

    cyclic_pipeline: dict[str, Any] = {
        "kind": "retrieve",
        "name": "cyclic-demo",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {
                "id": "plan",
                "op": "query.analyze@1.0.0",
                "from": "input",
            },
            {
                "id": "node_a",
                "op": "fusion.rrf@1.0.0",
                "from": "node_b",
            },
            {
                "id": "node_b",
                "op": "fusion.rrf@1.0.0",
                "from": "node_a",
            },
        ],
        "output": "node_b",
    }
    with pytest.raises(CustomException) as cycle_exc:
        compile_pipeline(cyclic_pipeline, registry=registry)
    assert cycle_exc.value.status_code == 400
    assert cycle_exc.value.custom_code == 40027

    port_mismatch_pipeline: dict[str, Any] = {
        "kind": "retrieve",
        "name": "port-mismatch-demo",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {
                "id": "plan",
                "op": "query.analyze@1.0.0",
                "from": "input",
            },
            {
                "id": "bad_fusion",
                "op": "fusion.dbsf@1.0.0",
                "from": "plan",
            },
        ],
        "output": "bad_fusion",
    }
    with pytest.raises(CustomException) as port_exc:
        compile_pipeline(port_mismatch_pipeline, registry=registry)
    assert port_exc.value.status_code == 400
    assert port_exc.value.custom_code == 40025

    write_test_registry = OperatorRegistry()
    ensure_builtin_operators_registered(write_test_registry)
    write_test_registry.register(
        OperatorSpec(
            op_id="test.write_sink@1.0.0",
            kind="ingest",
            input_types=("index_bundle/v1",),
            output_type="write_receipt/v1",
            description="测试专用写算子（用于验证在线图写禁令 40018）",
            is_write_op=True,
        ),
    )
    online_write_pipeline: dict[str, Any] = {
        "kind": "retrieve",
        "name": "online-write-forbidden",
        "version": 1,
        "input": "index_bundle/v1",
        "nodes": [
            {
                "id": "illegal_write",
                "op": "test.write_sink@1.0.0",
                "from": "input",
            },
        ],
        "output": "illegal_write",
    }
    with pytest.raises(CustomException) as write_exc:
        compile_pipeline(online_write_pipeline, registry=write_test_registry)
    assert write_exc.value.status_code == 400
    assert write_exc.value.custom_code == 40018


def test_executor_timeout_skip_and_use_fallback_traces() -> None:
    """验证节点超时后 on_unavailable='skip' 与 on_unavailable={'use': ...} 均平滑降级并记录阶段追踪。"""
    registry = ensure_builtin_operators_registered()
    pipeline_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "degrade-test",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {
                "id": "plan",
                "op": "query.analyze@1.0.0",
                "from": "input",
            },
            {
                "id": "lexical",
                "op": "recall.bm25@1.0.0",
                "from": "plan",
            },
            {
                "id": "semantic",
                "op": "recall.dense@1.0.0",
                "from": "plan",
                "timeout_ms": 20,
                "on_unavailable": "skip",
            },
            {
                "id": "fused",
                "op": "fusion.rrf@1.0.0",
                "from": [
                    "lexical",
                    "semantic",
                ],
            },
            {
                "id": "ranked",
                "op": "rank.dpp@1.0.0",
                "from": "fused",
                "timeout_ms": 20,
                "on_unavailable": {
                    "use": "fused",
                },
            },
        ],
        "output": "ranked",
    }
    compiled = compile_pipeline(pipeline_def, registry=registry)

    async def _slow_handler(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[str]:
        """模拟超时的外部推理算子。"""
        del node_input, params, context
        await asyncio.sleep(0.2)
        return ["never_reached"]

    def _fast_plan(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> str:
        """返回测试查询字符串。"""
        del params, context
        return str(node_input)

    def _fast_bm25(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[str]:
        """返回模拟词法召回命中。"""
        del node_input, params, context
        return ["hit_bm25_1"]

    def _fast_fusion(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[str]:
        """合并所有非空分支命中。"""
        del params, context
        merged: list[str] = []
        for branch in node_input:
            merged.extend(branch)
        return merged

    handlers: dict[str, Any] = {
        "query.analyze@1.0.0": _fast_plan,
        "recall.bm25@1.0.0": _fast_bm25,
        "recall.dense@1.0.0": _slow_handler,
        "fusion.rrf@1.0.0": _fast_fusion,
        "rank.dpp@1.0.0": _slow_handler,
    }

    output, traces = asyncio.run(
        execute_pipeline(
            compiled=compiled,
            initial_input="企业信息安全审计",
            handlers=handlers,
        ),
    )

    assert output == ["hit_bm25_1"]
    trace_by_node = {stage.node_id: stage for stage in traces}
    assert trace_by_node["semantic"].status == "skipped"
    assert trace_by_node["semantic"].detail["degraded"] is True
    assert trace_by_node["semantic"].detail["error_type"] == "TimeoutError"

    assert trace_by_node["ranked"].status == "fallback"
    assert trace_by_node["ranked"].detail["degraded"] is True
    assert trace_by_node["ranked"].detail["fallback_node"] == "fused"
    assert trace_by_node["lexical"].status == "ok"
    assert trace_by_node["fused"].status == "ok"
