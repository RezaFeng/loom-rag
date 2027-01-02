# -*- coding: utf-8 -*-
"""PR14 确定性 Embedding 网关测试替身（实现 ModelGatewayClient.embeddings / probe_health 协议）。"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Sequence
from typing import Any

from app.core.enums import CircuitCompartment, QoSPriority
from app.integrations.model_gateway import ModelGatewayProbeResult, ModelGatewayProbeState
from app.retrieval.text_tokens import tokenize_text


def deterministic_unit_vector(text: str, *, dim: int = 1024) -> list[float]:
    """为测试文本构造确定性 L2 归一化稠密向量（基于词元哈希投影，使相同词元具有高余弦相似度）。"""
    effective_dim = max(1, int(dim))
    vec = [0.0] * effective_dim
    tokens = tokenize_text(text)
    if not tokens:
        tokens = [text.strip() or "__empty__"]
    for tok in tokens:
        digest = hashlib.sha256(tok.encode("utf-8")).digest()
        idx1 = int.from_bytes(digest[0:4], "big") % effective_dim
        idx2 = int.from_bytes(digest[4:8], "big") % effective_dim
        sign1 = 1.0 if (digest[8] & 1) == 0 else -1.0
        sign2 = 1.0 if (digest[9] & 1) == 0 else -1.0
        vec[idx1] += sign1
        vec[idx2] += 0.5 * sign2
    norm = math.sqrt(sum(v * v for v in vec))
    if norm <= 1e-12:
        vec[0] = 1.0
        return vec
    return [round(v / norm, 6) for v in vec]


class DeterministicEmbeddingGateway:
    """仅供 tests/ 显式注入的 Embedding 网关替身，支持调用记录、故障注入与维度篡改。"""

    def __init__(
        self,
        *,
        dimensions: int = 1024,
        model_name: str = "test-embedding-v1",
        fail_with: Exception | None = None,
        override_dim: int | None = None,
        healthy: bool = True,
    ) -> None:
        """初始化确定性测试 Embedding 网关替身。"""
        self.base_url = "http://fake-model-gateway.local"
        self.api_key = "fake-test-key"
        self.connect_timeout_seconds = 2.0
        self.read_timeout_seconds = 5.0
        self.rerank_timeout_seconds = 1.0
        self.dimensions = max(1, int(dimensions))
        self.model_name = model_name
        self.fail_with = fail_with
        self.override_dim = override_dim
        self.healthy = healthy
        self.calls: list[dict[str, Any]] = []

    def reset(self) -> None:
        """清空调用记录并恢复默认健康状态。"""
        self.calls.clear()
        self.fail_with = None
        self.override_dim = None
        self.healthy = True

    async def post_json(
        self,
        path: str,
        *,
        payload: dict[str, Any],
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        compartment: CircuitCompartment | str = CircuitCompartment.RERANKER,
        weight: int = 1,
    ) -> dict[str, Any]:
        """支持 /v1/embeddings 与 /v1/rerank 的确定性测试实现。"""
        del timeout_seconds, headers, priority, compartment, weight
        if path.rstrip("/").endswith("/embeddings"):
            return await self.embeddings(payload)
        if path.rstrip("/").endswith("/rerank"):
            query_text = str(payload.get("query") or "")
            documents = [str(doc) for doc in (payload.get("documents") or [])]
            q_tokens = set(tokenize_text(query_text))
            results: list[dict[str, Any]] = []
            for idx, doc_text in enumerate(documents):
                d_tokens = set(tokenize_text(doc_text))
                overlap = (len(q_tokens & d_tokens) / max(len(q_tokens), 1)) if q_tokens else 0.0
                phrase_bonus = 0.25 if query_text.strip() and query_text.strip().lower() in doc_text.lower() else 0.0
                score = round(min(1.0, 0.35 + 0.55 * overlap + phrase_bonus - idx * 1e-4), 6)
                results.append({"index": idx, "relevance_score": max(score, 0.01)})
            return {"results": results}
        raise ValueError(f"DeterministicEmbeddingGateway 未实现的路径: {path}")

    async def rerank(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        compartment: CircuitCompartment | str = CircuitCompartment.RERANKER,
        weight: int = 1,
        path: str = "/v1/rerank",
        *,
        request_deadline: Any = None,
        reserve_delivery_ms: float = 0.0,
        workload_bucket: Any = None,
        workload_score: float | None = None,
        diagnostics_sink: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """支持 /v1/rerank 的确定性测试实现，与 ModelGatewayClient.rerank 契约对齐。"""
        del priority, timeout_seconds, headers, compartment, weight, request_deadline, reserve_delivery_ms, workload_bucket
        if diagnostics_sink is not None:
            if workload_score is not None:
                diagnostics_sink["workload_score"] = round(float(workload_score), 3)
            diagnostics_sink["actual_ms"] = 0.1
        return await self.post_json(path, payload=payload)

    async def embeddings(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        compartment: CircuitCompartment | str = CircuitCompartment.EMBEDDING,
        weight: int = 1,
        path: str = "/v1/embeddings",
    ) -> dict[str, Any]:
        """返回与输入顺序严格对齐的确定性单位向量列表。"""
        del priority, timeout_seconds, headers, compartment, weight, path
        raw_input = payload.get("input", [])
        inputs = [str(raw_input)] if isinstance(raw_input, str) else [str(item) for item in raw_input]
        self.calls.append(
            {
                "model": str(payload.get("model") or self.model_name),
                "input": list(inputs),
            },
        )
        if self.fail_with is not None:
            raise self.fail_with
        effective_dim = self.override_dim if self.override_dim is not None else self.dimensions
        data = [
            {
                "object": "embedding",
                "index": idx,
                "embedding": deterministic_unit_vector(text, dim=effective_dim),
            }
            for idx, text in enumerate(inputs)
        ]
        return {
            "object": "list",
            "model": str(payload.get("model") or self.model_name),
            "data": data,
            "usage": {"prompt_tokens": len(inputs) * 8, "total_tokens": len(inputs) * 8},
        }

    async def probe_health(
        self,
        *,
        timeout_seconds: float = 1.5,
        required_models: Sequence[str] = (),
    ) -> ModelGatewayProbeResult:
        """模拟模型网关健康探测。"""
        del timeout_seconds, required_models
        if not self.healthy:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail="fake model gateway unavailable",
            )
        return ModelGatewayProbeResult(
            state=ModelGatewayProbeState.READY,
            is_healthy=True,
            detail="fake model gateway ready",
        )

    async def list_models(
        self,
        timeout_seconds: float = 3.0,
        path: str = "/v1/models",
        use_cache: bool = True,
    ) -> list[dict[str, Any]]:
        """返回假模型清单。"""
        del timeout_seconds, path, use_cache
        return [{"id": self.model_name, "object": "model"}]

    async def close(self) -> None:
        """无状态关闭桩。"""
        return None
