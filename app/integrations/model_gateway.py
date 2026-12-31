# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : model_gateway.py
"""内网模型网关异步 HTTP 客户端，支持显式超时、450ms Rerank 硬预算与可选 QoS 治理。"""

import asyncio
import json
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

import httpx
from loguru import logger

from app.core.custom_exception import QoSDeferred
from app.core.enums import CircuitCompartment, QoSPriority
from app.integrations.qos import WEIGHT_TEXT_UNIT, LeaseToken, QoSGovernor

HARD_RERANK_BUDGET_MS = 450
_MODELS_CACHE_TTL_SECONDS = 30.0
_MODELS_CACHE: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}


class ModelGatewayError(RuntimeError):
    """模型网关调用异常基类。"""


class ModelGatewayTimeoutError(ModelGatewayError, TimeoutError):
    """模型网关请求超时异常。"""


class ModelGatewayQoSRejectedError(ModelGatewayError):
    """模型网关请求被 QoS 租约信号量或熔断器拒绝异常。"""


class ModelGatewayHTTPError(ModelGatewayError):
    """模型网关非 2xx HTTP 状态码异常。"""

    def __init__(self, status_code: int, message: str) -> None:
        """保存 HTTP 状态码与脱敏后的错误描述。"""
        super().__init__(message)
        self.status_code = status_code


class ModelGatewayProbeState(StrEnum):
    """模型网关主动健康探测状态枚举。"""

    UNCONFIGURED = "unconfigured"
    AVAILABLE = "available"
    UNAUTHORIZED = "unauthorized"
    UNAVAILABLE = "unavailable"
    DEGRADED = "degraded"


@dataclass(frozen=True)
class ModelGatewayProbeResult:
    """模型网关主动健康探测结构化结论。"""

    state: ModelGatewayProbeState
    is_healthy: bool
    detail: str
    missing_models: tuple[str, ...] = ()


class ModelGatewayClient:
    """管理共享 httpx.AsyncClient 的内网模型网关客户端。"""

    def __init__(
        self,
        base_url: str = "",
        api_key: str = "",
        connect_timeout_seconds: float = 3.0,
        read_timeout_seconds: float = 30.0,
        rerank_timeout_ms: int = HARD_RERANK_BUDGET_MS,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        qos_governor: QoSGovernor | None = None,
    ) -> None:
        """初始化模型网关地址、超时预算、可选外部 HTTP 客户端及可选 QoS 治理器。"""
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.connect_timeout_seconds = max(0.05, float(connect_timeout_seconds))
        self.read_timeout_seconds = max(0.05, float(read_timeout_seconds))
        self.rerank_timeout_ms = max(1, int(rerank_timeout_ms))
        self._client = client
        self._owns_client = client is None
        self._transport = transport
        self.qos_governor = qos_governor

    @classmethod
    def from_settings(
        cls,
        settings: Any,
        qos_governor: QoSGovernor | None = None,
    ) -> "ModelGatewayClient":
        """根据应用配置构造 ModelGatewayClient 实例。"""
        return cls(
            base_url=getattr(settings, "MODEL_GATEWAY_BASE_URL", ""),
            api_key=getattr(settings, "MODEL_GATEWAY_API_KEY", ""),
            connect_timeout_seconds=getattr(settings, "MODEL_CONNECT_TIMEOUT_SECONDS", 3.0),
            read_timeout_seconds=getattr(settings, "MODEL_READ_TIMEOUT_SECONDS", 30.0),
            rerank_timeout_ms=getattr(settings, "MODEL_RERANK_TIMEOUT_MS", HARD_RERANK_BUDGET_MS),
            qos_governor=qos_governor,
        )

    @property
    def rerank_timeout_seconds(self) -> float:
        """返回受 450ms 硬预算封顶的 Rerank 超时时间（秒）。"""
        capped_ms = min(self.rerank_timeout_ms, HARD_RERANK_BUDGET_MS)
        return capped_ms / 1000.0

    @staticmethod
    def _infer_compartment(path: str) -> CircuitCompartment:
        """根据请求路径推断默认的熔断隔离舱。"""
        lowered = path.lower()
        if "rerank" in lowered:
            return CircuitCompartment.RERANKER
        if "embed" in lowered:
            return CircuitCompartment.EMBEDDING
        if "paddleocr" in lowered or "layout-parsing" in lowered:
            return CircuitCompartment.VISION_PADDLEOCR
        if "mineru" in lowered:
            return CircuitCompartment.VISION_MINERU
        if "qwen" in lowered or "vlm" in lowered:
            return CircuitCompartment.VISION_QWEN_VLM
        return CircuitCompartment.LLM_TAGGING

    def _build_timeout(self, timeout_seconds: float | None = None) -> httpx.Timeout:
        """构造显式 connect/read/write/pool 超时对象。"""
        read_timeout = self.read_timeout_seconds if timeout_seconds is None else max(0.01, float(timeout_seconds))
        connect_timeout = min(self.connect_timeout_seconds, read_timeout)
        return httpx.Timeout(
            connect=connect_timeout,
            read=read_timeout,
            write=read_timeout,
            pool=connect_timeout,
        )

    def _get_client(self) -> httpx.AsyncClient:
        """延迟初始化进程内共享的 httpx.AsyncClient 连接池。"""
        if self._client is None:
            default_headers: dict[str, str] = {
                "Accept": "application/json",
            }
            if self.api_key:
                default_headers["Authorization"] = f"Bearer {self.api_key}"
            self._client = httpx.AsyncClient(
                base_url=self.base_url or "http://127.0.0.1",
                headers=default_headers,
                timeout=self._build_timeout(),
                transport=self._transport,
            )
            self._owns_client = True
        return self._client

    async def post_json(
        self,
        path: str,
        payload: dict[str, Any],
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        compartment: CircuitCompartment | str | None = None,
        weight: int = WEIGHT_TEXT_UNIT,
        bypass_qos: bool = False,
        batch_backpressure: bool = False,
    ) -> dict[str, Any]:
        """向内网模型网关发送 JSON POST 请求并解析 JSON 响应。

        Args:
            path: 相对路径或完整目标 URL。
            payload: JSON 请求体字典。
            timeout_seconds: 可选的单次请求读取超时秒数。
            headers: 可选的附加请求头。
            priority: 可选 QoS 调度优先级（默认 P0_ONLINE）。
            compartment: 可选熔断隔离舱，未指定时按路径自动推断。
            weight: 可选加权租约权重（默认文本权重 1）。
            bypass_qos: 若调用方已在外层持有 QoS 租约则置 True 以避免重复扣减。
            batch_backpressure: 批处理扇出请求开启平滑容量背压等待（仅对非 P0_ONLINE 生效）。

        Returns:
            解析后的 JSON 字典响应。

        Raises:
            ModelGatewayQoSRejectedError: 启用 QoS 治理且当前隔离舱熔断或租约不足时抛出。
            ModelGatewayTimeoutError: 请求超过设定超时预算时抛出。
            ModelGatewayHTTPError: 模型服务返回非 2xx HTTP 状态码时抛出。
        """
        governor = None if bypass_qos else self.qos_governor
        resolved_compartment: CircuitCompartment | str = compartment if compartment is not None else self._infer_compartment(path)
        tier = priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower())
        lease_token: LeaseToken | None = None

        if governor is not None:
            governor = governor.for_compartment(resolved_compartment)
            try:
                if batch_backpressure and tier != QoSPriority.P0_ONLINE:
                    lease_token = await governor.acquire_for_batch_work(resolved_compartment, tier, weight)
                else:
                    lease_token = await governor.acquire_for_request(resolved_compartment, tier, weight)
            except QoSDeferred as exc:
                if tier == QoSPriority.P0_ONLINE:
                    raise ModelGatewayQoSRejectedError(str(exc)) from exc
                raise

        client = self._get_client()
        timeout = self._build_timeout(timeout_seconds)
        started = time.perf_counter()
        async with governor.active_request(lease_token) if governor is not None and lease_token is not None else nullcontext():
            try:
                response = await client.post(
                    path,
                    json=payload,
                    headers=headers,
                    timeout=timeout,
                )
                response.raise_for_status()
                data = response.json()
                if governor is not None:
                    await governor.record_success_async(
                        resolved_compartment,
                        rtt_seconds=max(0.0, time.perf_counter() - started),
                    )
                if isinstance(data, dict):
                    return data
                return {
                    "data": data,
                }
            except httpx.TimeoutException as exc:
                if governor is not None:
                    await governor.record_failure_async(resolved_compartment, status_code=None)
                logger.warning(f"模型网关请求超时: path={path}, timeout={timeout.read}s")
                raise ModelGatewayTimeoutError(f"模型网关请求超时: {path}") from exc
            except httpx.HTTPStatusError as exc:
                status_code = exc.response.status_code
                if governor is not None and (status_code == 429 or status_code >= 500):
                    await governor.record_failure_async(resolved_compartment, status_code=status_code)
                    if priority != QoSPriority.P0_ONLINE and status_code in (429, 503):
                        deferred = await governor.bulk_deferral()
                        raise deferred or QoSDeferred("upstream_throttle") from exc
                logger.warning(f"模型网关返回错误状态码: path={path}, status_code={status_code}")
                raise ModelGatewayHTTPError(status_code=status_code, message=f"模型网关请求失败，状态码: {status_code}") from exc
            except Exception:
                if governor is not None:
                    await governor.record_failure_async(resolved_compartment, status_code=None)
                raise

    async def chat_completions(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        compartment: CircuitCompartment | str = CircuitCompartment.LLM_TAGGING,
        weight: int = WEIGHT_TEXT_UNIT,
        path: str = "/v1/chat/completions",
    ) -> dict[str, Any]:
        """调用内网对话补全接口并按指定优先级接入 QoS 治理。"""
        return await self.post_json(
            path=path,
            payload=payload,
            timeout_seconds=timeout_seconds,
            headers=headers,
            priority=priority,
            compartment=compartment,
            weight=weight,
        )

    async def stream_chat_completions(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        compartment: CircuitCompartment | str = CircuitCompartment.LLM_TAGGING,
        weight: int = WEIGHT_TEXT_UNIT,
        path: str = "/v1/chat/completions",
    ) -> AsyncIterator[dict[str, Any]]:
        """以 SSE 流式方式调用内网对话补全接口，逐块产出解析后的 JSON 字典直至 data: [DONE]。"""
        governor = self.qos_governor
        resolved_compartment: CircuitCompartment | str = compartment
        lease_token: LeaseToken | None = None

        if governor is not None:
            governor = governor.for_compartment(resolved_compartment)
            try:
                lease_token = await governor.acquire_for_request(resolved_compartment, priority, weight)
            except QoSDeferred as exc:
                if priority == QoSPriority.P0_ONLINE:
                    raise ModelGatewayQoSRejectedError(str(exc)) from exc
                raise

        stream_payload = dict(payload)
        stream_payload["stream"] = True
        stream_payload.setdefault("stream_options", {"include_usage": True})

        req_headers: dict[str, str] = {"Accept": "text/event-stream"}
        if headers:
            req_headers.update(headers)

        client = self._get_client()
        timeout = self._build_timeout(timeout_seconds)
        started = time.perf_counter()
        async with governor.active_request(lease_token) if governor is not None and lease_token is not None else nullcontext():
            try:
                async with client.stream(
                    "POST",
                    path,
                    json=stream_payload,
                    headers=req_headers,
                    timeout=timeout,
                ) as response:
                    if response.status_code >= 400:
                        await response.aread()
                        response.raise_for_status()
                    async for raw_line in response.aiter_lines():
                        line = raw_line.strip()
                        if not line or line.startswith(":") or not line.startswith("data:"):
                            continue
                        data_str = line[5:].strip()
                        if not data_str:
                            continue
                        if data_str == "[DONE]":
                            break
                        try:
                            chunk = json.loads(data_str)
                        except json.JSONDecodeError:
                            logger.debug(f"忽略无法解析的模型流式片段: {data_str[:120]}")
                            continue
                        if isinstance(chunk, dict):
                            yield chunk
                if governor is not None:
                    await governor.record_success_async(
                        resolved_compartment,
                        rtt_seconds=max(0.0, time.perf_counter() - started),
                    )
            except asyncio.CancelledError:
                raise
            except httpx.TimeoutException as exc:
                if governor is not None:
                    await governor.record_failure_async(resolved_compartment, status_code=None)
                logger.warning(f"模型网关流式请求超时: path={path}, timeout={timeout.read}s")
                raise ModelGatewayTimeoutError(f"模型网关请求超时: {path}") from exc
            except httpx.HTTPStatusError as exc:
                status_code = exc.response.status_code
                if governor is not None and (status_code == 429 or status_code >= 500):
                    await governor.record_failure_async(resolved_compartment, status_code=status_code)
                    if priority != QoSPriority.P0_ONLINE and status_code in (429, 503):
                        deferred = await governor.bulk_deferral()
                        raise deferred or QoSDeferred("upstream_throttle") from exc
                logger.warning(f"模型网关流式请求返回错误状态码: path={path}, status_code={status_code}")
                raise ModelGatewayHTTPError(status_code=status_code, message=f"模型网关请求失败，状态码: {status_code}") from exc
            except Exception:
                if governor is not None:
                    await governor.record_failure_async(resolved_compartment, status_code=None)
                raise

    async def embeddings(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        compartment: CircuitCompartment | str = CircuitCompartment.EMBEDDING,
        weight: int = WEIGHT_TEXT_UNIT,
        path: str = "/v1/embeddings",
        batch_backpressure: bool = False,
    ) -> dict[str, Any]:
        """调用内网向量化接口并按指定优先级接入 QoS 治理。"""
        return await self.post_json(
            path=path,
            payload=payload,
            timeout_seconds=timeout_seconds,
            headers=headers,
            priority=priority,
            compartment=compartment,
            weight=weight,
            batch_backpressure=batch_backpressure,
        )

    async def rerank(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = QoSPriority.P0_ONLINE,
        timeout_seconds: float | None = None,
        headers: dict[str, str] | None = None,
        compartment: CircuitCompartment | str = CircuitCompartment.RERANKER,
        weight: int = WEIGHT_TEXT_UNIT,
        path: str = "/v1/rerank",
    ) -> dict[str, Any]:
        """调用内网精排接口，强制执行 450ms 硬超时预算并接入 QoS 治理。"""
        hard_cap_seconds = HARD_RERANK_BUDGET_MS / 1000.0
        effective_timeout = self.rerank_timeout_seconds if timeout_seconds is None else min(max(0.01, float(timeout_seconds)), hard_cap_seconds)
        return await self.post_json(
            path=path,
            payload=payload,
            timeout_seconds=effective_timeout,
            headers=headers,
            priority=priority,
            compartment=compartment,
            weight=weight,
        )

    async def list_models(
        self,
        timeout_seconds: float = 3.0,
        path: str = "/v1/models",
        use_cache: bool = True,
    ) -> list[dict[str, Any]]:
        """发现内网模型网关当前可用的模型列表（容错降级，不触发 QoS 熔断）。"""
        if not self.base_url.strip():
            return []
        cache_key = (self.base_url, self.api_key)
        now = time.monotonic()
        if use_cache and self._transport is None:
            cached = _MODELS_CACHE.get(cache_key)
            if cached is not None and (now - cached[0]) < _MODELS_CACHE_TTL_SECONDS:
                return [dict(item) for item in cached[1]]

        client = self._get_client()
        read_timeout = max(0.2, float(timeout_seconds))
        connect_timeout = min(1.5, read_timeout)
        timeout = httpx.Timeout(
            connect=connect_timeout,
            read=read_timeout,
            write=read_timeout,
            pool=connect_timeout,
        )
        try:
            response = await client.get(path, timeout=timeout)
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, OSError, ValueError, RuntimeError) as exc:
            logger.debug(f"模型网关模型列表发现降级返回空列表: path={path}, err={exc}")
            return []

        raw_items: Any = payload.get("data") if isinstance(payload, dict) else payload
        if not isinstance(raw_items, list):
            return []
        items = [dict(item) for item in raw_items if isinstance(item, dict) and str(item.get("id") or "").strip()]
        if use_cache and self._transport is None:
            _MODELS_CACHE[cache_key] = (now, items)
        return [dict(item) for item in items]

    async def probe_health(
        self,
        timeout_seconds: float = 1.5,
        required_models: Sequence[str] = (),
    ) -> ModelGatewayProbeResult:
        """执行有界健康探测，分级区分未配置、鉴权失败、模型缺失降级、不可达与可用状态。"""
        if not self.base_url.strip():
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNCONFIGURED,
                is_healthy=False,
                detail="未配置网关地址",
            )

        normalized_required = tuple(dict.fromkeys(model.strip() for model in required_models if isinstance(model, str) and model.strip()))
        client = self._get_client()
        total_budget = max(0.05, float(timeout_seconds))
        deadline = time.monotonic() + total_budget

        health_ok = False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail="模型网关探测超时",
            )
        try:
            health_resp = await client.get("/health", timeout=self._build_timeout(remaining))
        except httpx.TimeoutException:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail="模型网关探测超时",
            )
        except (httpx.ConnectError, httpx.HTTPError, OSError, RuntimeError) as exc:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail=f"模型网关不可达: {type(exc).__name__}",
            )

        if health_resp.status_code in {401, 403}:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAUTHORIZED,
                is_healthy=False,
                detail=f"模型网关鉴权失败 (HTTP {health_resp.status_code})",
            )
        if 200 <= health_resp.status_code < 300:
            health_ok = True

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail="模型网关探测超时",
            )
        try:
            models_resp = await client.get("/v1/models", timeout=self._build_timeout(remaining))
        except httpx.TimeoutException:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail="模型网关探测超时",
            )
        except (httpx.ConnectError, httpx.HTTPError, OSError, RuntimeError) as exc:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAVAILABLE,
                is_healthy=False,
                detail=f"模型网关不可达: {type(exc).__name__}",
            )

        if models_resp.status_code in {401, 403}:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.UNAUTHORIZED,
                is_healthy=False,
                detail=f"模型网关鉴权失败 (HTTP {models_resp.status_code})",
            )

        if models_resp.status_code == 200:
            available_ids: set[str] = set()
            try:
                payload = models_resp.json()
            except ValueError:
                payload = None
            raw_items: Any = payload.get("data") if isinstance(payload, dict) else payload
            if isinstance(raw_items, list):
                for item in raw_items:
                    if isinstance(item, dict):
                        model_id = str(item.get("id") or "").strip()
                        if model_id:
                            available_ids.add(model_id)

            if normalized_required:
                missing = tuple(model for model in normalized_required if model not in available_ids)
                if missing:
                    return ModelGatewayProbeResult(
                        state=ModelGatewayProbeState.DEGRADED,
                        is_healthy=False,
                        detail=f"已配置模型未加载: {', '.join(missing)}",
                        missing_models=missing,
                    )
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.AVAILABLE,
                is_healthy=True,
                detail="连接正常",
            )

        if health_ok and not normalized_required and models_resp.status_code == 404:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.AVAILABLE,
                is_healthy=True,
                detail="健康端点正常",
            )

        return ModelGatewayProbeResult(
            state=ModelGatewayProbeState.UNAVAILABLE,
            is_healthy=False,
            detail=f"模型网关不可用 (HTTP {models_resp.status_code})",
        )

    async def ping(self, timeout_seconds: float = 1.5) -> bool:
        """执行有界连通性探活，委托给 probe_health 并返回是否健康。"""
        result = await self.probe_health(timeout_seconds=timeout_seconds)
        return result.is_healthy

    async def close(self) -> None:
        """关闭共享 httpx.AsyncClient 连接池。"""
        if self._client is None:
            return
        client = self._client
        self._client = None
        if self._owns_client:
            await client.aclose()
