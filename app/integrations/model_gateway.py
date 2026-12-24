# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : model_gateway.py
"""内网模型网关异步 HTTP 客户端，支持显式超时与 450ms Rerank 硬预算。"""

from typing import Any

import httpx
from loguru import logger

HARD_RERANK_BUDGET_MS = 450


class ModelGatewayError(RuntimeError):
    """模型网关调用异常基类。"""


class ModelGatewayTimeoutError(ModelGatewayError, TimeoutError):
    """模型网关请求超时异常。"""


class ModelGatewayHTTPError(ModelGatewayError):
    """模型网关非 2xx HTTP 状态码异常。"""

    def __init__(self, status_code: int, message: str) -> None:
        """保存 HTTP 状态码与脱敏后的错误描述。"""
        super().__init__(message)
        self.status_code = status_code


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
    ) -> None:
        """初始化模型网关地址、超时预算与可选外部 HTTP 客户端。"""
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.connect_timeout_seconds = max(0.05, float(connect_timeout_seconds))
        self.read_timeout_seconds = max(0.05, float(read_timeout_seconds))
        self.rerank_timeout_ms = max(1, int(rerank_timeout_ms))
        self._client = client
        self._owns_client = client is None
        self._transport = transport

    @classmethod
    def from_settings(cls, settings: Any) -> "ModelGatewayClient":
        """根据应用配置构造 ModelGatewayClient 实例。"""
        return cls(
            base_url=getattr(settings, "MODEL_GATEWAY_BASE_URL", ""),
            api_key=getattr(settings, "MODEL_GATEWAY_API_KEY", ""),
            connect_timeout_seconds=getattr(settings, "MODEL_CONNECT_TIMEOUT_SECONDS", 3.0),
            read_timeout_seconds=getattr(settings, "MODEL_READ_TIMEOUT_SECONDS", 30.0),
            rerank_timeout_ms=getattr(settings, "MODEL_RERANK_TIMEOUT_MS", HARD_RERANK_BUDGET_MS),
        )

    @property
    def rerank_timeout_seconds(self) -> float:
        """返回受 450ms 硬预算封顶的 Rerank 超时时间（秒）。"""
        capped_ms = min(self.rerank_timeout_ms, HARD_RERANK_BUDGET_MS)
        return capped_ms / 1000.0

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
    ) -> dict[str, Any]:
        """向内网模型网关发送 JSON POST 请求并解析 JSON 响应。

        Args:
            path: 相对路径或完整目标 URL。
            payload: JSON 请求体字典。
            timeout_seconds: 可选的单次请求读取超时秒数。
            headers: 可选的附加请求头。

        Returns:
            解析后的 JSON 字典响应。

        Raises:
            ModelGatewayTimeoutError: 请求超过设定超时预算时抛出。
            ModelGatewayHTTPError: 模型服务返回非 2xx HTTP 状态码时抛出。
        """
        client = self._get_client()
        timeout = self._build_timeout(timeout_seconds)
        try:
            response = await client.post(
                path,
                json=payload,
                headers=headers,
                timeout=timeout,
            )
            response.raise_for_status()
            data = response.json()
            if isinstance(data, dict):
                return data
            return {
                "data": data,
            }
        except httpx.TimeoutException as exc:
            logger.warning(f"模型网关请求超时: path={path}, timeout={timeout.read}s")
            raise ModelGatewayTimeoutError(f"模型网关请求超时: {path}") from exc
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            logger.warning(f"模型网关返回错误状态码: path={path}, status_code={status_code}")
            raise ModelGatewayHTTPError(status_code=status_code, message=f"模型网关请求失败，状态码: {status_code}") from exc

    async def close(self) -> None:
        """关闭共享 httpx.AsyncClient 连接池。"""
        if self._client is None:
            return
        client = self._client
        self._client = None
        if self._owns_client:
            await client.aclose()
