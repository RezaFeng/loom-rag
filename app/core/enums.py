# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : enums.py
"""全局基础设施与运行态枚举定义。"""

from enum import StrEnum


class AuthMode(StrEnum):
    """多租户鉴权与可信边界模式枚举。"""

    DEV_PASSTHROUGH = "dev_passthrough"
    SERVICE_TOKEN = "service_token"  # noqa: S105
    GATEWAY_HMAC = "gateway_hmac"


class Environment(StrEnum):
    """运行环境枚举。"""

    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class ServiceStatus(StrEnum):
    """服务与组件健康状态枚举。"""

    OK = "ok"
    DEGRADED = "degraded"
    UNAVAILABLE = "unavailable"


class QoSPriority(StrEnum):
    """模型调用与资源调度三级优先级枚举。"""

    P0_ONLINE = "p0_online"
    P1_FASTTRACK = "p1_fasttrack"
    P2_BULK = "p2_bulk"


class CircuitCompartment(StrEnum):
    """模型与外部依赖熔断隔离舱枚举。"""

    VISION = "vision"
    LLM_TAGGING = "llm_tagging"
    EMBEDDING = "embedding"
    RERANKER = "reranker"
    OPENSEARCH = "opensearch"


class CircuitState(StrEnum):
    """熔断器运行状态枚举。"""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class VisionProviderKind(StrEnum):
    """内网视觉解析提供方类型枚举。"""

    PADDLEOCR = "paddleocr"
    MINERU = "mineru"
    QWEN_VLM = "qwen_vlm"


__all__ = [
    "AuthMode",
    "CircuitCompartment",
    "CircuitState",
    "Environment",
    "QoSPriority",
    "ServiceStatus",
    "VisionProviderKind",
]
