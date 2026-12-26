# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : system.py
"""系统健康检查与运行态响应契约。"""

from pydantic import BaseModel, Field

from app.core.enums import ServiceStatus, SystemCapability


class RootHealthOut(BaseModel):
    """根路径基础存活状态响应模型。"""

    status: ServiceStatus = Field(
        default=ServiceStatus.OK,
        description="服务基础存活状态",
        examples=[ServiceStatus.OK],
    )


class ComponentHealthOut(BaseModel):
    """单个基础设施组件健康状态契约。"""

    status: ServiceStatus = Field(
        default=ServiceStatus.OK,
        description="组件健康状态",
        examples=[ServiceStatus.OK],
    )
    enabled: bool = Field(
        default=False,
        description="组件是否已启用",
        examples=[True],
    )
    required: bool = Field(
        default=False,
        description="是否为核心必需依赖",
        examples=[True],
    )
    detail: str = Field(
        default="",
        max_length=256,
        description="组件状态补充说明或降级原因",
        examples=["连接正常"],
    )
    impacted_capabilities: list[SystemCapability] = Field(
        default_factory=list,
        description="组件故障或降级时受影响的业务能力列表",
        examples=[[SystemCapability.HYBRID_RETRIEVAL]],
    )


class LivenessStatusOut(BaseModel):
    """API 进程轻量存活探针响应模型。"""

    status: ServiceStatus = Field(
        default=ServiceStatus.OK,
        description="API 进程存活状态",
        examples=[ServiceStatus.OK],
    )
    app_name: str = Field(
        min_length=1,
        max_length=64,
        description="服务名称",
        examples=["loom-rag"],
    )
    env: str = Field(
        min_length=1,
        max_length=32,
        description="当前运行环境",
        examples=["development"],
    )
    pid: int = Field(
        ge=0,
        description="当前 API 进程 PID",
        examples=[12345],
    )


class HealthStatusOut(BaseModel):
    """API 进程与基础设施健康状态响应模型。"""

    status: ServiceStatus = Field(
        default=ServiceStatus.OK,
        description="服务整体存活与健康状态",
        examples=[ServiceStatus.OK],
    )
    ready: bool = Field(
        default=True,
        description="全部必需基础设施依赖是否就绪",
        examples=[True],
    )
    app_name: str = Field(
        min_length=1,
        max_length=64,
        description="服务名称",
        examples=["loom-rag"],
    )
    env: str = Field(
        min_length=1,
        max_length=32,
        description="当前运行环境",
        examples=["development"],
    )
    pid: int = Field(
        default=0,
        ge=0,
        description="当前 API 进程 PID",
        examples=[12345],
    )
    impaired_capabilities: list[SystemCapability] = Field(
        default_factory=list,
        description="因必需依赖故障而受损的不可用能力列表",
        examples=[[]],
    )
    degraded_capabilities: list[SystemCapability] = Field(
        default_factory=list,
        description="因可选依赖未配置或不可达而降级的能力列表",
        examples=[[]],
    )
    components: dict[str, ComponentHealthOut] = Field(
        default_factory=dict,
        description="各基础设施组件健康状态映射",
        examples=[
            {
                "database": {
                    "status": ServiceStatus.OK,
                    "enabled": True,
                    "required": True,
                    "detail": "连接正常",
                    "impacted_capabilities": [],
                },
            },
        ],
    )
