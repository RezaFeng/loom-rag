# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:07:00
# @Author  : yangyuexiong
# @File    : system.py
"""系统健康检查与运行态响应契约。"""

from pydantic import BaseModel, Field

from app.core.enums import ServiceStatus


class HealthStatusOut(BaseModel):
    """API 进程健康状态响应模型。"""

    status: ServiceStatus = Field(default=ServiceStatus.OK, description="服务存活状态", examples=[ServiceStatus.OK])
    app_name: str = Field(min_length=1, max_length=64, description="服务名称", examples=["loom-rag"])
    env: str = Field(min_length=1, max_length=32, description="当前运行环境", examples=["development"])
