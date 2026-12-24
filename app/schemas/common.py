# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:07:00
# @Author  : yangyuexiong
# @File    : common.py
"""通用接口请求与统一响应契约。"""

from typing import Any

from pydantic import BaseModel, Field


class ApiResponseOut[DataT](BaseModel):
    """统一接口响应包装契约。"""

    code: int = Field(default=200, ge=100, le=99999, description="业务状态码", examples=[200])
    message: str = Field(default="操作成功", min_length=1, max_length=256, description="中文提示信息", examples=["操作成功"])
    data: DataT | None = Field(default=None, description="业务响应数据")


class CommonPydanticCreate(BaseModel):
    """通用创建审计字段基类。"""

    remark: str | None = Field(default=None, max_length=255, description="备注说明", examples=["初始录入"])
    creator: str | None = Field(default=None, max_length=64, description="创建人标识（由鉴权上下文注入）", examples=["system"])
    creator_id: int | None = Field(default=None, ge=1, description="创建人 ID（由鉴权上下文注入）", examples=[1])

    def to_payload(self, **kwargs: Any) -> dict[str, Any]:
        """导出显式传入的字段字典。"""
        return self.model_dump(exclude_unset=True, **kwargs)


class CommonPydanticUpdate(BaseModel):
    """通用更新审计字段基类。"""

    id: int | None = Field(default=None, ge=1, description="待更新记录主键 ID", examples=[1])
    remark: str | None = Field(default=None, max_length=255, description="备注说明", examples=["参数调整"])
    modifier: str | None = Field(default=None, max_length=64, description="更新人标识（由鉴权上下文注入）", examples=["system"])
    modifier_id: int | None = Field(default=None, ge=1, description="更新人 ID（由鉴权上下文注入）", examples=[1])

    def to_payload(self, **kwargs: Any) -> dict[str, Any]:
        """导出显式更新且非空的字段字典。"""
        return self.model_dump(exclude_unset=True, exclude_defaults=True, exclude_none=True, **kwargs)
