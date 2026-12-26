# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:07:00
# @Author  : yangyuexiong
# @File    : common.py
"""通用接口请求与统一响应契约。"""

from pydantic import BaseModel, Field


class ApiResponseOut[DataT](BaseModel):
    """统一接口响应包装契约。"""

    code: int = Field(default=200, ge=100, le=99999, description="业务状态码", examples=[200])
    message: str = Field(default="操作成功", min_length=1, max_length=256, description="中文提示信息", examples=["操作成功"])
    data: DataT | None = Field(default=None, description="业务响应数据")
