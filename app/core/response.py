# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:05:00
# @Author  : yangyuexiong
# @File    : response.py
"""统一 JSON 响应封装。"""

from typing import Any

from fastapi.responses import JSONResponse

from app.utils.time_tools import TimeTools

HTTP_STATUS_MESSAGES = {
    200: "操作成功",
    201: "创建成功",
    202: "已受理后台处理",
    400: "请求参数错误",
    401: "未授权访问",
    403: "无权限执行该操作",
    404: "请求资源不存在",
    409: "数据版本冲突",
    422: "请求校验未通过",
    500: "服务器内部错误",
}


def custom_http_dict(custom_code: int) -> str:
    """根据业务状态码返回默认中文提示文案。"""
    return HTTP_STATUS_MESSAGES.get(custom_code, "操作完成")


def api_response(
    http_code: int = 200,
    code: int = 200,
    message: str | None = None,
    data: Any = None,
    datetime_format: bool = True,
    is_pop: bool = True,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """构建统一 JSON 响应，并按需格式化时间字段或省略空数据。"""
    resolved_message = message or custom_http_dict(code)

    if isinstance(data, dict) and datetime_format:
        data = data.copy()
        if data.get("create_time"):
            data["create_time"] = TimeTools.convert_to_standard_format(data["create_time"])
        if data.get("update_time"):
            data["update_time"] = TimeTools.convert_to_standard_format(data["update_time"])

    content: dict[str, Any] = {
        "code": code,
        "message": resolved_message,
        "data": data,
    }
    if data is None and is_pop:
        content.pop("data")

    return JSONResponse(status_code=http_code, content=content, headers=headers)
