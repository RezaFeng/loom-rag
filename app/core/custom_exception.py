# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:05:00
# @Author  : yangyuexiong
# @File    : custom_exception.py
"""自定义业务异常定义。"""

from typing import Any


class CustomException(Exception):
    """统一业务异常，携带业务状态码与可选错误详情。"""

    def __init__(
        self,
        status_code: int = 400,
        detail: str = "出现异常",
        custom_code: int | None = None,
        data: Any = None,
        retry_after_seconds: int | None = None,
    ) -> None:
        """保存 HTTP 状态码、业务错误码及可选附加数据。"""
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail
        self.custom_code = status_code if custom_code is None else custom_code
        self.data = data
        self.retry_after_seconds = retry_after_seconds


class QoSDeferred(RuntimeError):
    """Transient admission failure with a delay for the PG scheduler."""

    def __init__(self, reason: str, retry_after_seconds: int = 5) -> None:
        """Store the deferral reason and the scheduler delay."""
        super().__init__(reason)
        self.reason = reason
        self.retry_after_seconds = retry_after_seconds


class QoSWeightError(ValueError):
    """The requested weight can never fit into the configured pool tier."""
