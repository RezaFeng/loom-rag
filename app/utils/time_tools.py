# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:05:00
# @Author  : yangyuexiong
# @File    : time_tools.py
"""时间格式转换工具。"""

from datetime import datetime

import pytz

SHANGHAI_TZ = pytz.timezone("Asia/Shanghai")


class TimeTools:
    """时间标准化处理工具类。"""

    @staticmethod
    def convert_to_standard_format(value: datetime | str) -> str:
        """将时间对象或 ISO 时间字符串转换为标准上海时间字符串。"""
        if isinstance(value, str):
            return value
        if value.tzinfo is None:
            localized = SHANGHAI_TZ.localize(value)
        else:
            localized = value.astimezone(SHANGHAI_TZ)
        return localized.strftime("%Y-%m-%d %H:%M:%S")
