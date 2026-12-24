# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:05:00
# @Author  : yangyuexiong
# @File    : enums.py
"""全局业务枚举定义。"""

from enum import StrEnum


class Environment(StrEnum):
    """运行环境枚举。"""

    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class ServiceStatus(StrEnum):
    """服务健康状态枚举。"""

    OK = "ok"
    DEGRADED = "degraded"
