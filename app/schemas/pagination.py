# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:07:00
# @Author  : yangyuexiong
# @File    : pagination.py
"""通用分页查询参数与结果组装工具。"""

from typing import Any


def page_size(page: int, size: int) -> tuple[int, int]:
    """根据页码与每页条数计算数据库偏移量与限制数。"""
    return (page - 1) * size, size


def query_result(records: list[Any], now_page: int, total: int) -> dict[str, Any]:
    """组装标准分页响应数据结构。"""
    return {
        "records": records,
        "now_page": now_page,
        "total": total,
    }
