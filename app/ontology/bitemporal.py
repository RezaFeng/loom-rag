# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:20:00
# @Author  : yangyuexiong
# @File    : bitemporal.py
"""双时态（业务有效时间 × 系统记录时间）左闭右开区间可见性与替代窗口计算模块。"""

from datetime import datetime
from zoneinfo import ZoneInfo

from app.core.custom_exception import CustomException

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def _align_datetimes(left: datetime, right: datetime) -> tuple[datetime, datetime]:
    """对齐两个时间对象的时区语义，支持无时区上海本地时间与带时区时间的无异常比较。"""
    if (left.tzinfo is None) == (right.tzinfo is None):
        return (left, right)
    if left.tzinfo is None:
        return (left.replace(tzinfo=_SHANGHAI_TZ), right)
    return (left, right.replace(tzinfo=_SHANGHAI_TZ))


def _in_half_open_interval(
    *,
    start: datetime | None,
    end: datetime | None,
    point: datetime,
) -> bool:
    """判断时间点是否落在左闭右开区间 ``[start, end)`` 内（``None`` 表示无界）。"""
    if start is not None:
        norm_start, norm_point = _align_datetimes(start, point)
        if norm_point < norm_start:
            return False
    if end is not None:
        norm_end, norm_point = _align_datetimes(end, point)
        if norm_point >= norm_end:
            return False
    return True


def is_bitemporal_visible(
    *,
    valid_from: datetime | None,
    valid_to: datetime | None,
    system_from: datetime | None,
    system_to: datetime | None,
    valid_at: datetime,
    system_at: datetime,
) -> bool:
    """判断断言记录在指定业务时间与系统时间视角下是否可见。

    同时检查业务有效时间区间 ``[valid_from, valid_to)`` 与系统记录时间区间
    ``[system_from, system_to)``；任一边界为 ``None`` 表示该侧无界（``-inf`` 或 ``+inf``）。

    Args:
        valid_from: 业务有效时间起点（左闭），``None`` 表示无下界。
        valid_to: 业务有效时间终点（右开），``None`` 表示无上界。
        system_from: 系统记录时间起点（左闭），``None`` 表示无下界。
        system_to: 系统记录时间终点（右开），``None`` 表示当前仍有效。
        valid_at: 目标查询业务时间点。
        system_at: 目标查询系统知识视角时间点。

    Returns:
        当且仅当两个左闭右开区间均包含对应查询时间点时返回 ``True``。
    """
    return _in_half_open_interval(
        start=valid_from,
        end=valid_to,
        point=valid_at,
    ) and _in_half_open_interval(
        start=system_from,
        end=system_to,
        point=system_at,
    )


def compute_supersession_window(
    *,
    existing_system_from: datetime | None,
    superseded_at: datetime,
) -> tuple[datetime, datetime]:
    """计算旧断言被替代关闭与新断言生效的连续双时态系统时间边界。

    保证旧记录闭区间终点 ``closed_system_to`` 与新记录开区间起点 ``new_system_from``
    严格衔接且等于 ``superseded_at``，形成零重叠、零空洞的左闭右开连续版本链。

    Args:
        existing_system_from: 旧记录当前的系统生效时间起点；非空时校验 ``superseded_at >= existing_system_from``。
        superseded_at: 发生替代或更正的系统时间点。

    Returns:
        ``(closed_system_to, new_system_from)`` 二元组，两项均为 ``superseded_at``。

    Raises:
        CustomException: 当 ``superseded_at`` 早于 ``existing_system_from`` 时抛出 400（``custom_code=40052``）。
    """
    if existing_system_from is not None:
        norm_existing, norm_superseded = _align_datetimes(existing_system_from, superseded_at)
        if norm_superseded < norm_existing:
            raise CustomException(
                status_code=400,
                detail="替代关闭时间不能早于旧记录的系统生效起点",
                custom_code=40052,
            )
    return (superseded_at, superseded_at)


__all__ = [
    "compute_supersession_window",
    "is_bitemporal_visible",
]
