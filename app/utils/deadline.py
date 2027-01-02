# -*- coding: utf-8 -*-
# @Time    : 2027-01-02 04:45:00
# @Author  : yangyuexiong
# @File    : deadline.py
"""请求级单调时钟截止时间与多阶段预算传播值对象。"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RequestDeadline:
    """基于 ``time.monotonic()`` 的不可变请求级截止时间值对象。"""

    started_at: float
    deadline_at: float
    budget_ms: float
    service_budget_ms: float
    clock: Callable[[], float] = time.monotonic

    @classmethod
    def from_budgets(
        cls,
        *,
        service_budget_ms: float,
        profile_budget_ms: float | None = None,
        caller_timeout_ms: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        started_at: float | None = None,
    ) -> RequestDeadline:
        """按 ``D = t0 + min(B_service, B_profile, B_caller)`` 构造请求截止时间。

        调用方可传入更短的 ``caller_timeout_ms`` 收紧截止时间，但绝不允许突破 ``service_budget_ms`` 上限。
        """
        if service_budget_ms <= 0:
            raise ValueError("service_budget_ms 必须大于 0")
        caps: list[float] = [float(service_budget_ms)]
        if profile_budget_ms is not None:
            if profile_budget_ms <= 0:
                raise ValueError("profile_budget_ms 必须大于 0")
            caps.append(float(profile_budget_ms))
        if caller_timeout_ms is not None:
            if caller_timeout_ms <= 0:
                raise ValueError("caller_timeout_ms 必须大于 0")
            caps.append(float(caller_timeout_ms))
        effective_ms = min(caps)
        t0 = float(clock()) if started_at is None else float(started_at)
        return cls(
            started_at=t0,
            deadline_at=t0 + effective_ms / 1000.0,
            budget_ms=effective_ms,
            service_budget_ms=float(service_budget_ms),
            clock=clock,
        )

    def tighten(
        self,
        *,
        service_budget_ms: float | None = None,
        profile_budget_ms: float | None = None,
        caller_timeout_ms: float | None = None,
    ) -> RequestDeadline:
        """在不突破现有截止时间的前提下叠加额外预算上限。"""
        caps: list[float] = [self.budget_ms]
        new_service_cap = self.service_budget_ms
        if service_budget_ms is not None:
            if service_budget_ms <= 0:
                raise ValueError("service_budget_ms 必须大于 0")
            caps.append(float(service_budget_ms))
            new_service_cap = min(new_service_cap, float(service_budget_ms))
        if profile_budget_ms is not None:
            if profile_budget_ms <= 0:
                raise ValueError("profile_budget_ms 必须大于 0")
            caps.append(float(profile_budget_ms))
        if caller_timeout_ms is not None:
            if caller_timeout_ms <= 0:
                raise ValueError("caller_timeout_ms 必须大于 0")
            caps.append(float(caller_timeout_ms))
        effective_ms = min(caps)
        return RequestDeadline(
            started_at=self.started_at,
            deadline_at=min(self.deadline_at, self.started_at + effective_ms / 1000.0),
            budget_ms=effective_ms,
            service_budget_ms=new_service_cap,
            clock=self.clock,
        )

    def remaining_seconds(self, reserve_ms: float = 0.0) -> float:
        """返回扣除可选尾延迟储备 ``reserve_ms`` 后剩余的可用秒数（下界为 0）。"""
        reserve_seconds = max(0.0, float(reserve_ms)) / 1000.0
        return max(0.0, self.deadline_at - float(self.clock()) - reserve_seconds)

    def is_exhausted(self, reserve_ms: float = 0.0) -> bool:
        """判断扣除可选尾延迟储备后剩余预算是否已耗尽。"""
        return self.remaining_seconds(reserve_ms=reserve_ms) <= 0.0

    def stage_timeout_seconds(
        self,
        operator_cap_ms: float | None = None,
        reserve_ms: float = 0.0,
    ) -> float:
        """计算单阶段有效超时秒数 ``min(D - t_now - R_reserve, B_operator)``。"""
        remaining = self.remaining_seconds(reserve_ms=reserve_ms)
        if remaining <= 0.0:
            return 0.0
        if operator_cap_ms is not None:
            return min(remaining, max(0.0, float(operator_cap_ms)) / 1000.0)
        return remaining


__all__ = ["RequestDeadline"]
