# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:10:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""跨领域状态转换共享值对象、受控时钟协议、索引核验证明与结构化冲突异常。"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, TypeVar
from zoneinfo import ZoneInfo

from app.core.custom_exception import CustomException
from app.core.enums import TransitionConflictKind

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

Clock = Callable[[], datetime]
T = TypeVar("T")


def default_clock() -> datetime:
    """返回无时区信息的上海本地当前时间，供状态转换命令默认时钟使用。"""
    return datetime.now(_SHANGHAI_TZ).replace(tzinfo=None)


def normalize_clock_time(value: datetime) -> datetime:
    """将受控时钟返回的时间规范化为无时区上海本地时间，保证跨方言比较一致。"""
    if value.tzinfo is None:
        return value
    return value.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)


@dataclass(frozen=True, slots=True)
class TransitionResult[T]:
    """业务状态转换命令统一结构化结果，显式区分生效、幂等重放、过期围栏与状态冲突。"""

    applied: bool
    conflict_kind: TransitionConflictKind | None = None
    reason: str = "ok"
    error_code: str | None = None
    stage: str | None = None
    retryable: bool = False
    trace_id: str | None = None
    data: T | None = None


class TransitionConflictError(CustomException):
    """业务状态转换受拒或并发冲突异常，携带冲突分类、阶段、可重试性与追踪标识。"""

    def __init__(
        self,
        *,
        detail: str,
        conflict_kind: TransitionConflictKind = TransitionConflictKind.STATE_CONFLICT,
        status_code: int = 409,
        custom_code: int | None = None,
        error_code: str | None = None,
        stage: str | None = None,
        retryable: bool = False,
        trace_id: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """初始化结构化状态转换冲突异常。"""
        payload: dict[str, Any] = {
            "conflict_kind": conflict_kind.value,
            "error_code": error_code or str(custom_code or status_code),
            "stage": stage,
            "retryable": retryable,
            "trace_id": trace_id,
        }
        if extra:
            payload.update(extra)
        super().__init__(
            status_code=status_code,
            detail=detail,
            custom_code=custom_code if custom_code is not None else status_code,
            data=payload,
        )
        self.conflict_kind = conflict_kind
        self.error_code = payload["error_code"]
        self.stage = stage
        self.retryable = retryable
        self.trace_id = trace_id


@dataclass(frozen=True, slots=True)
class IndexVerificationProof:
    """目标索引写入与刷新可见性核验证明（驱动 verify_build_index 与发布准入）。"""

    build_uid: str
    generation: int
    chunk_count: int
    expected_chunk_count: int
    vector_dim: int | None = None
    expected_vector_dim: int | None = None
    targets_verified: bool = True
    refresh_visible: bool = True
    verified_targets: tuple[str, ...] = ("opensearch",)
    manifest_digest: str | None = None


__all__ = [
    "Clock",
    "IndexVerificationProof",
    "TransitionConflictError",
    "TransitionResult",
    "default_clock",
    "normalize_clock_time",
]
