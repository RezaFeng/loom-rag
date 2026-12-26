# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : uuid_tools.py
"""应用层 RFC 9562 UUIDv7 与确定性 UUIDv5 生成工具（全面兼容 openGauss）。"""

import secrets
import threading
import time
import uuid

_UUID7_LOCK = threading.Lock()
_LAST_TIMESTAMP_MS = 0
_LAST_SEQUENCE = 0
_MAX_SEQUENCE_12BIT = 0xFFF


def generate_uuid7() -> str:
    """生成严格单调递增的 RFC 9562 UUIDv7 标准 36 位字符串。

    位布局遵循 RFC 9562 Section 5.7：
    48 位毫秒级 UTC 时间戳 + 4 位版本位（0x7）+ 12 位同毫秒单调递增序号
    + 2 位变体位（0b10）+ 62 位密码学安全随机数。

    Returns:
        标准 36 字符小写 UUIDv7 字符串。
    """
    global _LAST_SEQUENCE, _LAST_TIMESTAMP_MS

    with _UUID7_LOCK:
        current_ms = time.time_ns() // 1_000_000
        if current_ms > _LAST_TIMESTAMP_MS:
            _LAST_TIMESTAMP_MS = current_ms
            _LAST_SEQUENCE = 0
        else:
            _LAST_SEQUENCE += 1
            if _LAST_SEQUENCE > _MAX_SEQUENCE_12BIT:
                _LAST_TIMESTAMP_MS += 1
                _LAST_SEQUENCE = 0
            current_ms = _LAST_TIMESTAMP_MS
        seq = _LAST_SEQUENCE

    rand_b = secrets.randbits(62)
    uuid_int = ((current_ms & 0xFFFFFFFFFFFF) << 80) | (0x7 << 76) | ((seq & _MAX_SEQUENCE_12BIT) << 64) | (0b10 << 62) | rand_b
    return str(uuid.UUID(int=uuid_int))


def deterministic_uuid5(namespace_tag: str, *parts: str | int) -> str:
    """基于命名空间标签与业务分段生成确定性 UUIDv5 字符串。

    适用于 chunk_uid、assertion_uid、dedup_key 等需要幂等复现的唯一标识。

    Args:
        namespace_tag: 业务命名空间标签（如 ``chunk``、``assertion``、``outbox``）。
        *parts: 参与确定性哈希计算的业务分段标识。

    Returns:
        标准 36 字符小写 UUIDv5 字符串。
    """
    payload = ":".join([namespace_tag, *(str(part) for part in parts)])
    return str(uuid.uuid5(uuid.NAMESPACE_URL, payload))


__all__ = [
    "deterministic_uuid5",
    "generate_uuid7",
]
