# -*- coding: utf-8 -*-
"""在线切块证据表 ``kb_chunk_evidences`` 的 ``raw_text`` 偏移去重与无损还原工具。"""

from __future__ import annotations


def encode_evidence_raw_text(chunk_text: str, raw_text: str) -> tuple[str | None, int]:
    """将 ``raw_text`` 编码为 ``(nullable_raw_text, raw_text_offset)`` 以消除重复正文存储。

    规则：
    - ``raw_text == chunk_text`` -> ``(None, 0)``
    - ``raw_text`` 非空且为 ``chunk_text`` 后缀 -> ``(None, len(chunk_text) - len(raw_text))``
    - ``raw_text == ""`` -> ``(None, len(chunk_text))``
    - 其余无法通过后缀切片还原的差异文本 -> ``(raw_text, 0)``
    """
    c_text = str(chunk_text or "")
    r_text = str(raw_text or "")
    if r_text == c_text:
        return (None, 0)
    if r_text and c_text.endswith(r_text):
        return (None, len(c_text) - len(r_text))
    if not r_text:
        return (None, len(c_text))
    return (r_text, 0)


def resolve_evidence_raw_text(
    chunk_text: str,
    raw_text: str | None,
    raw_text_offset: int = 0,
) -> str:
    """从 ``(chunk_text, raw_text, raw_text_offset)`` 无损还原原始切块正文。"""
    if raw_text is not None:
        return str(raw_text)
    c_text = str(chunk_text or "")
    offset = max(0, min(int(raw_text_offset or 0), len(c_text)))
    return c_text[offset:]


__all__ = [
    "encode_evidence_raw_text",
    "resolve_evidence_raw_text",
]
