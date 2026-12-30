# -*- coding: utf-8 -*-
"""解析器适配器抽象协议（零业务依赖）。"""

from __future__ import annotations

from typing import Protocol

from tools.parsing_eval.cassette import IntermediateCache, VisionCassette
from tools.parsing_eval.schema import CanonicalParseOutput


class ParserAdapter(Protocol):
    """通用文档解析器适配协议，支持横向接入任意解析引擎。"""

    @property
    def name(self) -> str:
        """返回当前适配器唯一标识。"""
        ...

    async def parse_bytes(
        self,
        *,
        doc_id: str,
        filename: str,
        raw_bytes: bytes,
        vision_cassette: VisionCassette | None = None,
        ir_cache: IntermediateCache | None = None,
        hot_replay_from_ir: bool = False,
    ) -> CanonicalParseOutput:
        """解析原始文档字节并返回中立结构 ``CanonicalParseOutput``。"""
        ...
