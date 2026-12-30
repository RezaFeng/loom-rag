# -*- coding: utf-8 -*-
"""与业务代码完全解耦的轻量文档解析评测、视觉录播、快照比对与 2D 诊断工具包。"""

from tools.parsing_eval.schema import (
    CanonicalParseOutput,
    DocumentEvalScore,
    EvalChunkItem,
    EvalHeadingNode,
    EvalLayoutBox,
    EvalTableBlock,
    GroundTruthSpec,
    SuiteEvalReport,
)

__all__ = [
    "CanonicalParseOutput",
    "DocumentEvalScore",
    "EvalChunkItem",
    "EvalHeadingNode",
    "EvalLayoutBox",
    "EvalTableBlock",
    "GroundTruthSpec",
    "SuiteEvalReport",
]
