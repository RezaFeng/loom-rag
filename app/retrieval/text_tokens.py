# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 12:15:00
# @Author  : yangyuexiong
# @File    : text_tokens.py
"""在线 Top-K 多样性重排（Cholesky DPP / MMR）与高 IDF 多跳统计共用的轻量中英双语分词与词频向量工具。"""

import math
import operator
from collections import Counter

from app.utils.sparse_encoder import _ASCII_TOKEN_PATTERN, _CJK_RUN_PATTERN, tokenize_bilingual_terms


def tokenize_text(text: str) -> list[str]:
    """对输入文本执行面向中文单字/双字组合与英文词项的轻量分词。"""
    return tokenize_bilingual_terms(text)


def compute_lexical_tf(text: str) -> dict[str, float]:
    """对在线 Top-K 候选片段现场计算 L2 归一化词频稀疏向量（仅供 DPP/MMR 多样性去重使用）。"""
    if not text:
        return {}
    counts: Counter[str] = Counter(_ASCII_TOKEN_PATTERN.findall(text.lower()))
    cjk_runs = _CJK_RUN_PATTERN.findall(text)
    if cjk_runs:
        for run, rcnt in Counter(cjk_runs).items():
            for ch in run:
                counts[ch] += rcnt
            rlen = len(run)
            if rlen == 2:
                counts[run] += rcnt
            elif rlen > 2:
                for bigram in map(operator.add, run, run[1:]):
                    counts[bigram] += rcnt
    if not counts:
        return {}
    norm = math.sqrt(sum(val * val for val in counts.values()))
    if norm <= 0.0:
        return {}
    inv_norm = 1.0 / norm
    return {token: round(val * inv_norm, 6) for token, val in counts.items()}


__all__ = [
    "compute_lexical_tf",
    "tokenize_text",
]
