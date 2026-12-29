# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 12:15:00
# @Author  : yangyuexiong
# @File    : text_tokens.py
"""在线 Top-K 多样性重排（Cholesky DPP / MMR）与高 IDF 多跳统计共用的轻量中英双语分词与词频向量工具。"""

import math

from app.utils.sparse_encoder import tokenize_bilingual_terms


def tokenize_text(text: str) -> list[str]:
    """对输入文本执行面向中文单字/双字组合与英文词项的轻量分词。"""
    return tokenize_bilingual_terms(text)


def compute_lexical_tf(text: str) -> dict[str, float]:
    """对在线 Top-K 候选片段现场计算 L2 归一化词频稀疏向量（仅供 DPP/MMR 多样性去重使用）。"""
    counts: dict[str, float] = {}
    for token in tokenize_text(text):
        counts[token] = counts.get(token, 0.0) + 1.0
    if not counts:
        return {}
    norm = math.sqrt(sum(val * val for val in counts.values()))
    if norm <= 0.0:
        return {}
    return {token: round(val / norm, 6) for token, val in counts.items()}


__all__ = [
    "compute_lexical_tf",
    "tokenize_text",
]
