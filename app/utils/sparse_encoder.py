# -*- coding: utf-8 -*-
"""无状态确定性中英双语稀疏编码器（中文单双字 + ASCII/型号词项 + 可选标题全拼）。"""

from __future__ import annotations

import re
import zlib
from collections.abc import Mapping, Sequence
from functools import lru_cache

from pypinyin import Style, lazy_pinyin

_ASCII_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]*")
_PURE_ALPHA_PATTERN = re.compile(r"^[a-z]{2,48}$")
_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_NON_ALPHA_RE = re.compile(r"[^a-z]")
_PINYIN_PREFIX = "py:"
_MAX_JOINED_PINYIN_LEN = 48
_BM25_K1 = 1.2
_BM25_B = 0.75
_BM25_AVG_LEN = 500.0


def tokenize_bilingual_terms(text: str) -> list[str]:
    """对输入文本执行面向中文单字/相邻双字与小写 ASCII 字母数字型号的确定性分词。"""
    if not text:
        return []
    tokens: list[str] = []
    tokens.extend(match.group(0).lower() for match in _ASCII_TOKEN_PATTERN.finditer(text))
    for match in _CJK_RUN_PATTERN.finditer(text):
        run = match.group(0)
        tokens.extend(run)
        if len(run) >= 2:
            tokens.extend(run[idx : idx + 2] for idx in range(len(run) - 1))
    return tokens


@lru_cache(maxsize=16384)
def _extract_cjk_run_pinyin_terms(run: str) -> tuple[str, ...]:
    """对单个连续汉字片段执行带 LRU 缓存的全拼与滑动窗口切分。"""
    syllables = [_NON_ALPHA_RE.sub("", item.lower()) for item in lazy_pinyin(run, style=Style.NORMAL, errors="ignore")]
    clean = [syl for syl in syllables if syl]
    if not clean:
        return ()
    terms: list[str] = [f"{_PINYIN_PREFIX}{syl}" for syl in clean]
    if len(clean) >= 2:
        for span in (2, 3, 4):
            if len(clean) < span:
                continue
            for idx in range(len(clean) - span + 1):
                ngram = "".join(clean[idx : idx + span])
                if len(ngram) <= _MAX_JOINED_PINYIN_LEN:
                    terms.append(f"{_PINYIN_PREFIX}{ngram}")
        joined = "".join(clean)
        if len(joined) <= _MAX_JOINED_PINYIN_LEN:
            terms.append(f"{_PINYIN_PREFIX}{joined}")
        else:
            for start in range(0, len(clean), 4):
                window = "".join(clean[start : start + 6])
                if 2 <= len(window) <= _MAX_JOINED_PINYIN_LEN:
                    terms.append(f"{_PINYIN_PREFIX}{window}")
    return tuple(terms)


def extract_title_pinyin_terms(doc_title: str, heading_path: str = "") -> list[str]:
    """仅对文档标题与章节路径生成带命名空间前缀的全拼词项，避免正文同音扩散。"""
    source = f"{doc_title or ''} {heading_path or ''}".strip()
    if not source:
        return []
    terms: list[str] = []
    for match in _CJK_RUN_PATTERN.finditer(source):
        terms.extend(_extract_cjk_run_pinyin_terms(match.group(0)))
    return terms


@lru_cache(maxsize=65536)
def token_to_sparse_id(token: str) -> int:
    """将词项确定性映射为 uint32 稀疏维度索引（跨进程与跨引擎同构）。"""
    return zlib.crc32(token.encode("utf-8")) & 0xFFFFFFFF


def encode_document_sparse_terms(
    chunk_text: str,
    *,
    doc_title: str = "",
    heading_path: str = "",
    enable_title_pinyin: bool = True,
) -> dict[int, float]:
    """为切块构造带标题/路径加权与 BM25 长度饱和归一的确定性稀疏向量。"""
    weighted_counts: dict[str, float] = {}

    def _accumulate(tokens: Sequence[str], weight: float) -> None:
        for tok in tokens:
            weighted_counts[tok] = weighted_counts.get(tok, 0.0) + weight

    _accumulate(tokenize_bilingual_terms(doc_title), 3.0)
    _accumulate(tokenize_bilingual_terms(heading_path), 2.0)
    _accumulate(tokenize_bilingual_terms(chunk_text), 1.0)
    if enable_title_pinyin:
        _accumulate(extract_title_pinyin_terms(doc_title, heading_path), 2.0)

    if not weighted_counts:
        return {}

    doc_len = max(sum(weighted_counts.values()), 1.0)
    length_norm = _BM25_K1 * (1.0 - _BM25_B + _BM25_B * (doc_len / _BM25_AVG_LEN))
    sparse: dict[int, float] = {}
    for token, tf in weighted_counts.items():
        score = round(((_BM25_K1 + 1.0) * tf) / (tf + length_norm), 6)
        if score <= 0.0:
            continue
        dim_id = token_to_sparse_id(token)
        prev = sparse.get(dim_id)
        if prev is None or score > prev:
            sparse[dim_id] = score
    return sparse


def encode_query_sparse_terms(
    raw_query: str,
    *,
    expanded_terms: Sequence[str] = (),
    synonym_weights: Mapping[str, float] | None = None,
    enable_title_pinyin: bool = True,
) -> dict[int, float]:
    """为在线查询与受控同义词构造查询稀疏向量（支持标题拼音探针与衰减同义词权重）。"""
    token_weights: dict[str, float] = {}

    def _merge(tokens: Sequence[str], weight: float) -> None:
        if weight <= 0.0:
            return
        for tok in tokens:
            prev = token_weights.get(tok)
            if prev is None or weight > prev:
                token_weights[tok] = weight

    base_tokens = tokenize_bilingual_terms(raw_query)
    _merge(base_tokens, 1.0)

    if enable_title_pinyin and raw_query:
        alpha_words = [tok for tok in base_tokens if _PURE_ALPHA_PATTERN.match(tok)]
        for word in alpha_words:
            _merge((f"{_PINYIN_PREFIX}{word}",), 0.65)
        if len(alpha_words) >= 2:
            for idx in range(len(alpha_words) - 1):
                pair = f"{alpha_words[idx]}{alpha_words[idx + 1]}"
                if len(pair) <= _MAX_JOINED_PINYIN_LEN:
                    _merge((f"{_PINYIN_PREFIX}{pair}",), 0.65)
            joined = "".join(alpha_words)
            if len(joined) <= _MAX_JOINED_PINYIN_LEN:
                _merge((f"{_PINYIN_PREFIX}{joined}",), 0.65)

    weight_map = synonym_weights or {}
    for term in expanded_terms:
        cleaned = str(term or "").strip()
        if not cleaned:
            continue
        weight = float(weight_map.get(cleaned, 0.75))
        _merge(tokenize_bilingual_terms(cleaned), weight)

    sparse: dict[int, float] = {}
    for token, weight in token_weights.items():
        dim_id = token_to_sparse_id(token)
        rounded = round(weight, 6)
        prev = sparse.get(dim_id)
        if prev is None or rounded > prev:
            sparse[dim_id] = rounded
    return sparse


__all__ = [
    "encode_document_sparse_terms",
    "encode_query_sparse_terms",
    "extract_title_pinyin_terms",
    "token_to_sparse_id",
    "tokenize_bilingual_terms",
]
