# -*- coding: utf-8 -*-
"""无状态确定性中英双语稀疏编码器（NFKC 归一 + 中文单双字 + 两级 ASCII 子词 + 汉字↔数字跨界词 + 可选标题全拼）。"""

from __future__ import annotations

import re
import unicodedata
import zlib
from collections.abc import Mapping, Sequence

from pypinyin import Style, lazy_pinyin

_UNICODE_DASH_TRANS = str.maketrans({"\u2014": "-", "\u2013": "-", "\u2015": "-", "\u2212": "-"})
_ASCII_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9_./-]*[A-Za-z0-9])?")
_ASCII_PRIMARY_SPLIT_PATTERN = re.compile(r"[-/]+")
_ALPHA_DIGIT_SUBTOKEN_PATTERN = re.compile(r"[a-z]{2,}|\d{2,}")
_CJK_PREFIX_DIGIT_PATTERN = re.compile(r"[\u4e00-\u9fff]\d+(?:\.\d+)*")
_DIGIT_SUFFIX_CJK_PATTERN = re.compile(r"\d+(?:\.\d+)*[\u4e00-\u9fff]")
_PURE_ALPHA_PATTERN = re.compile(r"^[a-z]{2,48}$")
_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_PINYIN_PREFIX = "py:"
_MAX_JOINED_PINYIN_LEN = 48
_BM25_K1 = 1.2
_BM25_B = 0.75
_BM25_AVG_LEN = 600.0
_SUBTOKEN_WEIGHT = 0.55
_QUERY_CJK_UNIGRAM_WEIGHT = 0.35

# 纯语法疑问虚词（仅查询侧过滤；严禁包含任何否定词如 不/无/非/不得/严禁/禁止/未/免）
_QUERY_STOPWORDS: frozenset[str] = frozenset(
    {
        "的",
        "了",
        "吗",
        "呢",
        "啊",
        "吧",
        "呀",
        "么",
        "嘛",
        "着",
        "过",
        "是",
        "在",
        "有",
        "和",
        "与",
        "及",
        "或",
        "之",
        "于",
        "把",
        "被",
        "让",
        "给",
        "向",
        "往",
        "从",
        "对",
        "为",
        "以",
        "按",
        "就",
        "都",
        "也",
        "很",
        "太",
        "更",
        "最",
        "什么",
        "怎么",
        "怎样",
        "如何",
        "哪些",
        "哪个",
        "哪里",
        "多少",
        "是否",
        "能否",
        "可以",
        "请问",
        "一下",
        "有关",
    },
)


def _normalize_sparse_text(text: str) -> str:
    """执行 NFKC 归一并将各类 Unicode 破折号统一折叠为 ASCII ``-``。"""
    if not text:
        return ""
    return unicodedata.normalize("NFKC", text).translate(_UNICODE_DASH_TRANS)


def _derive_ascii_subtokens(token: str) -> list[str]:
    """对完整 ASCII 词项执行两级子词派生（先 ``[-/]`` 保分册号，再 ``.`` 拆长段，非下划线词项再拆字母数字交界）。"""
    derived: list[str] = []
    seen: set[str] = {token}

    def _add(candidate: str) -> None:
        if len(candidate) >= 2 and candidate not in seen:
            seen.add(candidate)
            derived.append(candidate)

    segments = [seg for seg in _ASCII_PRIMARY_SPLIT_PATTERN.split(token) if seg]
    for seg in segments:
        _add(seg)
        if "." in seg:
            for dot_part in seg.split("."):
                _add(dot_part)
        if "_" not in seg and any(ch.isalpha() for ch in seg) and any(ch.isdigit() for ch in seg):
            for ad_part in _ALPHA_DIGIT_SUBTOKEN_PATTERN.findall(seg):
                _add(ad_part)
    if len(segments) <= 1 and "_" not in token and any(ch.isalpha() for ch in token) and any(ch.isdigit() for ch in token):
        for ad_part in _ALPHA_DIGIT_SUBTOKEN_PATTERN.findall(token):
            _add(ad_part)
    return derived


def _tokenize_weighted_bilingual_terms(text: str, *, is_query: bool = False) -> list[tuple[str, float]]:
    """产出 ``(token, weight)`` 列表：完整 ASCII/双字/跨界词 ``1.0``，子词 ``0.55``，查询侧单字 ``0.35``。"""
    normalized = _normalize_sparse_text(text)
    if not normalized:
        return []
    weighted: list[tuple[str, float]] = []

    for match in _ASCII_TOKEN_PATTERN.finditer(normalized):
        tok = match.group(0).lower()
        weighted.append((tok, 1.0))
        weighted.extend((sub, _SUBTOKEN_WEIGHT) for sub in _derive_ascii_subtokens(tok))

    weighted.extend((match.group(0), 1.0) for match in _CJK_PREFIX_DIGIT_PATTERN.finditer(normalized))
    weighted.extend((match.group(0), 1.0) for match in _DIGIT_SUFFIX_CJK_PATTERN.finditer(normalized))

    unigram_weight = _QUERY_CJK_UNIGRAM_WEIGHT if is_query else 1.0
    for match in _CJK_RUN_PATTERN.finditer(normalized):
        run = match.group(0)
        for ch in run:
            if is_query and ch in _QUERY_STOPWORDS:
                continue
            weighted.append((ch, unigram_weight))
        if len(run) >= 2:
            for idx in range(len(run) - 1):
                bigram = run[idx : idx + 2]
                if is_query and bigram in _QUERY_STOPWORDS:
                    continue
                weighted.append((bigram, 1.0))
    return weighted


def tokenize_bilingual_terms(text: str) -> list[str]:
    """对输入文本执行面向中文单字/双字、汉字↔数字跨界词与 ASCII/子词的确定性分词。"""
    return [tok for tok, _w in _tokenize_weighted_bilingual_terms(text, is_query=False)]


def _strip_leading_doc_title(heading_path: str, doc_title: str) -> str:
    """从 ``heading_path`` 中剥离重复的前导 ``doc_title``，防止标题词与拼音双重累加。"""
    cleaned_heading = (heading_path or "").strip()
    cleaned_title = (doc_title or "").strip()
    if not cleaned_heading or not cleaned_title:
        return cleaned_heading
    if cleaned_heading == cleaned_title:
        return ""
    for sep in (" > ", " / ", ">", "/", " - "):
        prefix = f"{cleaned_title}{sep}"
        if cleaned_heading.startswith(prefix):
            return cleaned_heading[len(prefix) :].strip()
    if cleaned_heading.startswith(cleaned_title):
        remainder = cleaned_heading[len(cleaned_title) :].lstrip(" >/-:：")
        return remainder.strip()
    return cleaned_heading


def extract_title_pinyin_terms(doc_title: str, heading_path: str = "") -> list[str]:
    """仅对文档标题与章节路径生成带命名空间前缀的全拼词项，避免正文同音扩散。"""
    effective_heading = _strip_leading_doc_title(heading_path, doc_title)
    source = _normalize_sparse_text(f"{doc_title or ''} {effective_heading}".strip())
    if not source:
        return []
    terms: list[str] = []
    for match in _CJK_RUN_PATTERN.finditer(source):
        run = match.group(0)
        syllables = [re.sub(r"[^a-z]", "", item.lower()) for item in lazy_pinyin(run, style=Style.NORMAL, errors="ignore")]
        clean = [syl for syl in syllables if syl]
        if not clean:
            continue
        terms.extend(f"{_PINYIN_PREFIX}{syl}" for syl in clean)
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
    return terms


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
    """为切块构造带标题/路径加权与正文真实长度 BM25 饱和归一的确定性稀疏向量。"""
    weighted_counts: dict[str, float] = {}

    def _accumulate_weighted(items: Sequence[tuple[str, float]], field_weight: float) -> None:
        for tok, tok_weight in items:
            weighted_counts[tok] = weighted_counts.get(tok, 0.0) + (tok_weight * field_weight)

    def _accumulate_plain(tokens: Sequence[str], weight: float) -> None:
        for tok in tokens:
            weighted_counts[tok] = weighted_counts.get(tok, 0.0) + weight

    effective_heading = _strip_leading_doc_title(heading_path, doc_title)
    body_items = _tokenize_weighted_bilingual_terms(chunk_text, is_query=False)

    _accumulate_weighted(_tokenize_weighted_bilingual_terms(doc_title, is_query=False), 3.0)
    _accumulate_weighted(_tokenize_weighted_bilingual_terms(effective_heading, is_query=False), 2.0)
    _accumulate_weighted(body_items, 1.0)
    if enable_title_pinyin:
        _accumulate_plain(extract_title_pinyin_terms(doc_title, effective_heading), 2.0)

    if not weighted_counts:
        return {}

    # doc_len 仅统计正文真实词项数，绝不计入 doc_title / heading_path / py: 与字段乘数
    doc_len = max(float(len(body_items)), 1.0)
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
    """为在线查询与受控同义词构造查询稀疏向量（查询侧中文单字降权 ``0.35`` 并过滤纯语法疑问虚词）。"""
    token_weights: dict[str, float] = {}

    def _merge_weighted(items: Sequence[tuple[str, float]], scale: float = 1.0) -> None:
        if scale <= 0.0:
            return
        for tok, tok_weight in items:
            eff_weight = tok_weight * scale
            if eff_weight <= 0.0:
                continue
            prev = token_weights.get(tok)
            if prev is None or eff_weight > prev:
                token_weights[tok] = eff_weight

    def _merge_plain(tokens: Sequence[str], weight: float) -> None:
        if weight <= 0.0:
            return
        for tok in tokens:
            prev = token_weights.get(tok)
            if prev is None or weight > prev:
                token_weights[tok] = weight

    base_items = _tokenize_weighted_bilingual_terms(raw_query, is_query=True)
    _merge_weighted(base_items, 1.0)

    if enable_title_pinyin and raw_query:
        alpha_words = [tok for tok, tok_w in base_items if tok_w >= 1.0 and _PURE_ALPHA_PATTERN.match(tok)]
        for word in alpha_words:
            _merge_plain((f"{_PINYIN_PREFIX}{word}",), 0.65)
        if len(alpha_words) >= 2:
            for idx in range(len(alpha_words) - 1):
                pair = f"{alpha_words[idx]}{alpha_words[idx + 1]}"
                if len(pair) <= _MAX_JOINED_PINYIN_LEN:
                    _merge_plain((f"{_PINYIN_PREFIX}{pair}",), 0.65)
            joined = "".join(alpha_words)
            if len(joined) <= _MAX_JOINED_PINYIN_LEN:
                _merge_plain((f"{_PINYIN_PREFIX}{joined}",), 0.65)

    weight_map = synonym_weights or {}
    for term in expanded_terms:
        cleaned = str(term or "").strip()
        if not cleaned:
            continue
        weight = float(weight_map.get(cleaned, 0.75))
        _merge_weighted(_tokenize_weighted_bilingual_terms(cleaned, is_query=True), weight)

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
