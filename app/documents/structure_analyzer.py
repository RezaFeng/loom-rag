# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 22:00:00
# @Author  : yangyuexiong
# @File    : structure_analyzer.py
"""目录识别、多信号标题层级分类、伪标题否决与统一 DOM 结构修复纯函数模块。"""

from __future__ import annotations

import bisect
import re
import statistics
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from app.core.enums import ContentLayer
from app.pipelines.contracts import DOMNode, UnifiedDOM

_MAX_HEADING_LEVEL = 8
_WHITESPACE_RE = re.compile(r"\s+")
_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff]")
_MD_HEADING_RE = re.compile(r"^(?P<hashes>#{1,6})\s+(?P<title>\S.*?)\s*$")

_TOC_HEADER_RE = re.compile(
    r"^(?:#{1,6}\s+)?(?:(?:图\s*表|插\s*图|附\s*表)\s*)?(?:目\s*[录次]|contents|table\s+of\s+contents)\s*$",
    re.IGNORECASE,
)
_TOC_STYLE_RE = re.compile(
    r"^(?:toc\s*(?:heading|[1-9])?|目\s*[录次]\s*[1-9]?|contents\s*[1-9]?)$",
    re.IGNORECASE,
)
_EXPLICIT_HEADING_STYLE_RE = re.compile(
    r"^(?:heading\s*([1-9])|标题\s*([1-9一二三四五六七八九])|title|subtitle)$",
    re.IGNORECASE,
)
_CN_HEADING_LEVEL_TOKEN_RE = re.compile(
    r"(?:第?([一二三四五六七八九1-9])级|level\s*([1-9]))\s*(?:标题|题名|标题样式)",
    re.IGNORECASE,
)
_CN_STRUCTURAL_STYLE_RE = re.compile(
    r"(?:章|篇|部分|chapter|part)\s*(?:标题|题名|名|样式)|(?:节|section)\s*(?:标题|题名|名)|(?:条|clause)\s*(?:标题|题名)",
    re.IGNORECASE,
)
_CN_DIGIT_LEVEL_MAP: dict[str, int] = {
    "一": 1,
    "二": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
}
_LIST_STYLE_RE = re.compile(
    r"(?:list\s*(?:paragraph|bullet|number)|列表段落|项目符号|编号列表)",
    re.IGNORECASE,
)

# 目录行模式：1) 显式前导符（.../……/···/---）+ 页码；2) 制表符 + 页码；3) 结构化前缀 + >=3 空格 + 页码
_TOC_DOT_LEADER_RE = re.compile(
    r"^(?P<head>\S.*?)\s*(?:\.{3,}|…{2,}|·{3,}|。{3,}|．{3,}|-{4,}|_{4,})\s*"
    r"(?P<page>第?\s*\d{1,4}\s*页?|[IVXLCDMivxlcdm]{1,6})\s*$",
)
_TOC_TAB_LEADER_RE = re.compile(
    r"^(?P<head>\S[^\t]*?)\t+[\s\.·…。．_-]*(?P<page>第?\s*\d{1,4}\s*页?|[IVXLCDMivxlcdm]{1,6})\s*$",
)
_TOC_SPACE_LEADER_RE = re.compile(
    r"^(?P<head>\S.*?)\s{3,}(?P<page>第?\s*\d{1,4}\s*页?|[IVXLCDMivxlcdm]{1,6})\s*$",
)
_TOC_BARE_PAGE_TAIL_RE = re.compile(
    r"^(?:(?:\.{2,}|…{1,}|·{2,}|-{3,}|_{3,})\s*)?(?P<page>第?\s*\d{1,4}\s*页?|[IVXLCDMivxlcdm]{1,6})\s*$",
)
_PAGE_DIGITS_RE = re.compile(r"(\d{1,4})")

# 句末标点与冒号引导（硬否决伪标题）
_SENTENCE_END_PUNCT_RE = re.compile(r"[。；！？…;!?：:]\s*$")
_ASCII_PROSE_PERIOD_RE = re.compile(r"[a-z\u4e00-\u9fff]\.\s*$")

# 键值行模式（如“质量等级：合格”、“编制单位：XX公司”），需排除“第1章：...”与“附件1：...”
_KV_COLON_LINE_RE = re.compile(r"^(?P<key>[\u4e00-\u9fffA-Za-z0-9（）()/－_\s-]{2,18})[：:]\s*(?P<val>\S.*)$")
_STRUCTURAL_COLON_KEY_RE = re.compile(
    r"^(?:第[一二三四五六七八九十百千\d]+[篇编章节目]|附\s*[录件表图]\s*[A-Za-z\d一二三四五六七八九十]*)$",
)

# 列表项前缀（硬否决伪标题：阿拉伯数字+顿号/右括号、括号序号、带圈数字、字母列表符、项目符号）
_ENUM_LIST_MARKER_RE = re.compile(
    r"^(?:"
    r"\d{1,3}[、）)]\s*\S|"
    r"[（(]\d{1,3}[)）]\s*\S|"
    r"[①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬⑭⑮⑯⑰⑱⑲⑳]\s*\S|"
    r"[A-Za-z][)）、]\s*\S|"
    r"[a-z]\.\s+\S|"
    r"[•·▪▫◆◇➢►▸※★☆]\s*\S|"
    r"[-–—]\s+\S"
    r")",
)
_SINGLE_NUM_DOT_LIST_RE = re.compile(r"^(?P<num>[1-9]\d?)\.\s*(?P<rest>[\u4e00-\u9fffA-Za-z].*)$")

# 规范/规程条文正文句法与情态词特征（区分“5.2 高压设备巡视”与“1.1 本文件规定了...”）
_CLAUSE_SUBJECT_PREFIX_RE = re.compile(
    r"^(?:本文件|本规程|本标准|本规范|本办法|本制度|本细则|本方案|本导则|本条|本款|本章|"
    r"凡在|凡属|凡参与|所有|各级|各类|任何|严禁|禁止|不得|"
    r"作业人员|工作人员|工作负责人|工作许可人|工作票签发人|值班人员|巡视人员|操作人员|施工人员)",
)
_CLAUSE_NORMATIVE_VERB_RE = re.compile(
    r"(?:规定了|适用于|不适用于|应符合|应满足|应遵守|应采取|应执行|应具备|应保持|应立即|应先|应经|应由|"
    r"不得|严禁|禁止|必须|应当|不宜|不应|方可|才可|需经|须经|负责|遵照执行|符合下列)",
)
_WEAK_OUTLINE_PROSE_VERB_RE = re.compile(
    r"(?:采用|搭设|设置|规定|应当|不得|严禁|必须|负责|进行|确保|满足|符合|通过|根据|按照|位于|包括|属于|具有|完成)",
)

# 多族结构化标题正则（含缺失的一级数字章标题“1 范围 / 1 总则”，排除量纲单位与日期）
_UNIT_OR_DATE_PREFIX_RE = re.compile(
    r"^(?:kV|V|mV|kA|A|mA|MW|kW|W|MVA|kVA|Hz|MHz|GHz|mm|cm|dm|m|km|㎡|m2|m3|"
    r"kg|g|mg|t|MPa|kPa|Pa|kN|N|TB|GB|MB|KB|ms|s|min|h|d|"
    r"%|℃|Ω|kΩ|MΩ|"
    r"年|月|日|时|分|秒|人|名|位|台|套|处|项|个|条|页|张|份|次|倍|级|类|号|层|跨|米|吨|千伏|兆瓦)\b",
    re.IGNORECASE,
)
_CN_PART_RE = re.compile(
    r"^(?P<prefix>第\s*[一二三四五六七八九十百千\d]+\s*(?:部分|[篇编]))(?:(?:[\s：:、]+|(?=[\u4e00-\u9fffA-Za-z《（(“]))(?P<rest>\S.*))?$",
)
_CN_CHAPTER_RE = re.compile(
    r"^(?P<prefix>第\s*[一二三四五六七八九十百千\d]+\s*章)(?:(?:[\s：:、]+|(?=[\u4e00-\u9fffA-Za-z《（(“]))(?P<rest>\S.*))?$",
)
_APPENDIX_RE = re.compile(
    r"^(?P<prefix>附\s*[录件]\s*[A-Za-z\d一二三四五六七八九十]+)(?:[\s：:、.（(]+(?P<rest>\S.*))?$",
    re.IGNORECASE,
)
_FRONT_BACK_MATTER_RE = re.compile(r"^(?:前\s*言|引\s*言|编\s*制\s*说\s*明|参\s*考\s*文\s*献|索\s*引|致\s*谢)$")
_CN_SECTION_RE = re.compile(
    r"^(?P<prefix>第\s*[一二三四五六七八九十百千\d]+\s*节)(?:(?:[\s：:、]+|(?=[\u4e00-\u9fffA-Za-z《（(“]))(?P<rest>\S.*))?$",
)
_CN_CLAUSE_RE = re.compile(
    r"^(?P<prefix>第\s*[\d.一二三四五六七八九十百千]+\s*条)(?:(?:[\s：:、]+|(?=[\u4e00-\u9fffA-Za-z《（(“]))(?P<rest>\S.*))?$",
)
_CN_ENUM_L1_RE = re.compile(r"^(?P<prefix>[一二三四五六七八九十百]+)、\s*(?P<rest>\S.*)$")
_CN_ENUM_L2_RE = re.compile(r"^[（(](?P<prefix>[一二三四五六七八九十百]+)[)）]\s*(?P<rest>\S.*)$")
_NUM_HEADING_RE = re.compile(r"^(?P<num>[1-9]\d?(?:\.\d{1,3}){0,7})(?:(?:\s+|(?=[A-Za-z\u4e00-\u9fff《（(“]))(?P<rest>\S.*))$")
_BARE_MULTI_DOT_NUM_RE = re.compile(r"^[1-9]\d?(?:\.\d{1,3}){2,7}$")
_CLAUSE_NO_EXTRACT_RE = re.compile(
    r"^(?P<num>[1-9]\d?(?:\.\d{1,3}){1,7}|第\s*[\d.一二三四五六七八九十百千]+\s*条)(?:\s+|(?=[\u4e00-\u9fff]))\S",
)

# 断行标题合并辅助特征
_DANGLING_HEADING_END_RE = re.compile(r"(?:以及|关于|对于|按照|根据|及其|[及与和或的之对于在按并])$")
_OPEN_TO_CLOSE_BRACKETS: tuple[tuple[str, str], ...] = (
    ("（", "）"),
    ("(", ")"),
    ("《", "》"),
    ("“", "”"),
    ("【", "】"),
    ("[", "]"),
)
_STANDALONE_SHORT_ANSWERS: frozenset[str] = frozenset(
    {
        "无",
        "略",
        "空",
        "否",
        "是",
        "有",
        "同上",
        "合格",
        "不合格",
        "待定",
        "暂无",
        "不适用",
        "见下表",
        "见下图",
        "详见附表",
        "详见附图",
    },
)
_SHORT_NOTE_PREFIX_RE = re.compile(r"^(?:注[：:\d]|说明[：:]|备注[：:]|详见|见表|见图|如表|如图|表\s*\d|图\s*\d)")


@dataclass(frozen=True)
class OutlineEntry:
    """解析规范化后的单条目录（TOC / 书签大纲）记录。"""

    num_prefix: str
    clean_title: str
    norm_key: str
    inferred_level: int
    target_page_no: int | None = None


def _visible_char_len(text: str) -> int:
    """返回去除全部空白字符后的可见字符数。"""
    return len(_WHITESPACE_RE.sub("", text))


def _cjk_char_len(text: str) -> int:
    """返回字符串中包含的中文汉字数量。"""
    return len(_CJK_CHAR_RE.findall(text))


def _collapse_spaces(text: str) -> str:
    """折叠连续空白字符为单个半角空格并去除首尾空白。"""
    return _WHITESPACE_RE.sub(" ", text).strip()


def _build_norm_key(text: str) -> str:
    """构造对空格、全半角标点与中文数字章号鲁棒的标题匹配归一化键。"""
    cleaned = text.strip().lower()
    if not cleaned:
        return ""
    replacements = (
        ("（", "("),
        ("）", ")"),
        ("【", "["),
        ("】", "]"),
        ("．", "."),
        ("：", ""),
        (":", ""),
        ("、", ""),
        ("·", ""),
        ("“", ""),
        ("”", ""),
        ('"', ""),
        ("'", ""),
    )
    for src, dst in replacements:
        cleaned = cleaned.replace(src, dst)
    cleaned = _WHITESPACE_RE.sub("", cleaned)
    return cleaned


def _has_unclosed_bracket_paired_in_tail(head: str, tail: str) -> bool:
    """检查前段是否存在未闭合左括号且恰好在紧随短尾段中闭合。"""
    return any(head.count(open_ch) > head.count(close_ch) and close_ch in tail for open_ch, close_ch in _OPEN_TO_CLOSE_BRACKETS)


def _ends_with_sentence_punctuation(text: str) -> bool:
    """判断文本是否以句号、分号、叹号、问号、省略号或冒号等正文句末标点结尾。"""
    stripped = text.strip()
    if not stripped:
        return False
    if _SENTENCE_END_PUNCT_RE.search(stripped):
        return True
    return bool(_ASCII_PROSE_PERIOD_RE.search(stripped))


def _is_kv_colon_line(text: str) -> bool:
    """判断文本是否为形如``质量等级：合格``的键值属性行（排除``第1章：...``等结构前缀）。"""
    stripped = text.strip()
    match = _KV_COLON_LINE_RE.match(stripped)
    if match is None:
        return False
    key = _WHITESPACE_RE.sub("", match.group("key"))
    return not bool(_STRUCTURAL_COLON_KEY_RE.match(key))


def _is_normative_clause_sentence(rest: str, *, allow_short_modal: bool = False) -> bool:
    """判断去除编号后的剩余文本是否为标准/规程条文正文整句而非章节短标题。"""
    cleaned = _collapse_spaces(rest)
    if not cleaned:
        return False
    if _ends_with_sentence_punctuation(cleaned):
        return True
    vis_len = _visible_char_len(cleaned)
    cjk_len = _cjk_char_len(cleaned)
    comma_count = cleaned.count("，") + cleaned.count(",")
    if cjk_len > 28 or vis_len > 64:
        return True
    if comma_count >= 2 or (comma_count >= 1 and cjk_len > 16):
        return True
    if _CLAUSE_SUBJECT_PREFIX_RE.search(cleaned) and (cjk_len > 8 or comma_count >= 1 or bool(_CLAUSE_NORMATIVE_VERB_RE.search(cleaned))):
        return True
    min_verb_len = 8 if allow_short_modal else 13
    return bool(_CLAUSE_NORMATIVE_VERB_RE.search(cleaned) and (cjk_len >= min_verb_len or comma_count >= 1))


def extract_clause_number(text: str) -> str | None:
    """从编号条文段落头部提取规范条款编号（如 ``1.1``、``5.2.1``、``第十条``）。"""
    stripped = _collapse_spaces(text)
    match = _CLAUSE_NO_EXTRACT_RE.match(stripped)
    if match is None:
        return None
    return _WHITESPACE_RE.sub("", match.group("num"))


def _infer_prefix_and_level(head: str) -> tuple[str, int, str]:
    """从标题文本提取 ``(num_prefix, default_level, signal_family)``。"""
    collapsed = _collapse_spaces(head)
    if not collapsed:
        return "", 1, ""

    m_part = _CN_PART_RE.match(collapsed)
    if m_part is not None:
        return _WHITESPACE_RE.sub("", m_part.group("prefix")), 1, "cn_part"

    m_chap = _CN_CHAPTER_RE.match(collapsed)
    if m_chap is not None:
        return _WHITESPACE_RE.sub("", m_chap.group("prefix")), 1, "cn_chapter"

    m_app = _APPENDIX_RE.match(collapsed)
    if m_app is not None:
        return _WHITESPACE_RE.sub("", m_app.group("prefix")), 1, "appendix"

    if _FRONT_BACK_MATTER_RE.match(collapsed):
        return "", 1, "front_back_matter"

    m_sec = _CN_SECTION_RE.match(collapsed)
    if m_sec is not None:
        return _WHITESPACE_RE.sub("", m_sec.group("prefix")), 2, "cn_section"

    m_enum1 = _CN_ENUM_L1_RE.match(collapsed)
    if m_enum1 is not None:
        return m_enum1.group("prefix"), 1, "cn_enum_l1"

    m_enum2 = _CN_ENUM_L2_RE.match(collapsed)
    if m_enum2 is not None:
        return f"({m_enum2.group('prefix')})", 2, "cn_enum_l2"

    m_clause = _CN_CLAUSE_RE.match(collapsed)
    if m_clause is not None:
        return _WHITESPACE_RE.sub("", m_clause.group("prefix")), 3, "cn_clause"

    m_num = _NUM_HEADING_RE.match(collapsed)
    if m_num is not None:
        num_str = m_num.group("num")
        rest_str = m_num.group("rest").strip()
        dots = num_str.count(".")
        if dots == 0:
            if rest_str.startswith((".", "、", "）", ")", "-", "—", "~", "～", ":")):
                return "", 1, ""
            if _UNIT_OR_DATE_PREFIX_RE.match(rest_str):
                return "", 1, ""
            return num_str, 1, "num_l1"
        level = min(dots + 1, _MAX_HEADING_LEVEL)
        family = f"num_l{level}"
        return num_str, level, family

    return "", 1, ""


def is_toc_header(text: str) -> bool:
    """判断单行文本是否为目录标题行（如 ``目 录``、``目次``、``Contents``）。"""
    stripped = text.strip()
    if not stripped or len(stripped) > 32:
        return False
    return bool(_TOC_HEADER_RE.match(stripped))


def parse_toc_entry(text: str) -> OutlineEntry | None:
    """解析单行目录条目为 ``OutlineEntry``；非目录行返回 ``None``。

    Args:
        text: 候选单行文本（可能包含前导点线、制表符及尾部页码）。

    Returns:
        成功识别时返回 ``OutlineEntry``，否则返回 ``None``。
    """
    if not text or "\n" in text.strip():
        return None
    raw = text.strip()
    if is_toc_header(raw):
        return None

    match = _TOC_DOT_LEADER_RE.match(raw)
    matched_by = "dot"
    if match is None:
        match = _TOC_TAB_LEADER_RE.match(raw)
        matched_by = "tab"
    if match is None:
        match = _TOC_SPACE_LEADER_RE.match(raw)
        matched_by = "space"
    if match is None:
        return None

    head = _collapse_spaces(match.group("head").rstrip(".…·。．-_ \t"))
    page_raw = match.group("page").strip()
    if not head or _visible_char_len(head) > 68:
        return None
    if _ends_with_sentence_punctuation(head):
        return None
    if head.isdigit():
        return None

    num_prefix, inferred_level, family = _infer_prefix_and_level(head)
    if matched_by == "space" and not family:
        return None
    if matched_by == "tab" and not family and _cjk_char_len(head) > 24:
        return None

    norm_key = _build_norm_key(head)
    if not norm_key:
        return None

    page_digits = _PAGE_DIGITS_RE.search(page_raw)
    target_page_no = int(page_digits.group(1)) if page_digits is not None else None
    return OutlineEntry(
        num_prefix=num_prefix,
        clean_title=head,
        norm_key=norm_key,
        inferred_level=max(1, min(_MAX_HEADING_LEVEL, inferred_level)),
        target_page_no=target_page_no,
    )


def is_toc_line(text: str) -> bool:
    """判断单行文本是否为携带前导点线/制表符与页码的目录条目行。"""
    return parse_toc_entry(text) is not None


def _parse_explicit_style_level(style_name: str, raw_level: int) -> int | None:
    """从显式标题样式名称（如 ``Heading 1``、``标题 2``、``Title``）解析标题级别。"""
    cleaned = _collapse_spaces(style_name)
    if not cleaned:
        return None
    match = _EXPLICIT_HEADING_STYLE_RE.match(cleaned)
    if match is not None:
        lvl_str = match.group(1) or match.group(2)
        if lvl_str:
            if lvl_str.isdigit():
                return max(1, min(_MAX_HEADING_LEVEL, int(lvl_str)))
            mapped = _CN_DIGIT_LEVEL_MAP.get(lvl_str)
            if mapped is not None:
                return max(1, min(_MAX_HEADING_LEVEL, mapped))
        if cleaned.lower() == "title":
            return 1
        if cleaned.lower() == "subtitle":
            return 2
        return max(1, min(_MAX_HEADING_LEVEL, raw_level)) if raw_level > 0 else 1

    level_token_match = _CN_HEADING_LEVEL_TOKEN_RE.search(cleaned)
    if level_token_match is not None:
        token = level_token_match.group(1) or level_token_match.group(2) or ""
        lvl = int(token) if token.isdigit() else _CN_DIGIT_LEVEL_MAP.get(token, 1)
        return max(1, min(_MAX_HEADING_LEVEL, lvl))

    structural_match = _CN_STRUCTURAL_STYLE_RE.search(cleaned)
    if structural_match is not None:
        matched_name = structural_match.group(0).lower()
        if "节" in matched_name or "section" in matched_name:
            return 2
        if "条" in matched_name or "clause" in matched_name:
            return 3
        return 1
    return None


def is_pseudo_heading(
    title: str,
    *,
    heading_source: str = "",
    style_name: str = "",
) -> bool:
    """判断已标记为标题的文本是否属于伪标题（目录行、完整句、键值行、列表项或条文正文）。

    Args:
        title: 候选标题文本。
        heading_source: 标题来源提示（``explicit_style``、``outline_lvl``、``list_item`` 等）。
        style_name: 可选原始段落样式名（如 ``Heading 1``、``TOC 1``、``Normal``）。

    Returns:
        若应被否决并降级为普通段落/目录则返回 ``True``，合法标题返回 ``False``。
    """
    stripped = title.strip()
    if not stripped or "\n" in stripped:
        return True

    source_lower = heading_source.strip().lower()
    style_clean = style_name.strip()

    # 1. 目录标题、目录样式或目录条目行一律否决（应归入 TOC/FURNITURE 而非正文章节树）
    if source_lower == "toc" or (style_clean and _TOC_STYLE_RE.match(style_clean)):
        return True
    if is_toc_header(stripped) or is_toc_line(stripped):
        return True

    # 2. 列表样式或显式列表项前缀（如 “2、测量人员施测前...”、“(1)...”、“a)...”）硬否决
    if source_lower == "list_item" or (style_clean and _LIST_STYLE_RE.search(style_clean)):
        return True
    if _ENUM_LIST_MARKER_RE.match(stripped):
        return True

    # 3. 句末标点或冒号引导行（如 “...搭设。”、“质量等级：合格。”、“...防止反送电：”）硬否决
    if _ends_with_sentence_punctuation(stripped):
        return True

    # 4. 键值属性行（如 “质量等级：合格”）硬否决
    if _is_kv_colon_line(stripped):
        return True

    # 5. 单级数字加点（“2. 测量人员...”）且带逗号、超长或含规范谓词时判为列表项而非章节标题
    single_dot = _SINGLE_NUM_DOT_LIST_RE.match(stripped)
    if single_dot is not None:
        dot_rest = single_dot.group("rest")
        if _cjk_char_len(dot_rest) > 18 or "，" in dot_rest or _is_normative_clause_sentence(dot_rest, allow_short_modal=True):
            return True

    is_explicit_style = source_lower == "explicit_style" or (_parse_explicit_style_level(style_clean, 0) is not None)
    vis_len = _visible_char_len(stripped)
    cjk_len = _cjk_char_len(stripped)
    comma_count = stripped.count("，") + stripped.count(",")

    # 6. 长度与分句逗号密度守卫
    if is_explicit_style:
        if cjk_len > 55 or vis_len > 120 or comma_count >= 2:
            return True
    else:
        if cjk_len > 36 or vis_len > 85:
            return True
        if comma_count >= 2 or (comma_count >= 1 and cjk_len > 20):
            return True

    # 7. 结构编号前缀与条文正文区分（拦截 “1.1 本文件规定了公司35kV及以上...” 等条文整句）
    _, _, family = _infer_prefix_and_level(stripped)
    m_num = _NUM_HEADING_RE.match(_collapse_spaces(stripped))
    if m_num is not None:
        rest_text = m_num.group("rest")
        if family == "" or _is_normative_clause_sentence(rest_text, allow_short_modal=not is_explicit_style):
            return True

    m_clause = _CN_CLAUSE_RE.match(_collapse_spaces(stripped))
    if m_clause is not None:
        clause_rest = (m_clause.group("rest") or "").strip()
        if clause_rest and _is_normative_clause_sentence(clause_rest, allow_short_modal=True):
            return True

    # 8. 仅靠弱 w:outlineLvl（无显式 Heading 样式且无章节编号前缀）标记的正文短句守卫
    if source_lower == "outline_lvl" and not is_explicit_style and not family:
        if cjk_len > 20 or vis_len > 48 or comma_count >= 1:
            return True
        if _WEAK_OUTLINE_PROSE_VERB_RE.search(stripped) and cjk_len > 10:
            return True

    return False


def detect_heading_multisignal(
    text: str,
    *,
    style_name: str = "",
    heading_source: str = "",
    raw_level: int = 0,
) -> tuple[int, str, str] | None:
    """融合样式、大纲级别与多族中英文章节正则识别真实标题，执行硬伪标题否决。

    Args:
        text: 单段或单行候选文本。
        style_name: 可选 OOXML / HTML 段落样式名称。
        heading_source: 可选标题信号来源（``explicit_style``、``outline_lvl``、``list_item`` 等）。
        raw_level: 上游解码器给出的原始级别（``0`` 表示未指定）。

    Returns:
        命中合法结构标题时返回 ``(level, clean_title, signal_family)``，否则返回 ``None``。
    """
    stripped = text.strip()
    if not stripped or "\n" in stripped:
        return None

    md_match = _MD_HEADING_RE.match(stripped)
    if md_match is not None:
        md_level = len(md_match.group("hashes"))
        md_title = _collapse_spaces(md_match.group("title"))
        if not is_pseudo_heading(md_title, heading_source="explicit_style", style_name=style_name):
            return md_level, md_title, "markdown"
        return None

    collapsed = _collapse_spaces(stripped)
    if is_pseudo_heading(collapsed, heading_source=heading_source, style_name=style_name):
        return None

    explicit_lvl = _parse_explicit_style_level(style_name, raw_level)
    _, prefix_level, family = _infer_prefix_and_level(collapsed)
    source_lower = heading_source.strip().lower()

    if family:
        if explicit_lvl is not None:
            resolved_lvl = prefix_level if family.startswith("num_l") else explicit_lvl
            return max(1, min(_MAX_HEADING_LEVEL, resolved_lvl)), collapsed, family
        if family in ("cn_clause", "cn_enum_l1", "cn_enum_l2") and _cjk_char_len(collapsed) > 26:
            return None
        resolved_lvl = prefix_level
        if raw_level > 0 and source_lower in ("explicit_style", "native_heading") and not family.startswith("num_l"):
            resolved_lvl = max(1, min(_MAX_HEADING_LEVEL, raw_level))
        return max(1, min(_MAX_HEADING_LEVEL, resolved_lvl)), collapsed, family

    if explicit_lvl is not None or source_lower == "explicit_style":
        lvl = explicit_lvl if explicit_lvl is not None else (max(1, min(_MAX_HEADING_LEVEL, raw_level)) if raw_level > 0 else 1)
        return lvl, collapsed, "explicit_style"

    if source_lower in ("outline_lvl", "native_heading") and raw_level > 0:
        return max(1, min(_MAX_HEADING_LEVEL, raw_level)), collapsed, "outline_lvl"

    return None


def _get_node_meta_str(node: DOMNode, key: str) -> str:
    """安全读取 ``DOMNode.meta`` 字典中的字符串属性（兼容未扩展 ``meta`` 字段的旧节点）。"""
    raw_meta = getattr(node, "meta", None)
    if isinstance(raw_meta, dict):
        val = raw_meta.get(key)
        if isinstance(val, str):
            return val
    return ""


def _set_node_meta_value(node: DOMNode, key: str, value: Any) -> None:
    """在 ``DOMNode`` 具备 ``meta`` 字典属性时写入元数据键值。"""
    raw_meta = getattr(node, "meta", None)
    if isinstance(raw_meta, dict):
        raw_meta[key] = value


def _merge_two_bboxes(box_a: Sequence[int], box_b: Sequence[int]) -> list[int]:
    """合并两个归一化 ``[0, 1000]`` 边界框（忽略整页回退框 ``[0, 0, 1000, 1000]``）。"""
    full_page = [0, 0, 1000, 1000]
    a_valid = len(box_a) == 4 and list(box_a) != full_page
    b_valid = len(box_b) == 4 and list(box_b) != full_page
    if a_valid and b_valid:
        return [
            min(int(box_a[0]), int(box_b[0])),
            min(int(box_a[1]), int(box_b[1])),
            max(int(box_a[2]), int(box_b[2])),
            max(int(box_a[3]), int(box_b[3])),
        ]
    if a_valid:
        return [int(v) for v in box_a]
    if b_valid:
        return [int(v) for v in box_b]
    return full_page


def _node_display_text(node: DOMNode) -> str:
    """获取节点用于结构判定的主显示文本（标题节点优先取 ``title``，其余取 ``text``）。"""
    if node.kind == "heading":
        return (node.title or node.text).strip()
    return (node.text or node.title).strip()


def _demote_heading_node_to_paragraph(node: DOMNode) -> None:
    """将伪标题或叶子条文标题原地转换为正文段落节点并补充可选 ``clause_no`` 元数据。"""
    title_part = node.title.strip()
    text_part = node.text.strip()
    combined = f"{title_part}\n{text_part}" if title_part and text_part and text_part != title_part else (text_part or title_part)
    node.kind = "paragraph"
    node.title = ""
    node.text = combined
    clause_no = extract_clause_number(combined)
    if clause_no:
        _set_node_meta_value(node, "clause_no", clause_no)


def _demote_node_to_toc(node: DOMNode) -> None:
    """将目录标题或目录行节点原地降级为 ``kind='toc'`` 且归入 ``ContentLayer.FURNITURE`` 层。"""
    display = _node_display_text(node)
    is_hdr = is_toc_header(display)
    node.kind = "toc"
    node.layer = ContentLayer.FURNITURE
    node.title = display if is_hdr else "目录条目"
    node.text = display
    node.level = 1


def _collect_outline_entries_from_dom_meta(dom: UnifiedDOM) -> list[OutlineEntry]:
    """从 ``UnifiedDOM.outline``（PDF 书签或容器原生目录）提取预置大纲记录。"""
    raw_outline = getattr(dom, "outline", None)
    if not isinstance(raw_outline, list):
        return []
    entries: list[OutlineEntry] = []
    for item in raw_outline:
        if isinstance(item, OutlineEntry):
            entries.append(item)
            continue
        if not isinstance(item, dict):
            continue
        raw_title = str(item.get("clean_title") or item.get("title") or "").strip()
        if not raw_title or is_toc_header(raw_title):
            continue
        parsed = parse_toc_entry(raw_title)
        if parsed is not None:
            entries.append(parsed)
            continue
        clean = _collapse_spaces(raw_title)
        norm_key = _build_norm_key(clean)
        if not norm_key:
            continue
        num_prefix, prefix_lvl, family = _infer_prefix_and_level(clean)
        raw_lvl = item.get("inferred_level") or item.get("level")
        level = int(raw_lvl) if isinstance(raw_lvl, int) and 1 <= raw_lvl <= _MAX_HEADING_LEVEL else (prefix_lvl if family else 1)
        raw_page = item.get("target_page_no") if item.get("target_page_no") is not None else item.get("page_no")
        page_no = int(raw_page) if isinstance(raw_page, int) and raw_page > 0 else None
        entries.append(
            OutlineEntry(
                num_prefix=num_prefix,
                clean_title=clean,
                norm_key=norm_key,
                inferred_level=max(1, min(_MAX_HEADING_LEVEL, level)),
                target_page_no=page_no,
            ),
        )
    return entries


def _detect_and_demote_toc_zones(
    stream_nodes: list[DOMNode],
) -> tuple[int, list[OutlineEntry]]:
    """在前置版面扫描并降级连续目录区（TOC Header + 目录条目块），同时提取结构化目录表。"""
    total = len(stream_nodes)
    if total == 0:
        return 0, []

    max_page = max((node.page_no for node in stream_nodes), default=1)
    front_page_limit = max(15, int(max_page * 0.2) + 2)
    scan_limit = min(total, max(160, int(total * 0.35)))

    demoted_count = 0
    extracted_entries: list[OutlineEntry] = []
    in_toc_zone = False
    non_toc_streak = 0
    first_entry_norm_key = ""

    idx = 0
    while idx < total:
        node = stream_nodes[idx]
        if node.kind == "toc":
            for line in node.text.splitlines():
                entry = parse_toc_entry(line)
                if entry is not None:
                    if not first_entry_norm_key:
                        first_entry_norm_key = entry.norm_key
                    extracted_entries.append(entry)
            if node.layer != ContentLayer.FURNITURE:
                _demote_node_to_toc(node)
                demoted_count += 1
            idx += 1
            continue

        if node.layer != ContentLayer.BODY or node.kind not in ("paragraph", "heading"):
            if in_toc_zone:
                non_toc_streak += 1
                if non_toc_streak >= 2:
                    in_toc_zone = False
            idx += 1
            continue

        in_front_region = idx < scan_limit or node.page_no <= front_page_limit
        display = _node_display_text(node)
        lines = [ln.strip() for ln in display.splitlines() if ln.strip()]
        if not lines:
            idx += 1
            continue

        # 1. 单节点多行混合（如 “目 录\n第1章...\t1\n1.1...\t2”）
        toc_line_entries = [parse_toc_entry(ln) for ln in lines]
        valid_line_entries = [item for item in toc_line_entries if item is not None]
        has_hdr_line = is_toc_header(lines[0])

        if len(lines) >= 2 and (
            (has_hdr_line and len(valid_line_entries) >= 1) or (len(valid_line_entries) >= 2 and len(valid_line_entries) >= int(len(lines) * 0.6))
        ):
            for item in valid_line_entries:
                if not first_entry_norm_key:
                    first_entry_norm_key = item.norm_key
                extracted_entries.append(item)
            _demote_node_to_toc(node)
            demoted_count += 1
            in_toc_zone = True
            non_toc_streak = 0
            idx += 1
            continue

        # 2. 独立 “目 录 / 目次 / Contents” 标题节点
        if len(lines) == 1 and has_hdr_line and in_front_region:
            _demote_node_to_toc(node)
            demoted_count += 1
            in_toc_zone = True
            non_toc_streak = 0
            idx += 1
            continue

        # 3. 单行显式目录条目（含前导点线或制表符页码）
        single_entry = valid_line_entries[0] if len(lines) == 1 and len(valid_line_entries) == 1 else None
        if single_entry is not None and (in_toc_zone or in_front_region):
            if not in_toc_zone:
                # 非显式目录区内要求周围窗口至少再出现 1 条目录行，防止孤立巧合误判
                nearby_hits = 0
                for look_idx in range(max(0, idx - 2), min(total, idx + 4)):
                    if look_idx == idx:
                        continue
                    look_node = stream_nodes[look_idx]
                    if look_node.layer == ContentLayer.BODY and look_node.kind in ("paragraph", "heading"):
                        look_text = _node_display_text(look_node)
                        if is_toc_header(look_text) or any(is_toc_line(ln) for ln in look_text.splitlines()):
                            nearby_hits += 1
                if nearby_hits >= 1:
                    in_toc_zone = True
                    non_toc_streak = 0

            if in_toc_zone:
                if not first_entry_norm_key:
                    first_entry_norm_key = single_entry.norm_key
                extracted_entries.append(single_entry)
                _demote_node_to_toc(node)
                demoted_count += 1
                non_toc_streak = 0
                idx += 1
                continue

        # 4. 目录区内被拆成两块的条目（Block[idx] 为章节标题，Block[idx+1] 为 “...... 12” 或纯页码）
        if in_toc_zone and len(lines) == 1 and idx + 1 < total:
            next_node = stream_nodes[idx + 1]
            if next_node.layer == ContentLayer.BODY and next_node.kind == "paragraph" and next_node.page_no == node.page_no:
                next_disp = _node_display_text(next_node)
                tail_match = _TOC_BARE_PAGE_TAIL_RE.match(next_disp)
                num_prefix, inf_lvl, fam = _infer_prefix_and_level(lines[0])
                if tail_match is not None and (fam or _cjk_char_len(lines[0]) <= 24) and not _ends_with_sentence_punctuation(lines[0]):
                    combined_line = f"{lines[0]}\t{tail_match.group('page')}"
                    page_digits_m = _PAGE_DIGITS_RE.search(tail_match.group("page"))
                    paired_entry = parse_toc_entry(combined_line) or OutlineEntry(
                        num_prefix=num_prefix,
                        clean_title=_collapse_spaces(lines[0]),
                        norm_key=_build_norm_key(lines[0]),
                        inferred_level=inf_lvl,
                        target_page_no=int(page_digits_m.group(1)) if page_digits_m is not None else None,
                    )
                    if not first_entry_norm_key:
                        first_entry_norm_key = paired_entry.norm_key
                    extracted_entries.append(paired_entry)
                    node.text = f"{lines[0]} {next_disp}"
                    _demote_node_to_toc(node)
                    _demote_node_to_toc(next_node)
                    demoted_count += 2
                    non_toc_streak = 0
                    idx += 2
                    continue

        # 5. 检查目录区退出条件：遇到正文第一章标题重现（无尾部页码）或连续 2 个正文段落
        if in_toc_zone:
            cand_norm = _build_norm_key(lines[0])
            if first_entry_norm_key and len(extracted_entries) >= 2 and cand_norm == first_entry_norm_key:
                in_toc_zone = False
            else:
                non_toc_streak += 1
                if non_toc_streak >= 2:
                    in_toc_zone = False

        idx += 1

    return demoted_count, extracted_entries


def _should_merge_broken_heading_tail(
    head_text: str,
    tail_text: str,
    toc_norm_keys: set[str],
) -> bool:
    """判定同一页紧邻标题后的短段落是否为被切碎的标题尾段（如 ``1.1 工程基本情`` + ``况``）。"""
    head = head_text.strip()
    tail = tail_text.strip()
    if not head or not tail or "\n" in tail:
        return False
    if _ends_with_sentence_punctuation(head) or _ends_with_sentence_punctuation(tail):
        return False
    if tail in _STANDALONE_SHORT_ANSWERS or _SHORT_NOTE_PREFIX_RE.match(tail):
        return False
    if is_toc_header(tail) or is_toc_line(tail) or _is_kv_colon_line(tail) or _ENUM_LIST_MARKER_RE.match(tail):
        return False

    _, _, tail_family = _infer_prefix_and_level(tail)
    if tail_family:
        return False

    tail_vis = _visible_char_len(tail)
    if tail_vis == 0 or tail_vis > 12 or _visible_char_len(head) + tail_vis > 42:
        return False

    head_norm = _build_norm_key(head)
    merged_norm = _build_norm_key(f"{head}{tail}")

    # 1. 目录表精确命中合并后完整标题（零误判黄金判据）
    if toc_norm_keys and merged_norm in toc_norm_keys and head_norm not in toc_norm_keys:
        return True
    if toc_norm_keys and head_norm in toc_norm_keys:
        return False

    # 2. 单汉字孤儿碎块（如 “1.1 工程基本情” + “况”），已排除 “无/略/是/否/有/空”
    if tail_vis == 1 and _cjk_char_len(tail) == 1:
        return True

    # 3. 未闭合括号在尾段闭合，或前段以悬挂连词/介词（“及/与/和/或/的/关于”）结尾
    if _has_unclosed_bracket_paired_in_tail(head, tail):
        return True
    return bool(_DANGLING_HEADING_END_RE.search(head) and tail_vis <= 10 and "，" not in tail)


def _merge_broken_headings_in_stream(
    stream_nodes: list[DOMNode],
    toc_norm_keys: set[str],
) -> tuple[list[DOMNode], int]:
    """在扁平正文节点流中合并同页被拆断的标题节点或标题前缀段落。"""
    if len(stream_nodes) < 2:
        return stream_nodes, 0

    merged_list: list[DOMNode] = []
    merged_count = 0
    idx = 0
    total = len(stream_nodes)

    while idx < total:
        curr = stream_nodes[idx]
        if idx + 1 < total and curr.layer == ContentLayer.BODY and curr.kind in ("heading", "paragraph"):
            nxt = stream_nodes[idx + 1]
            if nxt.layer == ContentLayer.BODY and nxt.kind == "paragraph" and nxt.page_no == curr.page_no:
                curr_text = _node_display_text(curr)
                nxt_text = _node_display_text(nxt)
                if (
                    _BARE_MULTI_DOT_NUM_RE.match(curr_text)
                    and "\n" not in nxt_text
                    and 1 <= _visible_char_len(nxt_text) <= 34
                    and not _ends_with_sentence_punctuation(nxt_text)
                    and not is_toc_header(nxt_text)
                    and not is_toc_line(nxt_text)
                    and not _is_kv_colon_line(nxt_text)
                    and not _ENUM_LIST_MARKER_RE.match(nxt_text)
                    and not _BARE_MULTI_DOT_NUM_RE.match(nxt_text)
                    and not _infer_prefix_and_level(nxt_text)[2]
                ):
                    joined_num_title = _collapse_spaces(f"{curr_text} {nxt_text}")
                    detected_num = detect_heading_multisignal(
                        joined_num_title,
                        style_name=curr.style_name,
                        heading_source=_get_node_meta_str(curr, "heading_source"),
                        raw_level=0,
                    )
                    if detected_num is not None:
                        curr.kind = "heading"
                        curr.level = detected_num[0]
                        curr.title = detected_num[1]
                        curr.text = ""
                        curr.bbox = _merge_two_bboxes(curr.bbox, nxt.bbox)
                        merged_list.append(curr)
                        merged_count += 1
                        idx += 2
                        continue

                curr_is_heading_cand = curr.kind == "heading" or bool(_infer_prefix_and_level(curr_text)[2])
                if curr_is_heading_cand and _should_merge_broken_heading_tail(curr_text, nxt_text, toc_norm_keys):
                    joiner = " " if (curr_text[-1].isascii() and curr_text[-1].isalnum() and nxt_text[0].isascii() and nxt_text[0].isalnum()) else ""
                    joined_title = _collapse_spaces(f"{curr_text}{joiner}{nxt_text}")
                    detected = detect_heading_multisignal(
                        joined_title,
                        style_name=curr.style_name,
                        heading_source=_get_node_meta_str(curr, "heading_source") or ("native_heading" if curr.kind == "heading" else ""),
                        raw_level=curr.level if curr.kind == "heading" else 0,
                    )
                    if detected is not None:
                        curr.kind = "heading"
                        curr.level = detected[0]
                        curr.title = detected[1]
                        curr.text = ""
                        curr.bbox = _merge_two_bboxes(curr.bbox, nxt.bbox)
                        merged_list.append(curr)
                        merged_count += 1
                        idx += 2
                        continue

        merged_list.append(curr)
        idx += 1

    return merged_list, merged_count


def _bigram_dice_similarity(a: str, b: str) -> float:
    """计算两个归一化标题字符串的字符二元组 Dice 相似度。"""
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    if len(a) < 2 or len(b) < 2:
        return 1.0 if a == b else 0.0
    grams_a = {a[i : i + 2] for i in range(len(a) - 1)}
    grams_b = {b[i : i + 2] for i in range(len(b) - 1)}
    overlap = len(grams_a & grams_b)
    return (2.0 * overlap) / (len(grams_a) + len(grams_b))


def _match_outline_entry_indexed(
    node_norm: str,
    node_prefix: str,
    outline_entries: Sequence[OutlineEntry],
    cursor: int,
    indices_by_norm: dict[str, list[int]],
    indices_by_prefix: dict[str, list[int]],
) -> int | None:
    """使用哈希倒排表与 ``bisect_left`` 在单调递增游标窗口内匹配正文节点与目录条目索引。"""
    if not node_norm:
        return None
    total = len(outline_entries)
    norm_positions = indices_by_norm.get(node_norm)
    if norm_positions is not None:
        pos = bisect.bisect_left(norm_positions, cursor)
        if pos < len(norm_positions):
            return norm_positions[pos]
        if cursor > 0:
            back_start = max(0, cursor - 2)
            back_pos = bisect.bisect_left(norm_positions, back_start)
            if back_pos < len(norm_positions) and norm_positions[back_pos] < cursor:
                return norm_positions[back_pos]

    if node_prefix:
        pref_positions = indices_by_prefix.get(node_prefix)
        if pref_positions is not None:
            search_end = min(total, cursor + 25)
            pos = bisect.bisect_left(pref_positions, cursor)
            while pos < len(pref_positions):
                idx = pref_positions[pos]
                if idx >= search_end:
                    break
                if _bigram_dice_similarity(node_norm, outline_entries[idx].norm_key) >= 0.85:
                    return idx
                pos += 1
    return None


def _calibrate_stream_with_outline(
    stream_nodes: list[DOMNode],
    outline_entries: Sequence[OutlineEntry],
) -> tuple[int, set[str]]:
    """使用三级目录校验（FULL / SKELETON / IGNORE）提拔漏检标题、校准级别并剔除无佐证弱伪标题。"""
    matched_node_ids: set[str] = set()
    if len(outline_entries) < 3:
        return 0, matched_node_ids

    indices_by_norm: dict[str, list[int]] = {}
    indices_by_prefix: dict[str, list[int]] = {}
    for idx, entry in enumerate(outline_entries):
        if entry.norm_key:
            indices_by_norm.setdefault(entry.norm_key, []).append(idx)
        if entry.num_prefix:
            indices_by_prefix.setdefault(entry.num_prefix, []).append(idx)

    candidates: list[tuple[DOMNode, str, str, str, str]] = []
    for node in stream_nodes:
        if node.layer != ContentLayer.BODY or node.kind not in ("heading", "paragraph"):
            continue
        disp = _node_display_text(node)
        if not disp or "\n" in disp or _visible_char_len(disp) > 68 or _ends_with_sentence_punctuation(disp):
            continue
        norm = _build_norm_key(disp)
        prefix, _, family = _infer_prefix_and_level(disp)
        candidates.append((node, disp, norm, prefix, family))

    # 预扫描计算目录在正文中的锚点命中率，判定 FULL / SKELETON / IGNORE
    probe_cursor = 0
    probe_hits = 0
    for _node, _disp, norm, prefix, _family in candidates:
        hit_idx = _match_outline_entry_indexed(norm, prefix, outline_entries, probe_cursor, indices_by_norm, indices_by_prefix)
        if hit_idx is not None:
            probe_hits += 1
            if hit_idx >= probe_cursor:
                probe_cursor = hit_idx + 1

    match_ratio = probe_hits / max(1, len(outline_entries))
    if probe_hits < 2 or match_ratio < 0.35:
        return 0, matched_node_ids

    mode = "FULL" if (len(outline_entries) >= 5 and match_ratio >= 0.6) else "SKELETON"
    max_toc_level = max((entry.inferred_level for entry in outline_entries), default=1)

    calibrated_count = 0
    cursor = 0
    for node, disp, norm, prefix, family in candidates:
        hit_idx = _match_outline_entry_indexed(norm, prefix, outline_entries, cursor, indices_by_norm, indices_by_prefix)
        if hit_idx is not None:
            entry = outline_entries[hit_idx]
            matched_node_ids.add(node.node_id)
            if hit_idx >= cursor:
                cursor = hit_idx + 1
            if node.kind != "heading":
                node.kind = "heading"
                node.title = _collapse_spaces(disp)
                node.text = ""
                node.level = entry.inferred_level
                calibrated_count += 1
            elif node.level != entry.inferred_level:
                node.level = entry.inferred_level
                if not node.title.strip():
                    node.title = _collapse_spaces(disp)
                node.text = ""
                calibrated_count += 1
        elif (
            mode == "FULL"
            and node.kind == "heading"
            and _get_node_meta_str(node, "heading_source") == "outline_lvl"
            and node.level <= max_toc_level
            and not family
        ):
            # FULL 目录覆盖深度内既不在目录中、又无结构编号的纯弱 outlineLvl 节点降级为段落
            _demote_heading_node_to_paragraph(node)
            calibrated_count += 1

    return calibrated_count, matched_node_ids


def _build_tree_from_flat_stream(
    stream_nodes: list[DOMNode],
    isolated_root_nodes: list[DOMNode],
) -> list[DOMNode]:
    """按标题层级栈将线性节点流重新装配为父子一致的 ``DOMNode`` 树。"""
    root_nodes: list[DOMNode] = []
    heading_stack: list[DOMNode] = []

    for node in stream_nodes:
        node.children = []
        if node.kind == "toc":
            node.parent_id = None
            root_nodes.append(node)
            continue

        if node.layer == ContentLayer.BODY and node.kind == "heading":
            clean_title = _collapse_spaces(node.title or node.text)
            node.title = clean_title
            if node.text.strip() == clean_title:
                node.text = ""
            node.level = max(1, min(_MAX_HEADING_LEVEL, node.level if node.level > 0 else 1))
            while heading_stack and heading_stack[-1].level >= node.level:
                heading_stack.pop()
            if heading_stack:
                parent = heading_stack[-1]
                node.parent_id = parent.node_id
                parent.children.append(node)
            else:
                node.parent_id = None
                root_nodes.append(node)
            heading_stack.append(node)
            continue

        if heading_stack:
            parent = heading_stack[-1]
            node.parent_id = parent.node_id
            node.level = parent.level + 1
            parent.children.append(node)
        else:
            node.parent_id = None
            if node.level <= 0:
                node.level = 1
            root_nodes.append(node)

    for iso_node in isolated_root_nodes:
        iso_node.parent_id = None
        root_nodes.append(iso_node)

    return root_nodes


def _demote_leaf_clause_headings_in_tree(
    nodes: list[DOMNode],
    toc_matched_ids: set[str],
) -> tuple[list[DOMNode], int]:
    """识别并降级树中成批无正文的叶子编号条文伪标题（如规程中全部无子节点的 ``5.2.1``..``5.2.5``）。"""
    demoted_total = 0

    for node in nodes:
        if node.children:
            node.children, sub_demoted = _demote_leaf_clause_headings_in_tree(node.children, toc_matched_ids)
            demoted_total += sub_demoted

    candidate_indices: list[int] = []
    clause_like_indices: set[int] = set()

    for idx, child in enumerate(nodes):
        if child.layer != ContentLayer.BODY or child.kind != "heading":
            continue
        if child.node_id in toc_matched_ids:
            continue
        has_body_children = any(grand.layer == ContentLayer.BODY for grand in child.children)
        if has_body_children or child.text.strip():
            continue

        title_text = _collapse_spaces(child.title)
        _, _, family = _infer_prefix_and_level(title_text)
        if family not in ("num_l2", "num_l3", "num_l4", "num_l5", "num_l6", "num_l7", "num_l8", "cn_clause"):
            continue

        candidate_indices.append(idx)
        m_num = _NUM_HEADING_RE.match(title_text)
        m_cls = _CN_CLAUSE_RE.match(title_text)
        rest = ""
        if m_num is not None:
            rest = m_num.group("rest").strip()
        elif m_cls is not None and m_cls.group("rest"):
            rest = m_cls.group("rest").strip()

        if _cjk_char_len(rest) >= 15 or "，" in rest or bool(_WEAK_OUTLINE_PROSE_VERB_RE.search(rest)):
            clause_like_indices.add(idx)

    # 若同一父节下存在 >= 3 个连续无正文的深层编号兄弟节点且平均长度偏长，整批视为叶子条文
    batch_demote_indices: set[int] = set(clause_like_indices)
    if len(candidate_indices) >= 3:
        all_numbered_headings = [
            child
            for child in nodes
            if child.layer == ContentLayer.BODY
            and child.kind == "heading"
            and _infer_prefix_and_level(child.title)[2] in ("num_l2", "num_l3", "num_l4", "num_l5", "num_l6", "num_l7", "num_l8", "cn_clause")
        ]
        avg_cjk = sum(_cjk_char_len(nodes[i].title) for i in candidate_indices) / len(candidate_indices)
        if len(all_numbered_headings) > 0 and (len(candidate_indices) / len(all_numbered_headings)) >= 0.8 and avg_cjk >= 12.0:
            batch_demote_indices.update(candidate_indices)

    if not batch_demote_indices:
        return nodes, demoted_total

    rewritten: list[DOMNode] = []
    for idx, child in enumerate(nodes):
        if idx in batch_demote_indices:
            leftover_children = list(child.children)
            child.children = []
            _demote_heading_node_to_paragraph(child)
            rewritten.append(child)
            for grand in leftover_children:
                grand.parent_id = child.parent_id
                rewritten.append(grand)
            demoted_total += 1
        else:
            rewritten.append(child)

    return rewritten, demoted_total


def normalize_heading_levels_in_dom(dom: UnifiedDOM) -> int:
    """消除 DOM 树中的跳级标题（确保根级标题从 1 起始且父子层级连续递增不跳级）。"""
    normalized_count = 0

    def _walk(nodes: list[DOMNode], parent_heading_level: int) -> None:
        nonlocal normalized_count
        prev_sibling_level = 0
        for node in nodes:
            if node.layer == ContentLayer.BODY and node.kind == "heading":
                if parent_heading_level == 0:
                    if prev_sibling_level == 0:
                        if node.level != 1:
                            node.level = 1
                            normalized_count += 1
                    elif node.level > prev_sibling_level + 1:
                        node.level = prev_sibling_level + 1
                        normalized_count += 1
                    elif node.level < 1:
                        node.level = 1
                        normalized_count += 1
                    prev_sibling_level = node.level
                else:
                    expected_level = parent_heading_level + 1
                    if node.level > expected_level or node.level <= parent_heading_level:
                        node.level = expected_level
                        normalized_count += 1
                if node.children:
                    _walk(node.children, node.level)
            elif node.children:
                _walk(node.children, parent_heading_level)

    _walk(dom.root_nodes, 0)
    return normalized_count


def _promote_styled_and_typographic_headings(stream_nodes: Sequence[DOMNode]) -> int:
    """直接消费 DOMNode.style_name/font_size_pt/is_bold 将国标中文自定义样式与无编号排版标题提拔为标题节点。"""
    body_font_sizes: list[float] = []
    for node in stream_nodes:
        if node.layer != ContentLayer.BODY:
            continue
        if node.kind in ("paragraph", "heading") and isinstance(node.font_size_pt, (int, float)) and node.font_size_pt > 0:
            body_font_sizes.append(float(node.font_size_pt))
    body_base_size: float | None = statistics.median(body_font_sizes) if body_font_sizes else None

    candidates: list[tuple[DOMNode, str, int | None]] = []
    typography_sizes: set[float] = set()
    for node in stream_nodes:
        if node.layer != ContentLayer.BODY or node.kind != "paragraph":
            continue
        text = node.text.strip()
        if not text or "\n" in text:
            continue
        style_level = _parse_explicit_style_level(node.style_name, 0) if node.style_name.strip() else None
        typography_level: int | None = None
        if (
            style_level is None
            and node.is_bold
            and isinstance(node.font_size_pt, (int, float))
            and node.font_size_pt > 0
            and (body_base_size is None or float(node.font_size_pt) >= body_base_size * 1.15)
        ):
            typography_level = 0
            typography_sizes.add(round(float(node.font_size_pt), 2))
        if style_level is None and typography_level is None:
            continue
        if is_pseudo_heading(text, heading_source="explicit_style" if style_level is not None else "", style_name=node.style_name):
            continue
        candidates.append((node, text, style_level))

    sorted_sizes = sorted(typography_sizes, reverse=True)
    size_to_level = {size: min(_MAX_HEADING_LEVEL, idx + 1) for idx, size in enumerate(sorted_sizes)}

    promoted = 0
    for node, text, style_level in candidates:
        if style_level is not None:
            level = style_level
            source_tag = "explicit_style"
        else:
            size_key = round(float(node.font_size_pt or 0.0), 2)
            level = size_to_level.get(size_key, 2)
            source_tag = "typography"
        if is_pseudo_heading(text, heading_source=source_tag, style_name=node.style_name):
            continue
        node.kind = "heading"
        node.title = _collapse_spaces(text)
        node.text = ""
        node.level = max(1, min(_MAX_HEADING_LEVEL, level))
        _set_node_meta_value(node, "heading_source", source_tag)
        promoted += 1
    return promoted


def repair_dom_structure(
    dom: UnifiedDOM,
    *,
    demote_toc_blocks: bool = True,
    veto_pseudo_headings: bool = True,
    merge_broken_headings: bool = True,
    calibrate_outline_from_toc: bool = True,
    demote_leaf_clause_headings: bool = True,
) -> dict[str, int]:
    """对 ``UnifiedDOM`` 执行目录降级、断行标题拼接、伪标题否决、目录校准、叶子条文退化与树重建。

    通过前序扁平化（Pre-order Flatten）解救在窗口组装阶段被伪标题吞入 ``children`` 的后继段落、
    表格、图像与子标题，并在清洗校准完成后基于标题栈重新构建严密一致的父子层级树。

    Args:
        dom: 待修复的统一文档结构树（原地更新 ``dom.root_nodes``）。
        demote_toc_blocks: 是否识别连续目录区并降级为 ``kind='toc', layer=FURNITURE``。
        veto_pseudo_headings: 是否对已有 ``heading`` 节点执行多信号伪标题否决降级。
        merge_broken_headings: 是否拼接同页断行/碎块标题（如 ``1.1 工程基本情`` + ``况``）。
        calibrate_outline_from_toc: 是否利用提取出的目录表与容器大纲提拔漏检标题并校准级别。
        demote_leaf_clause_headings: 是否将成批无正文的规范叶子条文标题退化为正文条文段落。

    Returns:
        包含各项结构修复计数的观测指标字典。
    """
    if not dom.root_nodes:
        return {
            "toc_demoted": 0,
            "pseudo_headings_demoted": 0,
            "leaf_clauses_demoted": 0,
            "broken_headings_merged": 0,
            "toc_calibrated_headings": 0,
            "normalized_headings": 0,
        }

    # 1. 分离根级隔离图层节点（INVISIBLE / NOTES / 独立页眉页脚块）并前序扁平化正文流
    isolated_root_nodes: list[DOMNode] = []
    stream_nodes: list[DOMNode] = []

    def _flatten_preorder(nodes: list[DOMNode], *, at_root: bool) -> None:
        for node in nodes:
            if (at_root and not node.children and node.layer in (ContentLayer.INVISIBLE, ContentLayer.NOTES, ContentLayer.BACKGROUND)) or (
                at_root and not node.children and node.layer == ContentLayer.FURNITURE and node.kind == "furniture"
            ):
                isolated_root_nodes.append(node)
                continue

            saved_children = list(node.children)
            node.children = []
            stream_nodes.append(node)
            if saved_children:
                _flatten_preorder(saved_children, at_root=False)

    _flatten_preorder(dom.root_nodes, at_root=True)

    # 2. 连续目录区识别与 FURNITURE 降级 + 收集目录大纲表
    toc_demoted = 0
    outline_entries = _collect_outline_entries_from_dom_meta(dom)
    seen_outline_norms = {entry.norm_key for entry in outline_entries}

    if demote_toc_blocks:
        zone_demoted, zone_entries = _detect_and_demote_toc_zones(stream_nodes)
        toc_demoted += zone_demoted
        for entry in zone_entries:
            if entry.norm_key not in seen_outline_norms:
                outline_entries.append(entry)
                seen_outline_norms.add(entry.norm_key)

    _promote_styled_and_typographic_headings(stream_nodes)

    if hasattr(dom, "outline") and outline_entries and not getattr(dom, "outline", None):
        dom.outline = [
            {
                "num_prefix": entry.num_prefix,
                "clean_title": entry.clean_title,
                "norm_key": entry.norm_key,
                "inferred_level": entry.inferred_level,
                "target_page_no": entry.target_page_no,
            }
            for entry in outline_entries
        ]

    # 3. 合并同页被切碎的断行标题（如 “1.1 工程基本情” + “况”）
    broken_headings_merged = 0
    if merge_broken_headings:
        stream_nodes, broken_headings_merged = _merge_broken_headings_in_stream(
            stream_nodes,
            seen_outline_norms,
        )

    # 4. 伪标题硬否决（拦截句号结尾正文句、冒号键值行、列表项 “2、...” 及完整条文句 “1.1 本文件规定了...”）
    pseudo_headings_demoted = 0
    if veto_pseudo_headings:
        for node in stream_nodes:
            if node.layer != ContentLayer.BODY or node.kind != "heading":
                continue
            cand_title = _node_display_text(node)
            cand_norm = _build_norm_key(cand_title)
            if is_toc_header(cand_title) or is_toc_line(cand_title):
                if demote_toc_blocks:
                    parsed = parse_toc_entry(cand_title)
                    if parsed is not None and parsed.norm_key not in seen_outline_norms:
                        outline_entries.append(parsed)
                        seen_outline_norms.add(parsed.norm_key)
                    _demote_node_to_toc(node)
                    toc_demoted += 1
                else:
                    _demote_heading_node_to_paragraph(node)
                    pseudo_headings_demoted += 1
                continue

            # 若目录表已精确收录该标题且不含句末终止符，则受目录白名单保护
            if cand_norm and cand_norm in seen_outline_norms and not _ends_with_sentence_punctuation(cand_title):
                continue

            if is_pseudo_heading(
                cand_title,
                heading_source=_get_node_meta_str(node, "heading_source"),
                style_name=node.style_name,
            ):
                _demote_heading_node_to_paragraph(node)
                pseudo_headings_demoted += 1

    # 5. 目录引导的大纲提拔与层级校准（FULL / SKELETON / IGNORE）
    toc_calibrated_headings = 0
    toc_matched_ids: set[str] = set()
    if calibrate_outline_from_toc and outline_entries:
        toc_calibrated_headings, toc_matched_ids = _calibrate_stream_with_outline(
            stream_nodes,
            outline_entries,
        )

    # 6. 第一次基于标题栈重建 DOM 父子树
    dom.root_nodes = _build_tree_from_flat_stream(stream_nodes, isolated_root_nodes)

    # 7. 树拓扑叶子条文层退化（消除无子节点条文伪标题造成的空/重复标题切块）
    leaf_clauses_demoted = 0
    if demote_leaf_clause_headings:
        dom.root_nodes, leaf_clauses_demoted = _demote_leaf_clause_headings_in_tree(
            dom.root_nodes,
            toc_matched_ids,
        )

    # 8. 算术跳级归一（确保根级从 1 开始且父子标题连续不跳级）
    normalized_headings = normalize_heading_levels_in_dom(dom)

    return {
        "toc_demoted": toc_demoted,
        "pseudo_headings_demoted": pseudo_headings_demoted,
        "leaf_clauses_demoted": leaf_clauses_demoted,
        "broken_headings_merged": broken_headings_merged,
        "toc_calibrated_headings": toc_calibrated_headings,
        "normalized_headings": normalized_headings,
    }


__all__ = [
    "OutlineEntry",
    "detect_heading_multisignal",
    "extract_clause_number",
    "is_pseudo_heading",
    "is_toc_header",
    "is_toc_line",
    "normalize_heading_levels_in_dom",
    "parse_toc_entry",
    "repair_dom_structure",
]
