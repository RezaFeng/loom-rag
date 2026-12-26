# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:55:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""PR01 固定回归样本库（授权库 kb-alpha、隔离库 kb-bravo、Markdown、原生中文 PDF、越界/坏字形/扫描诊断样本与 15 场景协议样例）。"""

from tests.fixtures.pr01_baseline.samples import (
    BASELINE_AUTHORIZED_KB_ID,
    BASELINE_BRAVO_CLIENT_DOC_ID,
    BASELINE_BRAVO_TITLE,
    BASELINE_MD_CLIENT_DOC_ID,
    BASELINE_MD_TITLE,
    BASELINE_PDF_CLIENT_DOC_ID,
    BASELINE_PDF_MEDIABOX,
    BASELINE_PDF_PAGES,
    BASELINE_PDF_TITLE,
    BASELINE_TENANT_ID,
    BASELINE_UNAUTHORIZED_KB_ID,
    build_baseline_native_chinese_pdf_bytes,
    build_broken_tounicode_chinese_pdf_bytes,
    build_right_edge_overflow_chinese_pdf_bytes,
    build_scanned_chinese_pdf_bytes,
    load_baseline_bravo_markdown,
    load_baseline_markdown_v1,
    load_baseline_markdown_v2,
    load_baseline_native_chinese_pdf_bytes,
    load_expected_evidence,
    load_protocol_examples,
)

__all__ = [
    "BASELINE_AUTHORIZED_KB_ID",
    "BASELINE_BRAVO_CLIENT_DOC_ID",
    "BASELINE_BRAVO_TITLE",
    "BASELINE_MD_CLIENT_DOC_ID",
    "BASELINE_MD_TITLE",
    "BASELINE_PDF_CLIENT_DOC_ID",
    "BASELINE_PDF_MEDIABOX",
    "BASELINE_PDF_PAGES",
    "BASELINE_PDF_TITLE",
    "BASELINE_TENANT_ID",
    "BASELINE_UNAUTHORIZED_KB_ID",
    "build_baseline_native_chinese_pdf_bytes",
    "build_broken_tounicode_chinese_pdf_bytes",
    "build_right_edge_overflow_chinese_pdf_bytes",
    "build_scanned_chinese_pdf_bytes",
    "load_baseline_bravo_markdown",
    "load_baseline_markdown_v1",
    "load_baseline_markdown_v2",
    "load_baseline_native_chinese_pdf_bytes",
    "load_expected_evidence",
    "load_protocol_examples",
]
