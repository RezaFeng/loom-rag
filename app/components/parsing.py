# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 21:25:00
# @Author  : yangyuexiong
# @File    : parsing.py
"""版本化文档解析算子规格与可执行入库处理句柄集合。"""

import asyncio
import hashlib
import inspect
import io
import json
import re
import zipfile
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, cast

from app.core.custom_exception import CustomException, QoSDeferred, QoSWeightError
from app.core.enums import BBoxPrecision, ContentLayer, TagDimension
from app.documents.chunker import chunk_unified_dom
from app.documents.decoders import (
    DocumentFormat,
    bind_document_ir_source,
    decode_csv,
    decode_document,
    decode_html,
    decode_image,
    decode_ofd,
    decode_office,
    decode_pdf,
    decode_spreadsheet,
    decode_text_or_markdown,
    detect_document_format,
    render_pdf_page_png,
    slice_sub_pdf,
)
from app.documents.figure_triage import (
    FigureCandidate,
    FigureTier,
    build_figure_prompt,
    plan_document_figure_budget,
    prepare_vlm_image_bytes,
)
from app.documents.precheck import probe_text_garbled
from app.documents.structure_analyzer import repair_dom_structure
from app.documents.window_runner import (
    CancelCheckCallback,
    PageVisionResolver,
    RunCancelledError,
    VisionResolvedPage,
    WindowBudgetConfig,
    WindowCheckpointLoader,
    WindowCheckpointSaver,
    WindowCheckpointSink,
    WindowedPassRunner,
    check_run_cancelled,
    coalesce_page_ranges,
    plan_page_windows,
    split_kv_header_and_detail_grid,
)
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    VisionPageResult,
    VisionProviderError,
    VisionProviderRegistry,
    compute_image_sha256,
)
from app.pipelines.contracts import (
    ChunkRecord,
    DocumentPage,
    DOMNode,
    IndexBundle,
    PageProbeReport,
    SourceRef,
    UnifiedDOM,
)
from app.pipelines.registry import OperatorResourceBudget, OperatorSpec
from app.utils.html_table import (
    TableCellSpec,
    TableGrid,
    parse_html_table_to_grid,
    table_grid_from_rows_and_meta,
)

_DEFAULT_MAX_INPUT_BYTES = 104_857_600
_DEFAULT_IMAGE_MAX_INPUT_BYTES = 52_428_800
_DEFAULT_TEXT_MAX_INPUT_BYTES = 104_857_600
_DEFAULT_MAX_PAGES = 2_000
_DEFAULT_IMAGE_MAX_PAGES = 500
_DEFAULT_MAX_ROWS_PER_SHEET = 10_000

_ZIP_SIGNATURES: tuple[bytes, ...] = (
    b"PK\x03\x04",
    b"PK\x05\x06",
    b"PK\x07\x08",
)
_SCAN_PAGE_MARKERS: tuple[bytes, ...] = (
    b"---SCAN_PAGE---",
    b"<!--SCAN_PAGE-->",
    b"[SCAN_PAGE]",
)
_IMAGE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.PNG,
        DocumentFormat.JPEG,
        DocumentFormat.TIFF,
        DocumentFormat.GIF,
        DocumentFormat.WEBP,
    },
)
_SINGLE_PAGE_IMAGE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.PNG,
        DocumentFormat.JPEG,
        DocumentFormat.GIF,
        DocumentFormat.WEBP,
    },
)
_IMAGE_MIME_BY_FORMAT: dict[DocumentFormat, str] = {
    DocumentFormat.PNG: "image/png",
    DocumentFormat.JPEG: "image/jpeg",
    DocumentFormat.TIFF: "image/tiff",
    DocumentFormat.GIF: "image/gif",
    DocumentFormat.WEBP: "image/webp",
}
_OFFICE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.DOCX,
        DocumentFormat.DOC,
        DocumentFormat.PPTX,
        DocumentFormat.PPT,
    },
)
_SPREADSHEET_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.XLSX,
        DocumentFormat.XLSB,
        DocumentFormat.XLS,
        DocumentFormat.ODS,
        DocumentFormat.CSV,
    },
)
_MARKUP_TEXT_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.HTML,
        DocumentFormat.MARKDOWN,
        DocumentFormat.TEXT,
    },
)
_FURNITURE_MAX_CHARS = 60
_DIGIT_NORM_PATTERN = re.compile(r"\d+")
_WHITESPACE_PATTERN = re.compile(r"\s+")
_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+")


PARSING_OPERATOR_SPECS: tuple[OperatorSpec, ...] = (
    OperatorSpec(
        op_id="pdf.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="document_ir/v1",
        description="解码原生 PDF 与 OFD 源文件为统一 2D 原始 IR，校验大小、加密与结构完整性",
        default_params={
            "max_input_bytes": _DEFAULT_MAX_INPUT_BYTES,
            "max_pages": _DEFAULT_MAX_PAGES,
        },
        allowed_params=(
            "max_input_bytes",
            "max_pages",
        ),
        param_schema={
            "max_input_bytes": {
                "type": "int",
                "min": 1,
                "max": 536_870_912,
            },
            "max_pages": {
                "type": "int",
                "min": 1,
                "max": 10_000,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
            max_input_bytes=_DEFAULT_MAX_INPUT_BYTES,
            max_pages=_DEFAULT_MAX_PAGES,
        ),
    ),
    OperatorSpec(
        op_id="image.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="document_ir/v1",
        description="解码 PNG/JPEG/多页 TIFF/GIF 图像为待视觉识别的统一 2D 原始 IR",
        default_params={
            "max_input_bytes": _DEFAULT_IMAGE_MAX_INPUT_BYTES,
            "max_pages": _DEFAULT_IMAGE_MAX_PAGES,
        },
        allowed_params=(
            "max_input_bytes",
            "max_pages",
        ),
        param_schema={
            "max_input_bytes": {
                "type": "int",
                "min": 1,
                "max": 268_435_456,
            },
            "max_pages": {
                "type": "int",
                "min": 1,
                "max": 10_000,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=15_000,
            max_timeout_ms=60_000,
            max_concurrency=4,
            max_input_bytes=_DEFAULT_IMAGE_MAX_INPUT_BYTES,
            max_pages=_DEFAULT_IMAGE_MAX_PAGES,
        ),
    ),
    OperatorSpec(
        op_id="office.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="document_ir/v1",
        description="解码六种微软 Office 文档为统一 2D 原始 IR，保留备注层、内嵌媒体资产与容器安全校验",
        default_params={
            "max_input_bytes": _DEFAULT_MAX_INPUT_BYTES,
            "max_pages": _DEFAULT_MAX_PAGES,
        },
        allowed_params=(
            "max_input_bytes",
            "max_pages",
        ),
        param_schema={
            "max_input_bytes": {
                "type": "int",
                "min": 1,
                "max": 536_870_912,
            },
            "max_pages": {
                "type": "int",
                "min": 1,
                "max": 10_000,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
            max_input_bytes=_DEFAULT_MAX_INPUT_BYTES,
            max_pages=_DEFAULT_MAX_PAGES,
        ),
    ),
    OperatorSpec(
        op_id="sheet.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="document_ir/v1",
        description="解码 XLSX/XLS/XLSB/ODS/CSV 工作簿为统一 2D 原始 IR，支持合并单元格拓扑与单表行数预算保护",
        default_params={
            "max_input_bytes": _DEFAULT_MAX_INPUT_BYTES,
            "max_rows_per_sheet": _DEFAULT_MAX_ROWS_PER_SHEET,
        },
        allowed_params=(
            "max_input_bytes",
            "max_rows_per_sheet",
        ),
        param_schema={
            "max_input_bytes": {
                "type": "int",
                "min": 1,
                "max": 536_870_912,
            },
            "max_rows_per_sheet": {
                "type": "int",
                "min": 1,
                "max": 1_000_000,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
            max_input_bytes=_DEFAULT_MAX_INPUT_BYTES,
            max_pages=_DEFAULT_IMAGE_MAX_PAGES,
        ),
    ),
    OperatorSpec(
        op_id="text.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="document_ir/v1",
        description="解码 HTML/Markdown/纯文本源文件为统一 2D 原始 IR，兼容通用格式自动回退",
        default_params={
            "max_input_bytes": _DEFAULT_TEXT_MAX_INPUT_BYTES,
            "encoding_fallback": "gb18030",
        },
        allowed_params=(
            "max_input_bytes",
            "encoding_fallback",
        ),
        param_schema={
            "max_input_bytes": {
                "type": "int",
                "min": 1,
                "max": 268_435_456,
            },
            "encoding_fallback": {
                "type": "str",
                "enum": [
                    "gb18030",
                    "utf-8",
                    "latin-1",
                ],
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=15_000,
            max_timeout_ms=60_000,
            max_concurrency=8,
            max_input_bytes=_DEFAULT_TEXT_MAX_INPUT_BYTES,
            max_pages=_DEFAULT_MAX_PAGES,
        ),
    ),
    OperatorSpec(
        op_id="doc.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="document_ir/v1",
        description="跨五大输入族的通用自动格式识别与统一 2D 原始 IR 解码算子",
        default_params={
            "max_input_bytes": _DEFAULT_MAX_INPUT_BYTES,
            "max_pages": _DEFAULT_MAX_PAGES,
            "max_rows_per_sheet": _DEFAULT_MAX_ROWS_PER_SHEET,
        },
        allowed_params=(
            "max_input_bytes",
            "max_pages",
            "max_rows_per_sheet",
        ),
        param_schema={
            "max_input_bytes": {
                "type": "int",
                "min": 1,
                "max": 536_870_912,
            },
            "max_pages": {
                "type": "int",
                "min": 1,
                "max": 10_000,
            },
            "max_rows_per_sheet": {
                "type": "int",
                "min": 1,
                "max": 1_000_000,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
            max_input_bytes=_DEFAULT_MAX_INPUT_BYTES,
            max_pages=_DEFAULT_MAX_PAGES,
        ),
    ),
    OperatorSpec(
        op_id="page.probe@1.0.0",
        kind="ingest",
        input_types=("document_ir/v1",),
        output_type="document_ir/v1",
        description="逐页执行 CMap 乱码探针与壳套图扫描页体检，生成每页质量报告",
        default_params={
            "bad_char_threshold": 0.03,
            "min_cjk_coverage": 0.55,
            "shell_scan_min_chars": 30,
        },
        allowed_params=(
            "bad_char_threshold",
            "min_cjk_coverage",
            "shell_scan_min_chars",
        ),
        param_schema={
            "bad_char_threshold": {
                "type": "float",
                "min": 0.001,
                "max": 1.0,
            },
            "min_cjk_coverage": {
                "type": "float",
                "min": 0.0,
                "max": 1.0,
            },
            "shell_scan_min_chars": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=15_000,
            max_timeout_ms=60_000,
            max_concurrency=8,
            max_pages=10_000,
        ),
    ),
    OperatorSpec(
        op_id="vision.resolve@1.0.0",
        kind="ingest",
        input_types=("document_ir/v1",),
        output_type="document_ir/v1",
        description="按动态页窗与连续扫描页区间调用视觉提供方解析扫描页与乱码页",
        default_params={
            "window_pages": 32,
            "max_window_bytes": 8_388_608,
            "max_window_pixels": 64_000_000,
            "mixed_missing": "strict",
            "prefer_layout": False,
        },
        allowed_params=(
            "window_pages",
            "max_window_bytes",
            "max_window_pixels",
            "mixed_missing",
            "prefer_layout",
            "max_vision_pages",
        ),
        param_schema={
            "window_pages": {
                "type": "int",
                "min": 1,
                "max": 128,
            },
            "max_window_bytes": {
                "type": "int",
                "min": 1_024,
                "max": 268_435_456,
            },
            "max_window_pixels": {
                "type": "int",
                "min": 1_000,
                "max": 1_000_000_000,
            },
            "mixed_missing": {
                "type": "str",
                "enum": [
                    "strict",
                    "mark",
                    "allow_partial",
                ],
            },
            "prefer_layout": {
                "type": "bool",
            },
            "max_vision_pages": {
                "type": "int",
                "min": 0,
                "max": 10_000,
            },
        },
        failure_semantics="degrade_or_fail",
        required_capabilities=("vision",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=120_000,
            max_timeout_ms=600_000,
            max_concurrency=4,
            max_window_pages=32,
            max_window_pixels=64_000_000,
        ),
    ),
    OperatorSpec(
        op_id="page.resolve@1.0.0",
        kind="ingest",
        input_types=("document_ir/v1",),
        output_type="document_ir/v1",
        description="按页选择文字层或视觉提供方解析扫描页与乱码页（vision.resolve 协议别名）",
        default_params={
            "window_pages": 32,
            "max_window_bytes": 8_388_608,
            "max_window_pixels": 64_000_000,
            "mixed_missing": "strict",
            "prefer_layout": False,
        },
        allowed_params=(
            "window_pages",
            "max_window_bytes",
            "max_window_pixels",
            "mixed_missing",
            "prefer_layout",
            "max_vision_pages",
        ),
        param_schema={
            "window_pages": {
                "type": "int",
                "min": 1,
                "max": 128,
            },
            "max_window_bytes": {
                "type": "int",
                "min": 1_024,
                "max": 268_435_456,
            },
            "max_window_pixels": {
                "type": "int",
                "min": 1_000,
                "max": 1_000_000_000,
            },
            "mixed_missing": {
                "type": "str",
                "enum": [
                    "strict",
                    "mark",
                    "allow_partial",
                ],
            },
            "prefer_layout": {
                "type": "bool",
            },
            "max_vision_pages": {
                "type": "int",
                "min": 0,
                "max": 10_000,
            },
        },
        failure_semantics="degrade_or_fail",
        required_capabilities=("vision",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=120_000,
            max_timeout_ms=600_000,
            max_concurrency=4,
            max_window_pages=32,
            max_window_pixels=64_000_000,
        ),
    ),
    OperatorSpec(
        op_id="dom.assemble@1.0.0",
        kind="ingest",
        input_types=("document_ir/v1",),
        output_type="dom_ref/v1",
        description="将原始 2D IR 窗口化归并为五层 Unified DOM 并抽取关系与规则标签",
        default_params={
            "extract_relations": True,
            "extract_rule_tags": True,
        },
        allowed_params=(
            "extract_relations",
            "extract_rule_tags",
        ),
        param_schema={
            "extract_relations": {
                "type": "bool",
            },
            "extract_rule_tags": {
                "type": "bool",
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=60_000,
            max_timeout_ms=300_000,
            max_concurrency=4,
            max_window_pages=32,
            max_window_pixels=64_000_000,
        ),
    ),
    OperatorSpec(
        op_id="structure.repair@1.0.0",
        kind="ingest",
        input_types=("dom_ref/v1",),
        output_type="dom_ref/v1",
        description="执行页眉页脚降级、跨页续表拼接、KV 表头拆分与标题层级规范化修复",
        default_params={
            "demote_running_furniture": True,
            "furniture_min_repeat_pages": 3,
            "stitch_cross_page_tables": True,
            "split_kv_headers": True,
            "normalize_heading_levels": True,
        },
        allowed_params=(
            "demote_running_furniture",
            "furniture_min_repeat_pages",
            "stitch_cross_page_tables",
            "split_kv_headers",
            "normalize_heading_levels",
        ),
        param_schema={
            "demote_running_furniture": {
                "type": "bool",
            },
            "furniture_min_repeat_pages": {
                "type": "int",
                "min": 2,
                "max": 20,
            },
            "stitch_cross_page_tables": {
                "type": "bool",
            },
            "split_kv_headers": {
                "type": "bool",
            },
            "normalize_heading_levels": {
                "type": "bool",
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
        ),
    ),
    OperatorSpec(
        op_id="chunk.hybrid@1.0.0",
        kind="ingest",
        input_types=("dom_ref/v1",),
        output_type="chunk_set/v1",
        description="树感知混合切块（祖先路径注入与表格 safeCut 行合并保护）",
        default_params={
            "target_tokens": 640,
            "max_table_rows_per_chunk": 12,
        },
        allowed_params=(
            "target_tokens",
            "max_table_rows_per_chunk",
        ),
        param_schema={
            "target_tokens": {
                "type": "int",
                "min": 64,
                "max": 4_096,
            },
            "max_table_rows_per_chunk": {
                "type": "int",
                "min": 1,
                "max": 200,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
        ),
    ),
    OperatorSpec(
        op_id="index.prepare@1.0.0",
        kind="ingest",
        input_types=(
            "dom_ref/v1",
            "chunk_set/v1",
        ),
        output_type="index_bundle/v1",
        description="打包索引构建清单、算子观测指标与确定性 SHA-256 校验摘要",
        default_params={},
        allowed_params=(),
        param_schema={},
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=30_000,
            max_timeout_ms=120_000,
            max_concurrency=4,
        ),
    ),
    OperatorSpec(
        op_id="index.write@1.0.0",
        kind="ingest",
        input_types=("index_bundle/v1",),
        output_type="write_receipt/v1",
        description="将构建清单标记写入底层检索引擎（写算子，在线检索图禁用）",
        is_write_op=True,
        default_params={},
        allowed_params=(),
        param_schema={},
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=60_000,
            max_timeout_ms=300_000,
            max_concurrency=2,
        ),
    ),
)


def _validate_source_budget(source: SourceRef, max_input_bytes: int) -> None:
    """校验源字节流非空且不超过单算子输入字节预算。"""
    if not source.raw_bytes:
        raise CustomException(
            status_code=400,
            detail="输入文档内容不能为空",
            custom_code=40030,
        )
    if len(source.raw_bytes) > max_input_bytes:
        raise CustomException(
            status_code=413,
            detail=f"文档体积 {len(source.raw_bytes)} 字节超出算子预算上限 {max_input_bytes} 字节",
            custom_code=41301,
        )


def _validate_zip_safety(raw_bytes: bytes) -> None:
    """校验 ZIP 容器完整性并阻断路径穿越（Zip Slip）。"""
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
            for member_name in archive.namelist():
                normalized = member_name.replace("\\", "/")
                parts = normalized.split("/")
                has_drive_prefix = bool(parts and ":" in parts[0])
                if normalized.startswith("/") or ".." in parts or has_drive_prefix:
                    raise CustomException(
                        status_code=422,
                        detail=f"ERR_ZIP_SLIP: 检测到非法压缩包路径穿越条目 {member_name}",
                        custom_code=42203,
                    )
    except zipfile.BadZipFile as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_ZIP: 容器文件损坏，无法解压",
            custom_code=42204,
        ) from exc


def _validate_pdf_structure(raw_bytes: bytes) -> None:
    """校验 PDF 字节流是否具备基本 PDF 头部/对象结构或测试分页标记。"""
    if b"/Encrypt" in raw_bytes:
        return
    if b"---PAGE---" in raw_bytes or any(marker in raw_bytes for marker in _SCAN_PAGE_MARKERS):
        return
    has_pdf_header = b"%PDF-" in raw_bytes[:1024]
    has_pdf_body = b"obj" in raw_bytes or b"%%EOF" in raw_bytes or b"BT" in raw_bytes
    if not (has_pdf_header and has_pdf_body):
        raise CustomException(
            status_code=422,
            detail="ERR_CORRUPT_PDF: PDF 文件头缺失或对象结构损坏，无法解析",
            custom_code=42204,
        )


def _validate_image_magic(raw_bytes: bytes, doc_format: DocumentFormat) -> None:
    """校验图像字节流魔数与最小长度，拦截伪造扩展名或截断损坏图像。"""
    valid = False
    if doc_format == DocumentFormat.PNG:
        valid = raw_bytes.startswith(b"\x89PNG\r\n\x1a\n") and len(raw_bytes) >= 16
    elif doc_format == DocumentFormat.JPEG:
        valid = raw_bytes.startswith(b"\xff\xd8\xff") and len(raw_bytes) >= 4
    elif doc_format == DocumentFormat.TIFF:
        valid = raw_bytes.startswith((b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")) and len(raw_bytes) >= 8
    elif doc_format == DocumentFormat.GIF:
        valid = raw_bytes.startswith((b"GIF87a", b"GIF89a")) and len(raw_bytes) >= 10
    elif doc_format == DocumentFormat.WEBP:
        valid = len(raw_bytes) >= 12 and raw_bytes[:4] == b"RIFF" and raw_bytes[8:12] == b"WEBP"

    if not valid:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_IMAGE: {doc_format.value.upper()} 图像魔数校验失败或字节流损坏",
            custom_code=42204,
        )


def _family_for_format(doc_format: DocumentFormat) -> str:
    """将统一文档格式枚举映射为五大输入族标识。"""
    if doc_format in (DocumentFormat.PDF, DocumentFormat.OFD):
        return "pdf_ofd"
    if doc_format in _IMAGE_FORMATS:
        return "image"
    if doc_format in _OFFICE_FORMATS:
        return "office_doc"
    if doc_format in _SPREADSHEET_FORMATS:
        return "spreadsheet"
    return "markup_text"


def _document_format_from_dom(dom: UnifiedDOM) -> DocumentFormat:
    """从原始 IR 的格式标识安全还原 ``DocumentFormat`` 枚举。"""
    try:
        return DocumentFormat(dom.doc_format)
    except ValueError:
        return DocumentFormat.TEXT


def _finalize_raw_dom(
    source: SourceRef,
    dom: UnifiedDOM,
    *,
    input_family: str,
    max_pages: int | None = None,
    extra_warnings: list[dict[str, Any]] | None = None,
) -> UnifiedDOM:
    """绑定来源与解码出处并统一校验页数预算，产出跨算子传递的 ``document_ir/v1`` 原始 IR。"""
    if max_pages is not None and len(dom.pages) > max_pages:
        raise CustomException(
            status_code=413,
            detail=f"文档页数 {len(dom.pages)} 超出算子上限 {max_pages}",
            custom_code=41301,
        )

    if extra_warnings:
        dom.warnings.extend(extra_warnings)
    return bind_document_ir_source(dom, source=source, input_family=input_family)


def _decode_pdf_ofd_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
) -> UnifiedDOM:
    """执行 PDF 与 OFD 输入族的安全校验与原始 2D IR 解码。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if doc_format == DocumentFormat.OFD:
        _validate_zip_safety(source.raw_bytes)
        try:
            dom = decode_ofd(source.raw_bytes)
        except CustomException:
            raise
        except Exception as exc:
            raise CustomException(
                status_code=422,
                detail="ERR_CORRUPT_OFD: OFD 容器结构损坏或包含非法 XML",
                custom_code=42204,
            ) from exc
    elif doc_format == DocumentFormat.PDF:
        _validate_pdf_structure(source.raw_bytes)
        try:
            dom = decode_pdf(source.raw_bytes)
        except CustomException:
            raise
        except Exception as exc:
            raise CustomException(
                status_code=422,
                detail="ERR_CORRUPT_PDF: PDF 对象流损坏，无法解析",
                custom_code=42204,
            ) from exc
    else:
        if source.raw_bytes.startswith(_ZIP_SIGNATURES):
            _validate_zip_safety(source.raw_bytes)
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_PDF: 无法按 PDF/OFD 格式解码（识别类型: {doc_format.value}）",
            custom_code=42204,
        )

    if dom.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )
    return _finalize_raw_dom(source, dom, input_family="pdf_ofd", max_pages=max_pages)


def _decode_image_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
) -> UnifiedDOM:
    """执行 PNG/JPEG/多页 TIFF/GIF 图像族解码并保留逐页位图与质量探针元数据。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)
    if doc_format not in _IMAGE_FORMATS:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_IMAGE: 不支持或已损坏的图像格式（识别类型: {doc_format.value}）",
            custom_code=42204,
        )
    _validate_image_magic(source.raw_bytes, doc_format)
    try:
        dom = decode_image(source.raw_bytes, doc_format, filename=source.filename)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_IMAGE: {doc_format.value.upper()} 图像解码失败或字节流损坏",
            custom_code=42204,
        ) from exc

    red_seal_pages = [page.page_no for page in dom.pages if page.has_red_seal]
    deskew_pages = [{"page_no": page.page_no, "skew_angle": page.skew_angle} for page in dom.pages if page.needs_deskew]
    metrics: dict[str, Any] = dict(dom.metrics)
    metrics.update(
        {
            "red_seal_pages": red_seal_pages,
            "deskew_pages": deskew_pages,
            "page_skew_angles": {page.page_no: page.skew_angle for page in dom.pages},
            "needs_deskew": bool(deskew_pages),
        },
    )
    dom.metrics = metrics
    return _finalize_raw_dom(source, dom, input_family="image", max_pages=max_pages)


def _decode_office_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
) -> UnifiedDOM:
    """执行微软 Office 六格式的 ``office-oxide`` 单轨解码与容器/加密/损坏校验。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if source.raw_bytes.startswith(_ZIP_SIGNATURES):
        _validate_zip_safety(source.raw_bytes)
    if doc_format not in _OFFICE_FORMATS:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_OFFICE: 无法按 Office 格式解码（识别类型: {doc_format.value}）",
            custom_code=42204,
        )
    try:
        dom = decode_office(source.raw_bytes, doc_format)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_OFFICE: {doc_format.value.upper()} 文档结构损坏或包含非法内容",
            custom_code=42204,
        ) from exc

    if dom.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )
    return _finalize_raw_dom(source, dom, input_family="office_doc", max_pages=max_pages)


def _apply_sheet_row_budget(
    dom: UnifiedDOM,
    max_rows_per_sheet: int,
) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
    """按单工作表行数预算裁剪超长 ``TableGrid`` 并生成截断告警，保持显式合并拓扑无损。"""
    truncation_warnings: list[dict[str, Any]] = []
    affected_pages: set[int] = set()
    for node in dom.root_nodes:
        grid = node.table_grid
        if node.kind != "table" or grid is None or grid.num_rows <= max_rows_per_sheet:
            continue
        original_rows = grid.num_rows
        truncated = grid.truncate_rows(max_rows_per_sheet)
        if truncated is None:
            continue
        node.table_grid = truncated
        node.text = "\n".join(" | ".join(row) for row in truncated.to_expanded_rows())
        sheet_label = node.title or f"Sheet{node.page_no}"
        affected_pages.add(node.page_no)
        truncation_warnings.append(
            {
                "code": "SHEET_ROW_BUDGET_TRUNCATED",
                "page_no": node.page_no,
                "sheet": sheet_label,
                "original_rows": original_rows,
                "kept_rows": max_rows_per_sheet,
                "message": f"工作表 {sheet_label} 共 {original_rows} 行，超出预算 {max_rows_per_sheet} 行并已截断",
            },
        )
    if not truncation_warnings:
        return dom, []

    for page in dom.pages:
        if page.page_no not in affected_pages:
            continue
        parts: list[str] = []
        for node in dom.root_nodes:
            if node.page_no != page.page_no or node.layer != ContentLayer.BODY:
                continue
            if node.kind == "heading" and node.title.strip():
                parts.append(node.title.strip())
            if node.text.strip():
                parts.append(node.text.strip())
        page.raw_text = "\n".join(parts)
        page.visible_char_count = len(_WHITESPACE_PATTERN.sub("", page.raw_text))
    return dom, truncation_warnings


def _decode_sheet_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_rows_per_sheet: int,
) -> UnifiedDOM:
    """执行电子表格族解码：XLSX/XLS 走 office-oxide，XLSB/ODS 走 python-calamine，CSV 走标准库。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if source.raw_bytes.startswith(_ZIP_SIGNATURES):
        _validate_zip_safety(source.raw_bytes)
    if doc_format not in _SPREADSHEET_FORMATS:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_SPREADSHEET: 无法按表格格式解码（识别类型: {doc_format.value}）",
            custom_code=42204,
        )
    try:
        if doc_format in (DocumentFormat.XLSX, DocumentFormat.XLS):
            dom = decode_office(source.raw_bytes, doc_format, max_rows_per_sheet=max_rows_per_sheet)
        elif doc_format in (DocumentFormat.XLSB, DocumentFormat.ODS):
            dom = decode_spreadsheet(source.raw_bytes, doc_format, max_rows_per_sheet=max_rows_per_sheet)
        else:
            dom = decode_csv(source.raw_bytes, max_rows_per_sheet=max_rows_per_sheet)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_SPREADSHEET: {doc_format.value.upper()} 工作簿结构损坏或解析失败",
            custom_code=42204,
        ) from exc

    if dom.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 工作簿，请先解除密码保护",
            custom_code=42202,
        )
    bounded_dom, row_warnings = _apply_sheet_row_budget(dom, max_rows_per_sheet)
    return _finalize_raw_dom(
        source,
        bounded_dom,
        input_family="spreadsheet",
        extra_warnings=row_warnings,
    )


def _normalize_text_encoding(raw_bytes: bytes, encoding_fallback: str) -> bytes:
    """按 UTF-8 优先与配置回退字符集解码并规范化为 UTF-8 字节流。"""
    try:
        raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        decoded_text = raw_bytes.decode(encoding_fallback, errors="replace")
        return decoded_text.encode("utf-8")
    return raw_bytes


def _decode_universal_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
    max_rows_per_sheet: int,
    encoding_fallback: str = "gb18030",
) -> UnifiedDOM:
    """跨五大输入族自动识别格式并派发至对应家族解码器输出统一 2D 原始 IR。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if doc_format in (DocumentFormat.PDF, DocumentFormat.OFD):
        return _decode_pdf_ofd_to_dom(source, max_input_bytes=max_input_bytes, max_pages=max_pages)
    if doc_format in _IMAGE_FORMATS:
        return _decode_image_to_dom(source, max_input_bytes=max_input_bytes, max_pages=max_pages)
    if doc_format in _OFFICE_FORMATS:
        return _decode_office_to_dom(source, max_input_bytes=max_input_bytes, max_pages=max_pages)
    if doc_format in _SPREADSHEET_FORMATS:
        return _decode_sheet_to_dom(source, max_input_bytes=max_input_bytes, max_rows_per_sheet=max_rows_per_sheet)

    normalized_bytes = _normalize_text_encoding(source.raw_bytes, encoding_fallback)
    dom = decode_html(normalized_bytes) if doc_format == DocumentFormat.HTML else decode_text_or_markdown(normalized_bytes, doc_format)
    return _finalize_raw_dom(source, dom, input_family="markup_text", max_pages=max_pages)


def _decode_text_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    encoding_fallback: str,
) -> UnifiedDOM:
    """解码 HTML/Markdown/TXT 文本族；若传入其他二进制格式则派发通用解码器。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)
    if doc_format not in _MARKUP_TEXT_FORMATS:
        return _decode_universal_to_dom(
            source,
            max_input_bytes=max_input_bytes,
            max_pages=None,
            max_rows_per_sheet=_DEFAULT_MAX_ROWS_PER_SHEET,
            encoding_fallback=encoding_fallback,
        )

    normalized_bytes = _normalize_text_encoding(source.raw_bytes, encoding_fallback)
    dom = decode_html(normalized_bytes) if doc_format == DocumentFormat.HTML else decode_text_or_markdown(normalized_bytes, doc_format)
    return _finalize_raw_dom(source, dom, input_family="markup_text")


def _sniff_image_mime(image_bytes: bytes) -> str:
    """按图像字节魔数推断 MIME 类型。"""
    if image_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if image_bytes.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if image_bytes.startswith((b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")):
        return "image/tiff"
    if image_bytes.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(image_bytes) >= 12 and image_bytes[:4] == b"RIFF" and image_bytes[8:12] == b"WEBP":
        return "image/webp"
    return "image/png"


def _rasterize_pdf_page_png(raw_pdf_bytes: bytes, page_no: int, *, dpi: int = 150) -> bytes | None:
    """使用 ``pypdfium2`` 按需将指定 PDF 单页光栅化为 PNG 字节流，避免把整本 PDF 传给视觉模型。"""
    if not raw_pdf_bytes or page_no < 1:
        return None
    try:
        return render_pdf_page_png(raw_pdf_bytes, page_no, dpi=dpi)
    except Exception:  # noqa: BLE001
        return None


def _build_page_vision_payload(page: DocumentPage, dom: UnifiedDOM) -> tuple[bytes, str]:
    """构造传入视觉解析提供方的单页图像字节流与 MIME 类型（PDF 缺失页图时惰性光栅化为 PNG）。"""
    if isinstance(page.image_bytes, (bytes, bytearray)) and len(page.image_bytes) > 0:
        raw_image = bytes(page.image_bytes)
        page_mime = page.image_mime_type.strip() if page.image_mime_type.strip() else _sniff_image_mime(raw_image)
        return raw_image, page_mime

    doc_format = _document_format_from_dom(dom)
    source = dom.source
    if doc_format == DocumentFormat.PDF and source is not None and source.raw_bytes:
        rendered_png = _rasterize_pdf_page_png(source.raw_bytes, page.page_no, dpi=150)
        if rendered_png:
            page.image_bytes = rendered_png
            page.image_mime_type = "image/png"
            return rendered_png, "image/png"

    page_mime = _IMAGE_MIME_BY_FORMAT.get(doc_format) or (source.mime_type if source is not None else "") or "image/png"
    return (source.raw_bytes if source is not None else b""), page_mime


def _vision_block_to_dom_node(
    block: Any,
    *,
    page_no: int,
    index: int,
    precision: BBoxPrecision,
) -> DOMNode:
    """将视觉提供方 ``VisionBlock`` 契约映射为统一 2D ``DOMNode``（含显式 ``TableGrid``）。"""
    kind = str(getattr(block, "kind", "") or "paragraph")
    layer = ContentLayer.FURNITURE if kind == "furniture" else ContentLayer.BODY
    raw_bbox = getattr(block, "bbox", None)
    has_bbox = isinstance(raw_bbox, list) and len(raw_bbox) == 4
    bbox = [int(v) for v in raw_bbox] if has_bbox and raw_bbox is not None else [0, 0, 1000, 1000]
    body_bbox = list(bbox) if has_bbox else None
    raw_group_bbox = getattr(block, "group_bbox", None)
    group_bbox = [int(v) for v in raw_group_bbox] if isinstance(raw_group_bbox, list) and len(raw_group_bbox) == 4 else None
    raw_polygon = getattr(block, "polygon", None)
    polygon = (
        [[int(pt[0]), int(pt[1])] for pt in raw_polygon if isinstance(pt, list) and len(pt) == 2]
        if isinstance(raw_polygon, list) and len(raw_polygon) >= 3
        else None
    )

    title = str(getattr(block, "title", "") or "")
    rows = getattr(block, "table_rows", None)
    span_meta = getattr(block, "table_span_meta", None)
    raw_html = str(getattr(block, "html", "") or "")
    table_grid: TableGrid | None = None
    if kind == "table" or rows or raw_html:
        table_grid = table_grid_from_rows_and_meta(rows, span_meta, title=title)
        if table_grid is None and raw_html:
            table_grid = parse_html_table_to_grid(raw_html, title=title)

    meta: dict[str, Any] = {"confidence": float(getattr(block, "confidence", 0.9) or 0.0)}
    raw_angle = getattr(block, "angle", None)
    if isinstance(raw_angle, int):
        meta["angle"] = raw_angle
    if bool(getattr(block, "failed", False)):
        meta["failed"] = True

    return DOMNode(
        node_id=f"vision-p{page_no}-{index}",
        parent_id=None,
        kind=kind,
        title=title,
        text=str(getattr(block, "text", "") or ""),
        level=int(getattr(block, "level", 0) or 0),
        layer=layer,
        page_no=page_no,
        bbox=bbox,
        body_bbox=body_bbox,
        group_bbox=group_bbox,
        polygon=polygon,
        precision=precision,
        table_grid=table_grid,
        meta=meta,
    )


def _vision_page_result_to_resolved(vision_result: VisionPageResult) -> VisionResolvedPage:
    """将结构化 2D ``VisionPageResult`` 转换为窗口运行器消费的 ``VisionResolvedPage``（统一 DOMNode 节点）。"""
    nodes = [
        _vision_block_to_dom_node(
            block,
            page_no=vision_result.page_no,
            index=idx,
            precision=vision_result.bbox_precision,
        )
        for idx, block in enumerate(vision_result.blocks, start=1)
    ]
    return VisionResolvedPage(
        page_no=vision_result.page_no,
        text=vision_result.plain_text(),
        tables=[blk.table_rows for blk in vision_result.table_blocks() if blk.table_rows],
        nodes=nodes,
        bbox_precision=vision_result.bbox_precision,
        degraded=vision_result.degraded,
        provider_kind=vision_result.provider_kind.value,
        cached=vision_result.cached,
        confidence=float(vision_result.confidence),
    )


def _build_vision_resolver_kwargs(
    resolver: Callable[..., Any],
    *,
    prefer_layout: bool,
    model_ver: str,
    has_red_seal: bool = False,
    needs_deskew: bool = False,
) -> dict[str, Any]:
    """按视觉回调签名构造可选的 ``prefer_layout``、``model_ver`` 与探针提示关键字参数。"""
    kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(resolver)
    except (TypeError, ValueError):
        return kwargs
    has_var_kw = any(param.kind == inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values())
    if has_var_kw or "prefer_layout" in sig.parameters:
        kwargs["prefer_layout"] = prefer_layout
    if has_var_kw or "model_ver" in sig.parameters:
        kwargs["model_ver"] = model_ver
    if has_red_seal and (has_var_kw or "has_red_seal" in sig.parameters):
        kwargs["has_red_seal"] = True
    if needs_deskew and (has_var_kw or "needs_deskew" in sig.parameters):
        kwargs["needs_deskew"] = True
    return kwargs


async def _invoke_heartbeat_callback(
    callback: Callable[..., Any] | None,
    checkpoint: dict[str, Any],
) -> None:
    """在窗口或批次边界安全触发租约心跳续期或检查点回调（兼容无参/单参与同步/异步回调）。"""
    if callback is None:
        return
    accepts_arg = True
    try:
        sig = inspect.signature(callback)
        positional_params = [
            param for param in sig.parameters.values() if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(param.kind == inspect.Parameter.VAR_POSITIONAL for param in sig.parameters.values())
        if not positional_params and not has_varargs:
            accepts_arg = False
    except (TypeError, ValueError):
        accepts_arg = True

    result = callback(checkpoint) if accepts_arg else callback()
    if inspect.isawaitable(result):
        await result


def _probe_document_dom(
    dom: UnifiedDOM,
    *,
    bad_char_threshold: float = 0.03,
    min_cjk_coverage: float = 0.55,
    shell_scan_min_chars: int = 30,
) -> UnifiedDOM:
    """对原始 2D IR 逐页执行 CMap 乱码检测与壳套图扫描页识别并写入页探针报告。"""
    total_pages = len(dom.pages)
    digital_pages = 0
    scan_pages = 0
    garbled_pages = 0
    total_doc_visible_chars = sum(len(_WHITESPACE_PATTERN.sub("", page.raw_text)) for page in dom.pages)
    pages_with_figures = {
        node.page_no for node in dom.root_nodes if node.kind == "figure" and node.layer == ContentLayer.BODY and str(node.meta.get("asset_id") or "").strip()
    }

    for page in dom.pages:
        visible_chars = len(_WHITESPACE_PATTERN.sub("", page.raw_text))
        page.visible_char_count = visible_chars
        _, bad_ratio, cjk_cov = probe_text_garbled(page.raw_text)
        cjk_count = sum(1 for ch in page.raw_text if 0x4E00 <= ord(ch) <= 0x9FFF)
        is_garbled = bad_ratio >= bad_char_threshold or (cjk_count >= 6 and cjk_cov < min_cjk_coverage)

        # 数字 Office 文档中的纯附图页（已拆出独立 figure 节点）由 Level B 元素级视觉逐图解析，避免把整份 DOCX ZIP 当页面图送入视觉网关。
        has_extracted_figures = page.page_no in pages_with_figures
        is_digital_office_figure_page = (
            dom.input_family == "office_doc" and total_doc_visible_chars >= shell_scan_min_chars and (has_extracted_figures or page.image_bytes is None)
        )

        if (
            not page.is_scan_page
            and not is_digital_office_figure_page
            and dom.input_family in ("office_doc", "pdf_ofd")
            and visible_chars < shell_scan_min_chars
            and (dom.media_count > 0 or page.image_bytes is not None)
        ):
            page.is_scan_page = True

        needs_vision = page.is_scan_page or is_garbled
        page.probe = PageProbeReport(
            page_no=page.page_no,
            visible_chars=visible_chars,
            bad_char_ratio=bad_ratio,
            cjk_coverage=cjk_cov,
            is_garbled=is_garbled,
            needs_vision=needs_vision,
            has_red_seal=page.has_red_seal,
        )

        if page.is_scan_page:
            scan_pages += 1
        elif is_garbled:
            garbled_pages += 1
        else:
            digital_pages += 1

    dom.probed = True
    dom.metrics["total_pages"] = total_pages
    dom.metrics["digital_pages"] = digital_pages
    dom.metrics["scan_pages"] = scan_pages
    dom.metrics["garbled_pages"] = garbled_pages
    return dom


def _format_vision_tables_markdown(tables: Sequence[list[list[str]]]) -> str:
    """将视觉解析返回的二维表格列表渲染为 Markdown 表格文本片段。"""
    fragments: list[str] = []
    for table in tables:
        cleaned_rows = [[str(cell).strip() for cell in row] for row in table if row and any(str(cell).strip() for cell in row)]
        if not cleaned_rows:
            continue
        col_count = max(len(row) for row in cleaned_rows)
        padded = [row + [""] * (col_count - len(row)) for row in cleaned_rows]
        lines = [
            "| " + " | ".join(padded[0]) + " |",
            "| " + " | ".join("---" for _ in range(col_count)) + " |",
        ]
        lines.extend("| " + " | ".join(row) + " |" for row in padded[1:])
        fragments.append("\n".join(lines))
    return "\n\n".join(fragments)


def _merge_caller_tags(dom: UnifiedDOM, caller_tags: list[str] | None) -> None:
    """将调用方透传的动态维度标签合入 UnifiedDOM 标签字典（完整保留自定义维度名）。"""
    if not caller_tags:
        return
    for raw_tag in caller_tags:
        cleaned = raw_tag.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            raw_dim, raw_val = cleaned.split(":", 1)
            dimension = raw_dim.strip() or TagDimension.ORG_DOMAIN.value
            value = raw_val.strip()
        else:
            dimension = TagDimension.ORG_DOMAIN.value
            value = cleaned
        if not value:
            continue
        bucket = dom.tags.setdefault(dimension, [])
        if value not in bucket:
            bucket.append(value)


def _normalize_furniture_key(text: str) -> str:
    """对短段落文本执行空白折叠与数字归一化以识别跨页重复页眉页脚。"""
    collapsed = _WHITESPACE_PATTERN.sub(" ", text.strip())
    return _DIGIT_NORM_PATTERN.sub("#", collapsed)


def _collect_existing_node_ids(nodes: list[DOMNode]) -> set[str]:
    """遍历收集 DOM 树内已使用的全部节点标识。"""
    ids: set[str] = set()

    def _walk(items: list[DOMNode]) -> None:
        for node in items:
            ids.add(node.node_id)
            if node.children:
                _walk(node.children)

    _walk(nodes)
    return ids


def _demote_running_furniture(
    dom: UnifiedDOM,
    *,
    min_repeat_pages: int,
) -> int:
    """将跨多页重复出现的短页眉/页脚正文段落降级至 ``ContentLayer.FURNITURE`` 层。"""
    pages_by_norm: dict[str, set[int]] = {}

    def _scan(nodes: list[DOMNode]) -> None:
        for node in nodes:
            if node.layer == ContentLayer.BODY and node.kind == "paragraph":
                stripped = node.text.strip()
                if stripped:
                    if "\n" not in stripped and len(stripped) <= _FURNITURE_MAX_CHARS:
                        norm = _normalize_furniture_key(stripped)
                        if norm:
                            pages_by_norm.setdefault(norm, set()).add(node.page_no)
                    else:
                        lines = [line.strip() for line in stripped.splitlines() if line.strip()]
                        if lines:
                            for edge_line in (lines[0], lines[-1]):
                                if len(edge_line) <= _FURNITURE_MAX_CHARS:
                                    norm = _normalize_furniture_key(edge_line)
                                    if norm:
                                        pages_by_norm.setdefault(norm, set()).add(node.page_no)
            if node.children:
                _scan(node.children)

    _scan(dom.root_nodes)
    repeating_keys = {key for key, pages in pages_by_norm.items() if len(pages) >= min_repeat_pages}
    if not repeating_keys:
        return 0

    used_ids = _collect_existing_node_ids(dom.root_nodes)
    synth_counter = 1
    demoted_count = 0

    def _next_furniture_id() -> str:
        nonlocal synth_counter
        while f"nf{synth_counter}" in used_ids:
            synth_counter += 1
        candidate = f"nf{synth_counter}"
        used_ids.add(candidate)
        synth_counter += 1
        return candidate

    def _rewrite_list(nodes: list[DOMNode]) -> list[DOMNode]:
        nonlocal demoted_count
        rewritten: list[DOMNode] = []
        for node in nodes:
            if node.children:
                node.children = _rewrite_list(node.children)

            if node.layer == ContentLayer.BODY and node.kind == "paragraph":
                stripped = node.text.strip()
                if stripped and "\n" not in stripped and len(stripped) <= _FURNITURE_MAX_CHARS:
                    if _normalize_furniture_key(stripped) in repeating_keys:
                        node.layer = ContentLayer.FURNITURE
                        demoted_count += 1
                    rewritten.append(node)
                    continue

                if stripped and "\n" in stripped:
                    lines = [line.strip() for line in stripped.splitlines() if line.strip()]
                    leading_furniture: list[str] = []
                    trailing_furniture: list[str] = []

                    while lines and len(lines[0]) <= _FURNITURE_MAX_CHARS and _normalize_furniture_key(lines[0]) in repeating_keys:
                        leading_furniture.append(lines.pop(0))
                    while lines and len(lines[-1]) <= _FURNITURE_MAX_CHARS and _normalize_furniture_key(lines[-1]) in repeating_keys:
                        trailing_furniture.insert(0, lines.pop())

                    if leading_furniture or trailing_furniture:
                        if not lines:
                            node.layer = ContentLayer.FURNITURE
                            demoted_count += len(leading_furniture) + len(trailing_furniture)
                            rewritten.append(node)
                            continue

                        for furn_text in leading_furniture:
                            rewritten.append(
                                DOMNode(
                                    node_id=_next_furniture_id(),
                                    parent_id=node.parent_id,
                                    kind="paragraph",
                                    title="",
                                    text=furn_text,
                                    level=node.level,
                                    layer=ContentLayer.FURNITURE,
                                    page_no=node.page_no,
                                    bbox=list(node.bbox),
                                    precision=node.precision,
                                ),
                            )
                            demoted_count += 1

                        node.text = "\n".join(lines)
                        rewritten.append(node)

                        for furn_text in trailing_furniture:
                            rewritten.append(
                                DOMNode(
                                    node_id=_next_furniture_id(),
                                    parent_id=node.parent_id,
                                    kind="paragraph",
                                    title="",
                                    text=furn_text,
                                    level=node.level,
                                    layer=ContentLayer.FURNITURE,
                                    page_no=node.page_no,
                                    bbox=list(node.bbox),
                                    precision=node.precision,
                                ),
                            )
                            demoted_count += 1
                        continue

            rewritten.append(node)
        return rewritten

    dom.root_nodes = _rewrite_list(dom.root_nodes)
    return demoted_count


def _rows_equal(row_a: Sequence[str], row_b: Sequence[str]) -> bool:
    """判断两行表格单元格内容在去除首尾空白后是否完全一致。"""
    if len(row_a) != len(row_b):
        return False
    return all(a.strip() == b.strip() for a, b in zip(row_a, row_b, strict=True))


def _table_grid_from_rows(rows: Sequence[Sequence[str]], *, page_no: int, title: str = "") -> TableGrid | None:
    """将二维字符串行矩阵构造为带显式单元格拓扑的 ``TableGrid``。"""
    cleaned = [[str(cell) for cell in row] for row in rows if isinstance(row, (list, tuple))]
    if not cleaned:
        return None
    num_cols = max((len(row) for row in cleaned), default=0)
    if num_cols <= 0:
        return None
    padded = [row + [""] * (num_cols - len(row)) for row in cleaned]
    specs = tuple(
        TableCellSpec(
            row=row_idx,
            col=col_idx,
            row_span=1,
            col_span=1,
            text=cell,
            is_header=row_idx == 0,
        )
        for row_idx, row in enumerate(padded)
        for col_idx, cell in enumerate(row)
    )
    return TableGrid(
        num_rows=len(padded),
        num_cols=num_cols,
        cells=specs,
        title=title,
        row_pages=tuple([page_no] * len(padded)),
    )


def _stitch_cross_page_tables(dom: UnifiedDOM) -> int:
    """在相邻连续页间基于 ``TableGrid.append_grid`` 拼接续表并剥离重复表头。"""
    stitched_count = 0

    def _stitch_list(nodes: list[DOMNode]) -> list[DOMNode]:
        nonlocal stitched_count
        result: list[DOMNode] = []
        active_table: DOMNode | None = None
        active_last_page = 0
        active_dirty = False

        def _flush_active_table() -> None:
            nonlocal active_dirty
            if active_dirty and active_table is not None and active_table.table_grid is not None:
                active_table.text = "\n".join(" | ".join(row) for row in active_table.table_grid.to_expanded_rows())
            active_dirty = False

        for node in nodes:
            if node.children:
                node.children = _stitch_list(node.children)

            if node.layer != ContentLayer.BODY:
                result.append(node)
                continue

            if node.kind == "table" and node.table_grid is not None:
                active_grid = active_table.table_grid if active_table is not None else None
                if active_table is not None and active_grid is not None and active_last_page <= node.page_no <= active_last_page + 1:
                    prev_header = active_grid.header_row_expanded()
                    next_header = node.table_grid.header_row_expanded()
                    repeats_header = bool(prev_header and next_header and _rows_equal(prev_header, next_header))
                    is_continuation_title = node.title.strip().startswith("续表")
                    if prev_header and next_header and (is_continuation_title or repeats_header):
                        active_table.table_grid = active_grid.append_grid(
                            node.table_grid,
                            skip_leading_rows=1 if repeats_header else 0,
                            page_no=node.page_no,
                        )
                        active_dirty = True
                        active_last_page = node.page_no
                        stitched_count += 1
                        continue

                _flush_active_table()
                active_table = node
                active_last_page = node.page_no
                result.append(node)
            else:
                _flush_active_table()
                active_table = None
                result.append(node)

        _flush_active_table()
        return result

    dom.root_nodes = _stitch_list(dom.root_nodes)
    return stitched_count


def _split_kv_headers_in_dom(dom: UnifiedDOM) -> int:
    """将尚未拆分的顶部 2 列键值表头与多列明细表解耦为 ``kv_header`` 与剩余 ``TableGrid``。"""
    split_count = 0

    def _walk(nodes: list[DOMNode]) -> None:
        nonlocal split_count
        for node in nodes:
            grid = node.table_grid
            if node.kind == "table" and node.kv_header is None and grid is not None:
                kv_header, sliced = split_kv_header_and_detail_grid(grid)
                if kv_header and sliced is not grid:
                    node.kv_header = kv_header
                    node.table_grid = sliced
                    node.text = "\n".join(" | ".join(row) for row in sliced.to_expanded_rows())
                    split_count += 1
            if node.children:
                _walk(node.children)

    _walk(dom.root_nodes)
    return split_count


def _normalize_heading_levels(dom: UnifiedDOM) -> int:
    """修复跳级标题（如根节点直接为 level=3 或父子标题跨级跳跃）。"""
    normalized_count = 0

    def _walk(nodes: list[DOMNode], parent_heading_level: int) -> None:
        nonlocal normalized_count
        prev_sibling_level = 0
        for node in nodes:
            if node.kind == "heading":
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


def _recompute_body_total_tokens(dom: UnifiedDOM) -> int:
    """仅统计 ``ContentLayer.BODY`` 层节点的 Token 总量并更新 ``UnifiedDOM.total_tokens``。"""
    text_parts: list[str] = []

    def _walk(nodes: list[DOMNode]) -> None:
        for node in nodes:
            if node.layer == ContentLayer.BODY:
                if node.kind == "heading" and node.title.strip():
                    text_parts.append(node.title.strip())
                if node.text.strip():
                    text_parts.append(node.text.strip())
            if node.children:
                _walk(node.children)

    _walk(dom.root_nodes)
    combined = "\n".join(text_parts)
    dom.total_tokens = len(_TOKEN_ESTIMATE_PATTERN.findall(combined))
    return dom.total_tokens


def _compute_bundle_sha256(dom: UnifiedDOM, chunks: Sequence[ChunkRecord]) -> str:
    """基于规范化 DOM 元数据与有序切块摘要计算确定性索引包 SHA-256。"""
    payload = {
        "doc_title": dom.doc_title,
        "std_series_key": dom.std_series_key,
        "std_year": dom.std_year,
        "total_tokens": int(dom.total_tokens),
        "chunks": [
            {
                "chunk_uid": chunk.chunk_uid,
                "chunk_index": chunk.chunk_index,
                "node_id": chunk.node_id,
                "text_sha256": hashlib.sha256(chunk.chunk_text.encode("utf-8")).hexdigest(),
            }
            for chunk in chunks
        ],
    }
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _coerce_source_ref(node_input: Any) -> SourceRef:
    """从算子输入中提取只读 ``SourceRef``，兼容旧版字典包装形态。"""
    if isinstance(node_input, SourceRef):
        return node_input
    if isinstance(node_input, dict) and isinstance(node_input.get("source"), SourceRef):
        return node_input["source"]
    raise CustomException(
        status_code=500,
        detail="解码算子缺少合法的 SourceRef 输入",
        custom_code=50023,
    )


def _coerce_document_dom(node_input: Any) -> UnifiedDOM:
    """从算子输入中提取 ``UnifiedDOM`` 原始 IR；仅在明确传入 ``SourceRef`` 时执行通用解码。"""
    if isinstance(node_input, UnifiedDOM):
        return node_input
    source = _coerce_source_ref(node_input)
    dom = decode_document(source.filename, source.raw_bytes, mime_type=source.mime_type)
    return _finalize_raw_dom(
        source,
        dom,
        input_family=_family_for_format(_document_format_from_dom(dom)),
    )


def build_ingest_handlers(
    *,
    doc_title: str,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    vision_policy: str = "strict",
    caller_tags: list[str] | None = None,
    vision_resolver: PageVisionResolver | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    window_budget: WindowBudgetConfig | None = None,
    on_window_checkpoint: WindowCheckpointSink | None = None,
    save_window_checkpoint: WindowCheckpointSaver | None = None,
    load_latest_window_checkpoint: WindowCheckpointLoader | None = None,
    is_cancelled: CancelCheckCallback | None = None,
) -> dict[str, Callable[..., Any]]:
    """构造全部版本化入库解析算子的可执行处理函数映射表。

    Args:
        doc_title: 文档标题，供 DOM 组装阶段作为主标题回退。
        tenant_id: 租户唯一标识。
        kb_id: 知识库唯一标识。
        doc_uid: 文档全局唯一标识。
        doc_version: 目标文档版本号。
        build_uid: 本次隔离构建唯一标识。
        vision_policy: 混合扫描页默认策略（``strict`` 或 ``allow_partial``）。
        caller_tags: 调用方透传标签列表。
        vision_resolver: 可选异步单页视觉解析回调。
        vision_registry: 可选视觉提供方注册中心（未提供 ``vision_resolver`` 时直接调用）。
        window_budget: 可选窗口预算覆盖配置（优先于算子默认窗口参数）。
        on_window_checkpoint: 可选异步窗口摘要检查点持久化回调。
        save_window_checkpoint: 可选窗口状态检查点持久化回调 ``(window_idx, state_payload)``。
        load_latest_window_checkpoint: 可选最新窗口状态检查点加载回调，用于断点续跑。
        is_cancelled: 可选协作取消检测回调，在窗口边界安全中止解析。

    Returns:
        ``op_id`` 到处理函数 ``(node_input, params, context) -> Any`` 的映射字典。
    """

    def _handle_pdf_decode(
        node_input: SourceRef,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        del context
        source = _coerce_source_ref(node_input)
        return _decode_pdf_ofd_to_dom(
            source,
            max_input_bytes=int(params.get("max_input_bytes", _DEFAULT_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", _DEFAULT_MAX_PAGES)),
        )

    def _handle_image_decode(
        node_input: SourceRef,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        del context
        source = _coerce_source_ref(node_input)
        return _decode_image_to_dom(
            source,
            max_input_bytes=int(params.get("max_input_bytes", _DEFAULT_IMAGE_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", _DEFAULT_IMAGE_MAX_PAGES)),
        )

    def _handle_office_decode(
        node_input: SourceRef,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        del context
        source = _coerce_source_ref(node_input)
        return _decode_office_to_dom(
            source,
            max_input_bytes=int(params.get("max_input_bytes", _DEFAULT_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", _DEFAULT_MAX_PAGES)),
        )

    def _handle_sheet_decode(
        node_input: SourceRef,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        del context
        source = _coerce_source_ref(node_input)
        return _decode_sheet_to_dom(
            source,
            max_input_bytes=int(params.get("max_input_bytes", _DEFAULT_MAX_INPUT_BYTES)),
            max_rows_per_sheet=int(params.get("max_rows_per_sheet", _DEFAULT_MAX_ROWS_PER_SHEET)),
        )

    def _handle_text_decode(
        node_input: SourceRef,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        del context
        source = _coerce_source_ref(node_input)
        return _decode_text_to_dom(
            source,
            max_input_bytes=int(params.get("max_input_bytes", _DEFAULT_TEXT_MAX_INPUT_BYTES)),
            encoding_fallback=str(params.get("encoding_fallback", "gb18030")),
        )

    def _handle_doc_decode(
        node_input: SourceRef,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        del context
        source = _coerce_source_ref(node_input)
        return _decode_universal_to_dom(
            source,
            max_input_bytes=int(params.get("max_input_bytes", _DEFAULT_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", _DEFAULT_MAX_PAGES)),
            max_rows_per_sheet=int(params.get("max_rows_per_sheet", _DEFAULT_MAX_ROWS_PER_SHEET)),
        )

    def _handle_page_probe(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        dom = _coerce_document_dom(node_input)
        probed_dom = _probe_document_dom(
            dom,
            bad_char_threshold=float(params.get("bad_char_threshold", 0.03)),
            min_cjk_coverage=float(params.get("min_cjk_coverage", 0.55)),
            shell_scan_min_chars=int(params.get("shell_scan_min_chars", 30)),
        )
        context["_probe_metrics"] = {
            "total_pages": probed_dom.metrics.get("total_pages", 0),
            "digital_pages": probed_dom.metrics.get("digital_pages", 0),
            "scan_pages": probed_dom.metrics.get("scan_pages", 0),
            "garbled_pages": probed_dom.metrics.get("garbled_pages", 0),
        }
        return probed_dom

    async def _handle_vision_resolve(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        effective_is_cancelled = is_cancelled if is_cancelled is not None else context.get("is_cancelled")
        await check_run_cancelled(effective_is_cancelled, stage="vision.resolve.start")
        dom = _coerce_document_dom(node_input)
        if not dom.probed:
            _probe_document_dom(dom)

        effective_budget = (
            window_budget
            if window_budget is not None
            else WindowBudgetConfig(
                max_window_pages=int(params.get("window_pages", 32)),
                max_window_bytes=int(params.get("max_window_bytes", 8_388_608)),
                max_window_pixels=int(params.get("max_window_pixels", 64_000_000)),
            )
        )
        nodes_by_page: dict[int, list[DOMNode]] = {}
        for raw_node in dom.root_nodes:
            nodes_by_page.setdefault(raw_node.page_no, []).append(raw_node)
        plans = plan_page_windows(dom.pages, effective_budget, nodes_by_page=nodes_by_page)
        dom.window_plans = [
            {
                "window_index": plan.window_index,
                "page_start": plan.page_start,
                "page_end": plan.page_end,
                "page_nos": list(plan.page_nos),
                "est_bytes": plan.est_bytes,
                "est_pixels": plan.est_pixels,
                "shrink_reason": plan.shrink_reason,
            }
            for plan in plans
        ]

        resumed_page_end = 0
        effective_loader = load_latest_window_checkpoint if load_latest_window_checkpoint is not None else context.get("load_latest_window_checkpoint")
        if effective_loader is not None and callable(effective_loader):
            loaded_cp = await effective_loader()
            if isinstance(loaded_cp, dict):
                parsed_page_end = int(loaded_cp.get("page_end", 0) or 0)
                if parsed_page_end > 0:
                    resumed_page_end = parsed_page_end

        vision_needed_pages = [page for page in dom.pages if page.is_scan_page or (page.probe is not None and page.probe.needs_vision)]
        vision_needed_set = {page.page_no for page in vision_needed_pages}
        pages_by_no = {page.page_no: page for page in dom.pages}

        effective_policy = str(context.get("vision_policy") or vision_policy or "strict")
        mixed_missing = str(params.get("mixed_missing", "strict"))
        prefer_layout = bool(params.get("prefer_layout", False))
        model_ver = str(context.get("vision_model_ver") or context.get("model_ver") or "")
        allow_partial = effective_policy == "allow_partial" or mixed_missing in (
            "mark",
            "allow_partial",
        )
        heartbeat_cb = context.get("on_heartbeat") or context.get("on_window_checkpoint") or on_window_checkpoint

        active_resolver: Callable[..., Awaitable[VisionResolvedPage | None]] | None = None
        effective_registry: VisionProviderRegistry | None = None
        if vision_resolver is not None:
            active_resolver = cast(Callable[..., Awaitable[VisionResolvedPage | None]], vision_resolver)
        else:
            ctx_registry = context.get("vision_registry")
            active_registry = vision_registry if vision_registry is not None else (ctx_registry if isinstance(ctx_registry, VisionProviderRegistry) else None)
            effective_registry = active_registry
            if active_registry is not None and active_registry.is_available():

                async def _registry_resolver(
                    target_page_no: int,
                    target_page_bytes: bytes,
                    target_page_mime: str,
                    *,
                    prefer_layout: bool = False,
                    model_ver: str = "",
                    fade_red_seal: bool = False,
                    has_red_seal: bool = False,
                    needs_deskew: bool = False,
                ) -> VisionResolvedPage | None:
                    vision_result = await active_registry.parse_page_with_fallback(
                        target_page_bytes,
                        page_no=target_page_no,
                        mime_type=target_page_mime,
                        prefer_layout=prefer_layout,
                        model_ver=model_ver,
                        fade_red_seal=fade_red_seal,
                        has_red_seal=has_red_seal,
                        needs_deskew=needs_deskew,
                    )
                    return _vision_page_result_to_resolved(vision_result)

                active_resolver = _registry_resolver

        vision_pages_total = len(vision_needed_pages)
        resolved_pages = 0
        provider_calls = 0
        cache_hits = 0
        degraded_pages = 0
        skipped_pages = 0
        resumed_skipped_windows = 0
        resumed_skipped_pages = 0
        window_count = len(plans)

        raw_page_budget = context.get("max_vision_pages", params.get("max_vision_pages"))
        max_vision_pages: int | None = int(raw_page_budget) if raw_page_budget is not None else None

        if vision_pages_total > 0:
            is_pure_scan = len(dom.pages) > 0 and vision_pages_total == len(dom.pages)
            if max_vision_pages is not None and max_vision_pages <= 0:
                if is_pure_scan and not allow_partial:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_VISION_BUDGET_EXHAUSTED: 视觉页预算为 0，无法解析纯扫描文档",
                        custom_code=42201,
                    )
                if allow_partial:
                    for page in vision_needed_pages:
                        page.vision_skipped = True
                        skipped_pages += 1
                    dom.warnings.append(
                        {
                            "code": "PARTIAL_VISION_SKIPPED",
                            "reason": "vision_budget_exhausted",
                            "skipped_pages": [page.page_no for page in vision_needed_pages],
                            "message": f"视觉页预算为 0（零调用），已按 allow_partial 策略跳过 {skipped_pages} 个扫描或乱码页",
                        },
                    )
                else:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_PARTIAL_VISION_REQUIRED: 视觉页预算为 0，严格模式阻止缺页发布",
                        custom_code=42205,
                    )
            elif active_resolver is None:
                if is_pure_scan:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_NO_VISION_PROVIDER: 检测到纯扫描文档且未配置可用视觉解析服务",
                        custom_code=42201,
                    )
                if allow_partial:
                    for page in vision_needed_pages:
                        page.vision_skipped = True
                        skipped_pages += 1
                    dom.warnings.append(
                        {
                            "code": "PARTIAL_VISION_SKIPPED",
                            "reason": "no_vision_provider",
                            "skipped_pages": [page.page_no for page in vision_needed_pages],
                            "message": f"文档包含 {skipped_pages} 个扫描或乱码页，未配置视觉服务已按降级策略跳过",
                        },
                    )
                else:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_PARTIAL_VISION_REQUIRED: 混合文档包含扫描页或乱码页，请配置视觉服务或显式指定 allow_partial",
                        custom_code=42205,
                    )
            else:
                skipped_page_nos: list[int] = []
                outage_page_nos: list[int] = []
                budget_exhausted_pages: list[int] = []
                precomputed_source_sha256: str | None = None
                if dom.source is not None and dom.source.raw_bytes:
                    precomputed_source_sha256 = (dom.source.sha256 or "").strip().lower() or compute_image_sha256(dom.source.raw_bytes)
                for plan in plans:
                    await check_run_cancelled(
                        effective_is_cancelled,
                        stage="vision.resolve.window",
                        window_index=plan.window_index,
                    )
                    if resumed_page_end > 0 and plan.page_end <= resumed_page_end:
                        resumed_skipped_windows += 1
                        resumed_skipped_pages += sum(1 for page_no in plan.page_nos if page_no in vision_needed_set)
                        continue
                    window_vision_nos = [page_no for page_no in plan.page_nos if page_no in vision_needed_set and page_no > resumed_page_end]
                    if resumed_page_end > 0:
                        resumed_skipped_pages += sum(1 for page_no in plan.page_nos if page_no in vision_needed_set and page_no <= resumed_page_end)
                    coalesced_ranges = coalesce_page_ranges(window_vision_nos)
                    can_use_pdf_batch = (
                        vision_resolver is None
                        and effective_registry is not None
                        and dom.doc_format == DocumentFormat.PDF.value
                        and dom.source is not None
                        and bool(dom.source.raw_bytes)
                        and b"%PDF-" in ((dom.source.raw_bytes if dom.source is not None else b"")[:1024])
                        and any(isinstance(effective_registry.get(k), (PaddleOCRProvider, MinerUProvider)) for k in effective_registry.list_kinds())
                    )
                    for range_start, range_end in coalesced_ranges:
                        range_pages = list(range(range_start, range_end + 1))
                        batch_resolved: dict[int, VisionResolvedPage] = {}

                        if can_use_pdf_batch and effective_registry is not None:
                            # 仅在预算内执行子 PDF 微批切片（<= 8 页/批）或 MinerU 批提取
                            if max_vision_pages is not None:
                                remaining_budget = max(0, max_vision_pages - provider_calls)
                                batch_target_pages = range_pages[:remaining_budget]
                            else:
                                batch_target_pages = list(range_pages)
                            if batch_target_pages:
                                try:
                                    red_seal_set = {pno for pno in batch_target_pages if pages_by_no[pno].has_red_seal}
                                    deskew_set = {pno for pno in batch_target_pages if pages_by_no[pno].needs_deskew}
                                    raw_batch = await effective_registry.parse_pdf_batch_with_fallback(
                                        (dom.source.raw_bytes if dom.source is not None else b""),
                                        page_nos=batch_target_pages,
                                        slice_fn=slice_sub_pdf,
                                        render_page_fn=lambda raw_b, pno: _rasterize_pdf_page_png(raw_b, pno, dpi=150),
                                        prefer_layout=prefer_layout,
                                        model_ver=model_ver,
                                        red_seal_pages=red_seal_set or None,
                                        deskew_pages=deskew_set or None,
                                        content_sha256=precomputed_source_sha256,
                                    )
                                    for pno, vres in raw_batch.items():
                                        batch_resolved[pno] = _vision_page_result_to_resolved(vres)
                                except (RunCancelledError, QoSDeferred, QoSWeightError):
                                    raise
                                except (CustomException, VisionProviderError, TimeoutError, ConnectionError, OSError, RuntimeError) as exc:
                                    if allow_partial:
                                        for pno in batch_target_pages:
                                            pages_by_no[pno].vision_skipped = True
                                            skipped_pages += 1
                                            provider_calls += 1
                                            outage_page_nos.append(pno)
                                            dom.warnings.append(
                                                {
                                                    "code": "VISION_OUTAGE_PAGE_SKIPPED",
                                                    "page_no": pno,
                                                    "reason": str(exc)[:300],
                                                    "message": f"第 {pno} 页视觉服务中断，已按 allow_partial 策略跳过并标出缺页",
                                                },
                                            )
                                        range_pages = range_pages[len(batch_target_pages) :]
                                    else:
                                        raise CustomException(
                                            status_code=502,
                                            detail=(
                                                f"ERR_VISION_OUTAGE_STRICT: 第 {batch_target_pages[0]}..{batch_target_pages[-1]} 页视觉批解析中断，"
                                                f"严格模式阻止缺页发布: {exc}"
                                            ),
                                            custom_code=50201,
                                        ) from exc

                        # 对预算内且尚未批解析的页采用有界并发 Semaphore(8) 预解析，保持确定性页序
                        if max_vision_pages is not None:
                            remaining_for_range = max(0, max_vision_pages - provider_calls)
                            eligible_for_concurrent = [pno for pno in range_pages[:remaining_for_range] if pno not in batch_resolved]
                        else:
                            eligible_for_concurrent = [pno for pno in range_pages if pno not in batch_resolved]

                        concurrent_outcomes: dict[int, tuple[VisionResolvedPage | None, Exception | None]] = {}
                        if vision_resolver is None and len(eligible_for_concurrent) > 1:
                            page_sem = asyncio.Semaphore(8)

                            async def _resolve_single_page(
                                target_pno: int,
                                *,
                                sem: asyncio.Semaphore = page_sem,
                            ) -> tuple[int, VisionResolvedPage | None, Exception | None]:
                                async with sem:
                                    target_page = pages_by_no[target_pno]
                                    p_bytes, p_mime = await asyncio.to_thread(_build_page_vision_payload, target_page, dom)
                                    p_kwargs = _build_vision_resolver_kwargs(
                                        active_resolver,
                                        prefer_layout=prefer_layout,
                                        model_ver=model_ver,
                                        has_red_seal=target_page.has_red_seal,
                                        needs_deskew=target_page.needs_deskew,
                                    )
                                    try:
                                        res = await active_resolver(target_pno, p_bytes, p_mime, **p_kwargs)
                                    except (RunCancelledError, QoSDeferred, QoSWeightError):
                                        raise
                                    except (CustomException, VisionProviderError, TimeoutError, ConnectionError, OSError, RuntimeError) as exc:
                                        return target_pno, None, exc
                                    return target_pno, res, None

                            raw_outcomes = await asyncio.gather(*(_resolve_single_page(pno) for pno in eligible_for_concurrent))
                            concurrent_outcomes.update({target_pno: (res, err) for target_pno, res, err in raw_outcomes})

                        for page_no in range_pages:
                            page = pages_by_no[page_no]
                            if max_vision_pages is not None and provider_calls >= max_vision_pages:
                                if allow_partial:
                                    page.vision_skipped = True
                                    skipped_pages += 1
                                    budget_exhausted_pages.append(page_no)
                                    continue
                                raise CustomException(
                                    status_code=422,
                                    detail=f"ERR_PARTIAL_VISION_REQUIRED: 第 {page_no} 页触发视觉页预算上限 ({max_vision_pages})，严格模式阻止缺页发布",
                                    custom_code=42205,
                                )

                            if page_no in batch_resolved:
                                resolved: VisionResolvedPage | None = batch_resolved[page_no]
                            elif page_no in concurrent_outcomes:
                                resolved, err = concurrent_outcomes[page_no]
                                if err is not None:
                                    provider_calls += 1
                                    if allow_partial:
                                        page.vision_skipped = True
                                        skipped_pages += 1
                                        outage_page_nos.append(page_no)
                                        dom.warnings.append(
                                            {
                                                "code": "VISION_OUTAGE_PAGE_SKIPPED",
                                                "page_no": page_no,
                                                "reason": str(err)[:300],
                                                "message": f"第 {page_no} 页视觉服务中断，已按 allow_partial 策略跳过并标出缺页",
                                            },
                                        )
                                        continue
                                    raise CustomException(
                                        status_code=502,
                                        detail=f"ERR_VISION_OUTAGE_STRICT: 第 {page_no} 页视觉服务中断，严格模式阻止缺页发布: {err}",
                                        custom_code=50201,
                                    ) from err
                            else:
                                page_bytes, page_mime = _build_page_vision_payload(page, dom)
                                page_resolver_kwargs = _build_vision_resolver_kwargs(
                                    active_resolver,
                                    prefer_layout=prefer_layout,
                                    model_ver=model_ver,
                                    has_red_seal=page.has_red_seal,
                                    needs_deskew=page.needs_deskew,
                                )
                                try:
                                    resolved = await active_resolver(page_no, page_bytes, page_mime, **page_resolver_kwargs)
                                except (RunCancelledError, QoSDeferred, QoSWeightError):
                                    raise
                                except (CustomException, VisionProviderError, TimeoutError, ConnectionError, OSError, RuntimeError) as exc:
                                    provider_calls += 1
                                    if allow_partial:
                                        page.vision_skipped = True
                                        skipped_pages += 1
                                        outage_page_nos.append(page_no)
                                        dom.warnings.append(
                                            {
                                                "code": "VISION_OUTAGE_PAGE_SKIPPED",
                                                "page_no": page_no,
                                                "reason": str(exc)[:300],
                                                "message": f"第 {page_no} 页视觉服务中断，已按 allow_partial 策略跳过并标出缺页",
                                            },
                                        )
                                        continue
                                    raise CustomException(
                                        status_code=502,
                                        detail=f"ERR_VISION_OUTAGE_STRICT: 第 {page_no} 页视觉服务中断，严格模式阻止缺页发布: {exc}",
                                        custom_code=50201,
                                    ) from exc

                            provider_calls += 1
                            if resolved is not None:
                                page.vision_text = resolved.text
                                page.vision_tables = list(resolved.tables)
                                page.vision_nodes = list(resolved.nodes)
                                page.vision_confidence = resolved.confidence
                                page.vision_precision = resolved.bbox_precision
                                page.vision_provider = resolved.provider_kind
                                page.vision_confidence = getattr(resolved, "confidence", None)
                                page.vision_degraded = resolved.degraded
                                page.vision_cached = resolved.cached
                                page.image_bytes = None
                                resolved_pages += 1
                                if resolved.cached:
                                    cache_hits += 1
                                if resolved.degraded:
                                    degraded_pages += 1
                                    dom.warnings.append(
                                        {
                                            "code": "VISION_DEGRADED",
                                            "page_no": page_no,
                                            "provider": resolved.provider_kind,
                                            "precision": resolved.bbox_precision.value,
                                            "message": (
                                                f"第 {page_no} 页视觉解析发生降级"
                                                f"（provider={resolved.provider_kind or 'unknown'}, "
                                                f"precision={resolved.bbox_precision.value}）"
                                            ),
                                        },
                                    )
                            elif allow_partial:
                                page.vision_skipped = True
                                page.image_bytes = None
                                skipped_pages += 1
                                skipped_page_nos.append(page_no)
                            elif is_pure_scan:
                                raise CustomException(
                                    status_code=422,
                                    detail=f"ERR_NO_VISION_PROVIDER: 第 {page_no} 页视觉解析未返回有效结果",
                                    custom_code=42201,
                                )
                            else:
                                raise CustomException(
                                    status_code=422,
                                    detail=f"ERR_PARTIAL_VISION_REQUIRED: 第 {page_no} 页视觉解析未返回有效结果",
                                    custom_code=42205,
                                )

                    if heartbeat_cb is not None and callable(heartbeat_cb):
                        await _invoke_heartbeat_callback(
                            heartbeat_cb,
                            {
                                "stage": "vision.resolve",
                                "window_index": plan.window_index,
                                "page_start": plan.page_start,
                                "page_end": plan.page_end,
                                "page_count": len(plan.page_nos),
                                "shrink_reason": plan.shrink_reason,
                                "coalesced_vision_ranges": [[start, end] for start, end in coalesced_ranges],
                                "resolved_pages": resolved_pages,
                                "provider_calls": provider_calls,
                            },
                        )

                if skipped_page_nos:
                    dom.warnings.append(
                        {
                            "code": "PARTIAL_VISION_SKIPPED",
                            "reason": "empty_vision_result",
                            "skipped_pages": skipped_page_nos,
                            "message": f"第 {skipped_page_nos} 页视觉解析为空，已按降级策略跳过",
                        },
                    )
                if budget_exhausted_pages:
                    dom.warnings.append(
                        {
                            "code": "PARTIAL_VISION_SKIPPED",
                            "reason": "vision_budget_exhausted",
                            "skipped_pages": budget_exhausted_pages,
                            "message": f"第 {budget_exhausted_pages} 页超出视觉页预算，已按 allow_partial 策略跳过",
                        },
                    )
                if outage_page_nos:
                    dom.warnings.append(
                        {
                            "code": "PARTIAL_VISION_SKIPPED",
                            "reason": "vision_service_outage",
                            "skipped_pages": outage_page_nos,
                            "message": f"第 {outage_page_nos} 页视觉服务中断，已按 allow_partial 策略跳过",
                        },
                    )

        await check_run_cancelled(effective_is_cancelled, stage="vision.resolve.elements")

        # Level B：元素级多模态图表/示意图算力漏斗（CPU 装饰过滤 -> XML 零成本直提 -> OCR/VLM 分级路由与预算控制）
        element_candidates: list[FigureCandidate] = []
        figure_caption_by_node: dict[int, str] = {}
        active_heading = doc_title
        body_nodes_by_page: dict[int, list[DOMNode]] = {}
        for raw_node in dom.root_nodes:
            if raw_node.layer == ContentLayer.BODY:
                body_nodes_by_page.setdefault(raw_node.page_no, []).append(raw_node)
        for page in dom.pages:
            page_nodes = body_nodes_by_page.get(page.page_no, [])
            for node_idx, node in enumerate(page_nodes):
                if node.kind == "heading":
                    heading_text = (node.title or node.text).strip()
                    if heading_text:
                        active_heading = heading_text
                    continue
                if node.kind != "figure":
                    continue
                asset_id = str(node.meta.get("asset_id") or "").strip()
                if not asset_id:
                    continue
                asset = dom.assets.get(asset_id)
                if asset is None:
                    continue
                prev_text = ""
                for back_i in range(node_idx - 1, max(-1, node_idx - 3), -1):
                    prev_node = page_nodes[back_i]
                    if prev_node.kind in ("paragraph", "caption") and prev_node.text.strip():
                        prev_text = prev_node.text.strip()[:240]
                        break
                next_caption = str(node.meta.get("caption") or node.title or "").strip()
                if not next_caption and node_idx + 1 < len(page_nodes):
                    nxt = page_nodes[node_idx + 1]
                    if nxt.kind in ("caption", "paragraph"):
                        nxt_txt = nxt.text.strip()
                        if re.match(r"^(?:图|表|附图|示意图|Figure|Fig\.?)\s*[\dA-Za-z一二三四五六七八九十.-]+", nxt_txt, re.IGNORECASE):
                            next_caption = nxt_txt[:160]
                if next_caption:
                    figure_caption_by_node[id(node)] = next_caption
                element_candidates.append(
                    FigureCandidate(
                        asset_id=asset.asset_id,
                        sha256=asset.sha256,
                        mime_type=asset.mime_type,
                        image_bytes=asset.image_bytes,
                        page_no=page.page_no,
                        caption=next_caption,
                        surrounding_text=prev_text,
                        heading_path=active_heading,
                        in_furniture_layer=asset.in_furniture_layer,
                        occurrence_count=asset.occurrence_count,
                        native_chart_rows=asset.native_chart_rows,
                        math_latex=asset.math_latex,
                    ),
                )

        element_candidates_total = len(element_candidates)
        element_resolved_total = 0
        element_cache_hits = 0
        element_provider_calls = 0
        element_filtered_decorative = 0
        element_zero_cost_xml = 0
        element_degraded_placeholders = 0
        element_tier_breakdown: dict[str, int] = {}

        if element_candidates:
            max_vis_elems = int(context.get("max_vision_elements", params.get("max_vision_elements", 48)))
            max_vlm_elems = int(context.get("max_vlm_elements", params.get("max_vlm_elements", 24)))
            is_bulk_mode = bool(context.get("is_bulk", False))
            decisions_by_asset, triage_stats = await asyncio.to_thread(
                plan_document_figure_budget,
                element_candidates,
                max_vision_elements=max_vis_elems,
                max_vlm_elements=max_vlm_elems,
                is_bulk=is_bulk_mode,
            )
            element_filtered_decorative = int(triage_stats.get("skipped_decorative_total", 0))
            element_zero_cost_xml = int(triage_stats.get("zero_cost_xml_total", 0))
            element_tier_breakdown = dict(triage_stats.get("tier_counts") or {})

            ctx_registry = context.get("vision_registry")
            elem_registry: VisionProviderRegistry | None = (
                vision_registry if vision_registry is not None else (ctx_registry if isinstance(ctx_registry, VisionProviderRegistry) else None)
            )
            has_elem_vision = elem_registry is not None and elem_registry.is_available()

            resolved_text_by_asset: dict[str, str] = {}
            resolved_rows_by_asset: dict[str, list[list[str]] | None] = {}
            failed_assets: set[str] = set()

            # 按唯一 asset_id 并发执行（同文档重复图片仅推理一次）
            unique_tasks: list[tuple[str, FigureCandidate, Any]] = []
            seen_asset_ids: set[str] = set()
            for cand in element_candidates:
                if cand.asset_id in seen_asset_ids:
                    continue
                seen_asset_ids.add(cand.asset_id)
                decision = decisions_by_asset.get(cand.asset_id)
                if decision is None:
                    continue
                if decision.tier == FigureTier.SKIP_DECORATIVE:
                    continue
                if decision.tier == FigureTier.ZERO_COST_XML:
                    if cand.native_chart_rows:
                        md_rows = "\n".join(" | ".join(r) for r in cand.native_chart_rows)
                        prefix = f"图表《{cand.caption}》\n" if cand.caption else ""
                        resolved_text_by_asset[cand.asset_id] = f"{prefix}{md_rows}"
                        resolved_rows_by_asset[cand.asset_id] = cand.native_chart_rows
                    elif cand.math_latex:
                        resolved_text_by_asset[cand.asset_id] = f"公式: {cand.math_latex}"
                    element_resolved_total += 1
                    continue
                if decision.preferred_provider in (None, "none"):
                    # 预算降级或纯题注保留
                    placeholder_label = cand.caption or f"内嵌图示 {cand.asset_id}"
                    resolved_text_by_asset[cand.asset_id] = f"[附图: {placeholder_label}]"
                    element_degraded_placeholders += 1
                    continue
                unique_tasks.append((cand.asset_id, cand, decision))

            if unique_tasks and has_elem_vision and elem_registry is not None:
                elem_sem = asyncio.Semaphore(4)

                async def _resolve_one_element(
                    asset_id: str,
                    cand: FigureCandidate,
                    decision: Any,
                ) -> None:
                    nonlocal element_resolved_total, element_cache_hits, element_provider_calls, element_degraded_placeholders
                    async with elem_sem:
                        await check_run_cancelled(effective_is_cancelled, stage="vision.resolve.element")
                        img_bytes = cand.image_bytes
                        img_mime = cand.mime_type
                        if decision.tier in (FigureTier.VLM_DIAGRAM, FigureTier.PHOTO_CAPTION):
                            img_bytes, img_mime = await asyncio.to_thread(prepare_vlm_image_bytes, img_bytes)
                        prompt = build_figure_prompt(
                            decision.tier,
                            caption=cand.caption,
                            heading_path=cand.heading_path,
                            surrounding_text=cand.surrounding_text,
                        )
                        try:
                            res = await elem_registry.parse_element_with_fallback(
                                img_bytes,
                                page_no=cand.page_no,
                                mime_type=img_mime,
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                tier=decision.tier.value,
                                preferred_provider=decision.preferred_provider,
                                prompt=prompt,
                                max_tokens=decision.max_tokens,
                                model_ver=model_ver,
                            )
                            element_provider_calls += 1
                            if res.cached:
                                element_cache_hits += 1
                            rendered = res.to_markdown().strip()
                            if rendered:
                                cap_prefix = f"【图注】{cand.caption}\n" if cand.caption and cand.caption not in rendered else ""
                                resolved_text_by_asset[asset_id] = f"{cap_prefix}{rendered}"
                                element_resolved_total += 1
                            else:
                                placeholder_label = cand.caption or f"内嵌图示 {asset_id}"
                                resolved_text_by_asset[asset_id] = f"[附图占位: {placeholder_label}（视觉返回为空）]"
                                element_degraded_placeholders += 1
                        except (QoSDeferred, QoSWeightError):
                            raise
                        except Exception:  # noqa: BLE001
                            failed_assets.add(asset_id)
                            placeholder_label = cand.caption or f"内嵌图示 {asset_id}"
                            resolved_text_by_asset[asset_id] = f"[附图占位: {placeholder_label}（视觉解析降级）]"
                            element_degraded_placeholders += 1

                await asyncio.gather(*(_resolve_one_element(aid, c, d) for aid, c, d in unique_tasks))
            elif unique_tasks:
                # 非对称离线策略：数字文档无视觉模型时默认保留原位图注占位，绝不 422 拒收整本数字文档
                for aid, cand, _decision in unique_tasks:
                    placeholder_label = cand.caption or f"内嵌图示 {aid}"
                    resolved_text_by_asset[aid] = f"[附图占位: {placeholder_label}（未配置视觉模型）]"
                    element_degraded_placeholders += 1

            # 回写解析结果到 2D figure 节点并剔除被过滤的装饰图标
            removed_figure_ids: set[int] = set()
            for node in dom.root_nodes:
                if node.kind != "figure" or node.layer != ContentLayer.BODY:
                    continue
                asset_id = str(node.meta.get("asset_id") or "").strip()
                if not asset_id or asset_id not in dom.assets:
                    continue
                decision = decisions_by_asset.get(asset_id)
                if decision is not None and decision.tier == FigureTier.SKIP_DECORATIVE:
                    removed_figure_ids.add(id(node))
                    continue
                resolved_txt = resolved_text_by_asset.get(asset_id, node.text)
                node.text = resolved_txt
                resolved_rows = resolved_rows_by_asset.get(asset_id)
                if resolved_rows:
                    grid = _table_grid_from_rows(resolved_rows, page_no=node.page_no, title=node.title)
                    if grid is not None:
                        node.table_grid = grid
                caption = figure_caption_by_node.get(id(node), "")
                if caption:
                    if not node.title:
                        node.title = caption
                    if "caption" not in node.meta:
                        node.meta["caption"] = caption
            if removed_figure_ids:
                dom.root_nodes = [node for node in dom.root_nodes if id(node) not in removed_figure_ids]

            if element_degraded_placeholders > 0 and not has_elem_vision:
                dom.warnings.append(
                    {
                        "code": "FIGURE_VISION_PLACEHOLDER",
                        "degraded_figures": element_degraded_placeholders,
                        "message": f"文档包含 {element_degraded_placeholders} 张待识别内嵌图表，当前未配置视觉模型，已原位保留题注与资产占位",
                    },
                )

        await check_run_cancelled(effective_is_cancelled, stage="vision.resolve.end")
        vision_metrics: dict[str, Any] = {
            "vision_pages_total": vision_pages_total,
            "resolved_pages": resolved_pages,
            "provider_calls": provider_calls,
            "cache_hits": cache_hits,
            "degraded_pages": degraded_pages,
            "skipped_pages": skipped_pages,
            "resumed_skipped_windows": resumed_skipped_windows,
            "window_count": window_count,
        }
        if element_candidates_total > 0:
            vision_metrics.update(
                {
                    "element_candidates_total": element_candidates_total,
                    "element_resolved_total": element_resolved_total,
                    "element_cache_hits": element_cache_hits,
                    "element_provider_calls": element_provider_calls,
                    "element_filtered_decorative": element_filtered_decorative,
                    "element_zero_cost_xml": element_zero_cost_xml,
                    "element_degraded_placeholders": element_degraded_placeholders,
                    "element_tier_breakdown": element_tier_breakdown,
                },
            )
        if resumed_page_end > 0:
            vision_metrics["resumed_skipped_pages"] = resumed_skipped_pages
            vision_metrics["resumed_page_end"] = resumed_page_end
        dom.vision_resolved = True
        dom.metrics["vision"] = vision_metrics
        context["_vision_metrics"] = vision_metrics
        return dom

    async def _handle_dom_assemble(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        effective_is_cancelled = is_cancelled if is_cancelled is not None else context.get("is_cancelled")
        effective_saver = save_window_checkpoint if save_window_checkpoint is not None else context.get("save_window_checkpoint")
        effective_loader = load_latest_window_checkpoint if load_latest_window_checkpoint is not None else context.get("load_latest_window_checkpoint")
        await check_run_cancelled(effective_is_cancelled, stage="dom.assemble.start")

        raw_dom = _coerce_document_dom(node_input)
        source = raw_dom.source
        if source is None:
            raise CustomException(
                status_code=500,
                detail="dom.assemble@1.0.0 缺少合法的 SourceRef 来源",
                custom_code=50023,
            )

        effective_policy = str(context.get("vision_policy") or vision_policy or "strict")
        allow_partial = effective_policy == "allow_partial" or any(page.vision_skipped for page in raw_dom.pages)
        runner = WindowedPassRunner(budget=window_budget)
        raw_checkpoint_cb = on_window_checkpoint or context.get("on_window_checkpoint") or context.get("on_heartbeat")
        effective_checkpoint_sink: WindowCheckpointSink | None = None
        if raw_checkpoint_cb is not None and callable(raw_checkpoint_cb):

            async def _effective_checkpoint_sink(checkpoint: dict[str, Any]) -> None:
                await _invoke_heartbeat_callback(raw_checkpoint_cb, checkpoint)

            effective_checkpoint_sink = _effective_checkpoint_sink

        if raw_dom.vision_resolved:
            vision_texts: dict[int, str] = {}
            vision_precisions: dict[int, BBoxPrecision] = {}
            vision_providers: dict[int, str] = {}
            vision_resolved_pages: dict[int, VisionResolvedPage] = {}
            for page in raw_dom.pages:
                if page.vision_nodes:
                    vision_resolved_pages[page.page_no] = VisionResolvedPage(
                        page_no=page.page_no,
                        text=page.vision_text or "",
                        tables=list(page.vision_tables),
                        nodes=list(page.vision_nodes),
                        bbox_precision=page.vision_precision or BBoxPrecision.EXACT_ELEMENT,
                        degraded=page.vision_degraded,
                        provider_kind=page.vision_provider or "",
                        cached=page.vision_cached,
                        confidence=page.vision_confidence,
                    )
                    continue
                parts: list[str] = []
                if page.vision_text and page.vision_text.strip():
                    parts.append(page.vision_text.strip())
                if page.vision_tables:
                    rendered_tables = _format_vision_tables_markdown(page.vision_tables)
                    if rendered_tables:
                        parts.append(rendered_tables)
                if parts:
                    vision_texts[page.page_no] = "\n\n".join(parts)
                    vision_precisions[page.page_no] = page.vision_precision or BBoxPrecision.PAGE_ANCHOR
                    if page.vision_provider:
                        vision_providers[page.page_no] = page.vision_provider

            # 上游 vision.resolve 已完成视觉解析，传入 vision_resolver=None 杜绝重复调用外部提供方，同时保留结构化 2D 视觉节点与窗口检查点。
            dom, _checkpoints = await runner.run(
                raw_dom,
                source=source,
                doc_title=doc_title,
                allow_partial_vision=allow_partial,
                vision_texts=vision_texts,
                vision_precisions=vision_precisions,
                vision_providers=vision_providers,
                vision_resolved_pages=vision_resolved_pages or None,
                vision_resolver=None,
                on_window_checkpoint=effective_checkpoint_sink,
                save_window_checkpoint=effective_saver,
                load_latest_window_checkpoint=effective_loader,
                is_cancelled=effective_is_cancelled,
            )
        else:
            dom, _checkpoints = await runner.run(
                raw_dom,
                source=source,
                doc_title=doc_title,
                allow_partial_vision=allow_partial,
                vision_resolver=vision_resolver,
                on_window_checkpoint=effective_checkpoint_sink,
                save_window_checkpoint=effective_saver,
                load_latest_window_checkpoint=effective_loader,
                is_cancelled=effective_is_cancelled,
            )

        if not bool(params.get("extract_relations", True)):
            dom.relations = []
        if not bool(params.get("extract_rule_tags", True)):
            dom.tags = {}

        _merge_caller_tags(dom, caller_tags)
        if raw_dom.outline and not dom.outline:
            dom.outline = list(raw_dom.outline)
        if dom.assets:
            context["_stream_assets"] = dict(dom.assets)

        if isinstance(dom.metrics.get("vision"), dict) and "_vision_metrics" not in context:
            context["_vision_metrics"] = dict(dom.metrics["vision"])
        if isinstance(dom.metrics.get("decoder"), dict):
            context["_decoder_provenance"] = dict(dom.metrics["decoder"])
        if dom.signature_metadata:
            context["_signature_metadata"] = list(dom.signature_metadata)
        elif isinstance(dom.metrics.get("signatures"), list):
            context["_signature_metadata"] = list(dom.metrics["signatures"])
        return dom

    def _handle_structure_repair(
        node_input: UnifiedDOM,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        if not isinstance(node_input, UnifiedDOM):
            raise CustomException(
                status_code=500,
                detail="structure.repair@1.0.0 缺少合法的 UnifiedDOM 输入",
                custom_code=50023,
            )

        structure_stats = repair_dom_structure(
            node_input,
            demote_toc_blocks=bool(params.get("demote_toc_blocks", True)),
            veto_pseudo_headings=bool(params.get("veto_pseudo_headings", True)),
            merge_broken_headings=bool(params.get("merge_broken_headings", True)),
            calibrate_outline_from_toc=bool(params.get("calibrate_outline_from_toc", True)),
            demote_leaf_clause_headings=bool(params.get("demote_leaf_clause_headings", True)),
        )

        furniture_demoted = 0
        if bool(params.get("demote_running_furniture", True)):
            furniture_demoted = _demote_running_furniture(
                node_input,
                min_repeat_pages=int(params.get("furniture_min_repeat_pages", 3)),
            )

        kv_split_tables = 0
        if bool(params.get("split_kv_headers", True)):
            kv_split_tables = _split_kv_headers_in_dom(node_input)

        stitched_tables = 0
        if bool(params.get("stitch_cross_page_tables", True)):
            stitched_tables = _stitch_cross_page_tables(node_input)

        normalized_headings = int(structure_stats.get("normalized_headings", 0))
        if bool(params.get("normalize_heading_levels", True)):
            normalized_headings += _normalize_heading_levels(node_input)

        _recompute_body_total_tokens(node_input)

        repair_metrics: dict[str, int] = {
            "furniture_demoted": furniture_demoted,
            "stitched_tables": stitched_tables,
            "kv_split_tables": kv_split_tables,
            "normalized_headings": normalized_headings,
            "toc_demoted": int(structure_stats.get("toc_demoted", 0)),
            "pseudo_headings_demoted": int(structure_stats.get("pseudo_headings_demoted", 0)),
            "leaf_clauses_demoted": int(structure_stats.get("leaf_clauses_demoted", 0)),
            "broken_headings_merged": int(structure_stats.get("broken_headings_merged", 0)),
            "toc_calibrated_headings": int(structure_stats.get("toc_calibrated_headings", 0)),
        }
        context["_repair_metrics"] = repair_metrics
        return node_input

    async def _handle_chunk_hybrid(
        node_input: UnifiedDOM,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[ChunkRecord]:
        del context
        target_tokens = int(params.get("target_tokens", 640))
        max_table_rows = int(params.get("max_table_rows_per_chunk", 12))
        return await asyncio.to_thread(
            chunk_unified_dom,
            node_input,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            target_tokens=target_tokens,
            max_table_rows_per_chunk=max_table_rows,
        )

    def _handle_index_prepare(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> IndexBundle:
        del params
        if isinstance(node_input, (list, tuple)) and len(node_input) >= 2 and isinstance(node_input[0], UnifiedDOM) and isinstance(node_input[1], list):
            dom = node_input[0]
            chunks: list[ChunkRecord] = list(node_input[1])
        else:
            raise CustomException(
                status_code=500,
                detail="index.prepare@1.0.0 缺少上游 UnifiedDOM 或切块集合输入",
                custom_code=50023,
            )

        bundle_sha256 = _compute_bundle_sha256(dom, chunks)
        operator_metrics: dict[str, Any] = {}
        if isinstance(context.get("_probe_metrics"), dict):
            operator_metrics["probe"] = dict(context["_probe_metrics"])
        if isinstance(context.get("_vision_metrics"), dict):
            operator_metrics["vision"] = dict(context["_vision_metrics"])
        if isinstance(context.get("_repair_metrics"), dict):
            operator_metrics["repair"] = dict(context["_repair_metrics"])
        if isinstance(context.get("_ontology_metrics"), dict):
            operator_metrics["ontology"] = dict(context["_ontology_metrics"])

        return IndexBundle(
            dom=dom,
            chunks=chunks,
            chunk_count=len(chunks),
            total_tokens=int(dom.total_tokens),
            bundle_sha256=bundle_sha256,
            schema_version="index_bundle/v1",
            write_prepared=False,
            operator_metrics=operator_metrics,
        )

    def _handle_index_write(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> Any:
        del params, context
        if isinstance(node_input, IndexBundle):
            return IndexBundle(
                dom=node_input.dom,
                chunks=list(node_input.chunks),
                chunk_count=node_input.chunk_count,
                total_tokens=node_input.total_tokens,
                bundle_sha256=node_input.bundle_sha256,
                schema_version=node_input.schema_version,
                write_prepared=True,
                operator_metrics=dict(node_input.operator_metrics),
            )
        if isinstance(node_input, dict):
            return {
                **node_input,
                "write_prepared": True,
            }
        raise CustomException(
            status_code=500,
            detail="index.write@1.0.0 缺少合法的 IndexBundle 输入",
            custom_code=50023,
        )

    return {
        "pdf.decode@1.0.0": _handle_pdf_decode,
        "image.decode@1.0.0": _handle_image_decode,
        "office.decode@1.0.0": _handle_office_decode,
        "sheet.decode@1.0.0": _handle_sheet_decode,
        "text.decode@1.0.0": _handle_text_decode,
        "doc.decode@1.0.0": _handle_doc_decode,
        "page.probe@1.0.0": _handle_page_probe,
        "vision.resolve@1.0.0": _handle_vision_resolve,
        "page.resolve@1.0.0": _handle_vision_resolve,
        "dom.assemble@1.0.0": _handle_dom_assemble,
        "structure.repair@1.0.0": _handle_structure_repair,
        "chunk.hybrid@1.0.0": _handle_chunk_hybrid,
        "index.prepare@1.0.0": _handle_index_prepare,
        "index.write@1.0.0": _handle_index_write,
    }


__all__ = [
    "PARSING_OPERATOR_SPECS",
    "build_ingest_handlers",
]
