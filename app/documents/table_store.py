# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 02:35:00
# @Author  : yangyuexiong
# @File    : table_store.py
"""双轨结构化表格抽取、数值量纲剥离清洗、Apache Parquet（Polars+PyArrow）列存与 SQLGlot+DuckDB 只读沙箱引擎。"""

from __future__ import annotations

import contextlib
import difflib
import io
import json
import math
import re
import threading
import zlib
from collections import Counter
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import sqlglot
from sqlglot import exp

from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.documents.table_span import compile_logical_table, is_markdown_separator_row
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM

DEFAULT_MIN_STRUCTURED_TABLE_ROWS = 20
MAX_QUERY_LIMIT = 50
DEFAULT_QUERY_LIMIT = 20
MAX_QUERY_FILTERS = 32
MAX_QUERY_GROUP_BY = 8
MAX_QUERY_AGGREGATIONS = 16
MAX_IN_FILTER_VALUES = 200
DEFAULT_MAX_SCAN_ROWS = 1_000_000
DEFAULT_QUERY_TIMEOUT_MS = 5_000
FUZZY_COLUMN_CUTOFF = 0.75
COLUMNAR_FORMAT_VERSION = "apache_parquet_zstd/v2"
LEGACY_COLUMNAR_FORMAT_VERSION = "columnar_json_zlib/v1"
PARQUET_MAGIC = b"PAR1"
PARQUET_META_KEY = b"loom_table_meta"
RAW_COLUMN_PREFIX = "__raw__"
AUTHORIZED_TABLE_NAME = "authorized_table"
DEFAULT_MAX_COMPRESSED_TABLE_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES = 64 * 1024 * 1024

_TOTAL_GROUPS_ALIAS = "__loom_total_groups__"
_TOTAL_FILTERED_ALIAS = "__loom_total_filtered__"

SUPPORTED_FILTER_OPS: frozenset[str] = frozenset(
    {
        "eq",
        "ne",
        "gt",
        "gte",
        "lt",
        "lte",
        "in",
        "contains",
    },
)
SUPPORTED_AGG_FUNCS: frozenset[str] = frozenset(
    {
        "count",
        "sum",
        "avg",
        "min",
        "max",
    },
)
SUPPORTED_SORT_DIRECTIONS: frozenset[str] = frozenset({"asc", "desc"})

_FORBIDDEN_SQL_NODES: tuple[type[exp.Expression], ...] = (
    exp.DDL,
    exp.DML,
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Drop,
    exp.Create,
    exp.Copy,
    exp.Command,
    exp.Pragma,
    exp.Attach,
    exp.Set,
    exp.Alter,
    exp.Merge,
    exp.TruncateTable,
    exp.LoadData,
    exp.Union,
    exp.Intersect,
    exp.Except,
    exp.With,
    exp.Subquery,
    exp.ReadCSV,
    exp.ReadParquet,
)

_FORBIDDEN_EXTERNAL_FUNCTIONS: frozenset[str] = frozenset(
    {
        "read_parquet",
        "parquet_scan",
        "parquet_metadata",
        "parquet_schema",
        "read_csv",
        "read_csv_auto",
        "csv_scan",
        "read_json",
        "read_json_auto",
        "read_ndjson",
        "read_ndjson_auto",
        "json_scan",
        "read_text",
        "read_blob",
        "glob",
        "httpfs",
        "sqlite_scan",
        "sqlite_attach",
        "postgres_scan",
        "postgres_attach",
        "mysql_scan",
        "iceberg_scan",
        "delta_scan",
        "duckdb_settings",
        "duckdb_extensions",
        "duckdb_databases",
        "duckdb_secrets",
        "duckdb_tables",
        "duckdb_views",
        "current_setting",
        "getenv",
        "copy_database",
        "export_database",
        "import_database",
    },
)

_NULL_TOKENS: frozenset[str] = frozenset(
    {
        "",
        "-",
        "--",
        "—",
        "——",
        "n/a",
        "na",
        "null",
        "none",
        "nil",
        "nan",
        "无",
        "暂无",
    },
)
_BOOL_TRUE_TOKENS: frozenset[str] = frozenset({"true", "yes", "是"})
_BOOL_FALSE_TOKENS: frozenset[str] = frozenset({"false", "no", "否"})
_NULL_TOKENS_LIST: list[str] = list(_NULL_TOKENS)
_BOOL_TRUE_LIST: list[str] = list(_BOOL_TRUE_TOKENS)
_BOOL_FALSE_LIST: list[str] = list(_BOOL_FALSE_TOKENS)
_VECTORIZED_COL_MIN_ROWS: int = 32

_MARKDOWN_SEP_PATTERN = re.compile(r"^\s*\|?(?:\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$")
_HEADER_UNIT_PATTERN = re.compile(r"[（(\[]([^（）()\[\]]{1,24})[）)\]]\s*$")
_ORDER_BY_DIR_SUFFIX_PATTERN = re.compile(r"^(?P<col>.+?)\s+(?P<dir>asc|desc)$", re.IGNORECASE)

_KNOWN_TRAILING_UNITS: tuple[str, ...] = (
    # 复合速率与比例单位（长词优先匹配）
    "req/s",
    "MB/s",
    "GB/s",
    "KB/s",
    "km/h",
    "m/s",
    "r/min",
    "次/秒",
    "次/分",
    "条/秒",
    "Mbps",
    "Gbps",
    "Kbps",
    "kbps",
    "bps",
    "QPS",
    "TPS",
    "KiB",
    "MiB",
    "GiB",
    "TiB",
    "PiB",
    "PB",
    "TB",
    "GB",
    "MB",
    "KB",
    "B",
    # 压强 / 温度 / 时间 / 频率 / 工程 SI 单位
    "GPa",
    "MPa",
    "kPa",
    "Pa",
    "bar",
    "psi",
    "℃",
    "℉",
    "°C",
    "°F",
    "sec",
    "min",
    "hr",
    "ms",
    "us",
    "μs",
    "µs",
    "ns",
    "s",
    "h",
    "d",
    "GHz",
    "MHz",
    "kHz",
    "Hz",
    "rpm",
    "ppm",
    "ppb",
    "dB",
    "kN",
    "N",
    "kJ",
    "J",
    "MW",
    "kW",
    "W",
    "kV",
    "mV",
    "V",
    "mA",
    "A",
    "kΩ",
    "mΩ",
    "Ω",
    "km",
    "cm",
    "mm",
    "m²",
    "m³",
    "m2",
    "m3",
    "m",
    "kg",
    "mg",
    "g",
    "t",
    "mL",
    "L",
    # 百分比与货币/数量中文单位
    "%",
    "％",
    "‰",
    "万元",
    "亿元",
    "美元",
    "欧元",
    "港元",
    "元",
    "小时",
    "分钟",
    "秒",
    "天",
    "月",
    "年",
    "件",
    "个",
    "台",
    "套",
    "次",
    "人",
    "条",
    "页",
)
_UNIT_ALT = "|".join(re.escape(unit) for unit in sorted(_KNOWN_TRAILING_UNITS, key=len, reverse=True))
_CURRENCY_PREFIX_ALT = r"US\$|HK\$|CNY|RMB|USD|EUR|GBP|￥|¥|\$|€|£"
_NUMERIC_CELL_PATTERN = re.compile(
    rf"^(?P<sign1>[+-])?\s*"
    rf"(?P<prefix>{_CURRENCY_PREFIX_ALT})?\s*"
    rf"(?P<sign2>[+-])?\s*"
    rf"(?P<number>(?:\d{{1,3}}(?:,\d{{3}})+|\d+)(?:\.\d+)?(?:[eE][+-]?\d+)?)\s*"
    rf"(?P<suffix>{_UNIT_ALT})?$",
)


@dataclass(frozen=True, slots=True)
class CleanedCell:
    """单个单元格的量纲剥离清洗与类型推导结果。"""

    raw: str
    value: int | float | bool | str | None
    value_type: str
    unit: str | None = None


@dataclass(frozen=True, slots=True)
class ExtractedStructuredTable:
    """从 UnifiedDOM 或切块中抽取并完成清洗的结构化表格产物。"""

    table_index: int
    node_id: str
    page_no: int
    table_title: str | None
    kv_context: dict[str, Any] | None
    row_count: int
    schema_json: dict[str, Any]
    columns: dict[str, list[Any]]
    raw_columns: dict[str, list[str]]

    def to_columnar_payload(self, *, table_uid: str) -> dict[str, Any]:
        """构建待编码写入 Apache Parquet 对象存储的列式载荷字典。"""
        return {
            "format": COLUMNAR_FORMAT_VERSION,
            "table_uid": table_uid,
            "table_title": self.table_title,
            "node_id": self.node_id,
            "page_no": self.page_no,
            "row_count": self.row_count,
            "kv_context": dict(self.kv_context) if self.kv_context is not None else None,
            "schema": dict(self.schema_json),
            "columns": {col: list(vals) for col, vals in self.columns.items()},
            "raw_columns": {col: list(vals) for col, vals in self.raw_columns.items()},
        }


def build_table_columnar_key(
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    table_uid: str,
) -> str:
    """构造结构化表格 Apache Parquet 对象键 ``{tenant_id}/{kb_id}/{build_uid}/{table_uid}.parquet``。"""
    parts = {
        "tenant_id": tenant_id.strip(),
        "kb_id": kb_id.strip(),
        "build_uid": build_uid.strip(),
        "table_uid": table_uid.strip(),
    }
    for name, val in parts.items():
        if not val or "/" in val or "\\" in val or ".." in val or "\x00" in val:
            raise ValueError(f"非法的列存对象键参数 {name}: {val!r}")
    return f"{parts['tenant_id']}/{parts['kb_id']}/{parts['build_uid']}/{parts['table_uid']}.parquet"


def clean_numeric_cell(raw_text: str) -> CleanedCell:
    """剥离单元格前后置货币、百分比及 SI/工程量纲并推导类型，同时完整保留原始展示文本。

    示例支持：``120.5ms``、``99.8%``、``￥1,250.00``、``50MB``、``12.5kPa``、``36.5℃``。
    日期（如 ``2026-01-15``）与编号（如 ``SRV-001``）保持 ``string`` 类型不被误拆。
    """
    raw = str(raw_text)
    stripped = raw.strip()
    lowered = stripped.lower()

    if lowered in _NULL_TOKENS:
        return CleanedCell(raw=raw, value=None, value_type="null", unit=None)

    if lowered in _BOOL_TRUE_TOKENS:
        return CleanedCell(raw=raw, value=True, value_type="boolean", unit=None)
    if lowered in _BOOL_FALSE_TOKENS:
        return CleanedCell(raw=raw, value=False, value_type="boolean", unit=None)

    match = _NUMERIC_CELL_PATTERN.match(stripped)
    if match is None:
        return CleanedCell(raw=raw, value=stripped, value_type="string", unit=None)

    sign1 = match.group("sign1") or ""
    sign2 = match.group("sign2") or ""
    if sign1 and sign2:
        return CleanedCell(raw=raw, value=stripped, value_type="string", unit=None)

    sign = sign1 or sign2
    prefix = (match.group("prefix") or "").strip()
    suffix = (match.group("suffix") or "").strip()
    num_text = match.group("number").replace(",", "")

    unit: str | None = None
    if prefix and suffix:
        unit = f"{prefix}/{suffix}"
    elif suffix:
        unit = suffix
    elif prefix:
        unit = prefix

    signed_num = f"{sign}{num_text}"
    is_float_literal = ("." in num_text) or ("e" in num_text.lower())
    if is_float_literal:
        parsed_float = float(signed_num)
        if not math.isfinite(parsed_float):
            return CleanedCell(raw=raw, value=stripped, value_type="string", unit=None)
        return CleanedCell(raw=raw, value=parsed_float, value_type="float", unit=unit)

    return CleanedCell(raw=raw, value=int(signed_num), value_type="integer", unit=unit)


def _extract_header_unit(header_text: str) -> str | None:
    """从表头括号中提取可选默认单位（如 ``响应延迟(ms)`` -> ``ms``）。"""
    match = _HEADER_UNIT_PATTERN.search(header_text.strip())
    if match is None:
        return None
    candidate = match.group(1).strip()
    return candidate or None


def _normalize_headers(raw_header: Sequence[str], target_width: int) -> list[tuple[str, str]]:
    """规范化表头并返回 ``[(unique_name, original_name), ...]`` 列表。"""
    padded = list(raw_header)
    while len(padded) < target_width:
        padded.append("")

    seen: dict[str, int] = {}
    result: list[tuple[str, str]] = []
    for idx, cell in enumerate(padded):
        original = str(cell).strip()
        base_name = original or f"col_{idx + 1}"
        count = seen.get(base_name, 0) + 1
        seen[base_name] = count
        unique_name = base_name if count == 1 else f"{base_name}_{count}"
        result.append((unique_name, original or unique_name))
    return result


def _is_heterogeneous_table(
    raw_rows: Sequence[Sequence[str]],
    *,
    header_row_count: int,
    num_cols: int,
    merged_col_indices: Sequence[int],
) -> bool:
    """判定表格是否为异构或非规整合并表（行宽参差、横跨整行分组条带或多列非规整纵向合并）。

    异构表应保留在检索/HTML 表达中，不导出至列式 Parquet。
    """
    effective_rows = [
        [str(cell).strip() for cell in row]
        for row in raw_rows
        if row and any(str(cell).strip() for cell in row) and not is_markdown_separator_row([str(c) for c in row])
    ]
    if len(effective_rows) <= header_row_count:
        return False

    data_rows = effective_rows[header_row_count:]
    header_width = len(effective_rows[0])

    # 1. 行宽参差（如正文中穿插 2 列分组小节行或不同列数子表）
    if any(len(row) != header_width for row in data_rows):
        return True

    # 2. 数据行内存在横跨整行或 >=3 连续列的合并条带（colspan 展开后的重复非空文本）
    if num_cols >= 3:
        for row in data_rows:
            run_val = ""
            run_len = 0
            for cell in row:
                if cell and cell == run_val:
                    run_len += 1
                    if run_len >= 3:
                        return True
                else:
                    run_val = cell
                    run_len = 1 if cell else 0

    # 3. 超过半数列存在纵向合并（非规整表单矩阵，而非至多 1-2 个分组键列的规整台账）
    return num_cols >= 3 and len(merged_col_indices) >= max(2, (num_cols // 2) + 1)


def _clean_column_fast(
    col_raws: list[str],
    *,
    original_name: str,
) -> tuple[str, list[Any], int, str | None, list[str]]:
    """对单列原始字符串执行非数值短路径与 Polars 向量化量纲清洗，语义与逐格 ``clean_numeric_cell`` 严格等价。"""
    total_rows = len(col_raws)

    def _finish_string_column() -> tuple[str, list[Any], int, str | None, list[str]]:
        null_tokens = _NULL_TOKENS
        values: list[Any] = []
        non_null_count = 0
        for raw in col_raws:
            if not raw or raw.lower() in null_tokens:
                values.append(None)
            else:
                values.append(raw)
                non_null_count += 1
        return ("string", values, non_null_count, None, [])

    def _fallback_python_column() -> tuple[str, list[Any], int, str | None, list[str]]:
        cleaned_cells = [clean_numeric_cell(cell_raw) for cell_raw in col_raws]
        non_null_cells = [cell for cell in cleaned_cells if cell.value_type != "null"]
        non_null_types = {cell.value_type for cell in non_null_cells}
        if not non_null_cells:
            inferred_type = "string"
        elif non_null_types == {"integer"}:
            inferred_type = "integer"
        elif non_null_types <= {"integer", "float"}:
            inferred_type = "float"
        elif non_null_types == {"boolean"}:
            inferred_type = "boolean"
        else:
            inferred_type = "string"

        if inferred_type == "integer":
            col_values: list[Any] = [int(cell.value) if cell.value is not None else None for cell in cleaned_cells]
        elif inferred_type == "float":
            col_values = [float(cell.value) if cell.value is not None else None for cell in cleaned_cells]
        elif inferred_type == "boolean":
            col_values = [bool(cell.value) if cell.value is not None else None for cell in cleaned_cells]
        else:
            col_values = [cell.raw.strip() if cell.value_type != "null" else None for cell in cleaned_cells]

        unit_counter: Counter[str] = Counter()
        if inferred_type in {"integer", "float"}:
            for cell in non_null_cells:
                if cell.unit:
                    unit_counter[cell.unit] += 1
        detected_units = [unit for unit, _count in unit_counter.most_common()]
        primary_unit = detected_units[0] if detected_units else (_extract_header_unit(original_name) if inferred_type in {"integer", "float"} else None)
        if primary_unit and primary_unit not in detected_units:
            detected_units.append(primary_unit)
        return (inferred_type, col_values, len(non_null_cells), primary_unit, detected_units)

    if total_rows < _VECTORIZED_COL_MIN_ROWS:
        return _fallback_python_column()

    # 采样前 8 个非空值：若任一单元格为非数值/非布尔字符串或混合冲突类型，立即短路为 string 列
    null_tokens = _NULL_TOKENS
    probe_types: set[str] = set()
    probe_prefixes: set[str] = set()
    probe_suffixes: set[str] = set()
    probe_has_comma = False
    probed = 0
    for raw in col_raws:
        if not raw or raw.lower() in null_tokens:
            continue
        probe_cell = clean_numeric_cell(raw)
        if probe_cell.value_type == "string":
            return _finish_string_column()
        probe_types.add(probe_cell.value_type)
        if probe_cell.value_type in {"integer", "float"}:
            probe_match = _NUMERIC_CELL_PATTERN.match(raw)
            if probe_match is not None:
                probe_prefixes.add((probe_match.group("prefix") or "").strip())
                probe_suffixes.add((probe_match.group("suffix") or "").strip())
            if "," in raw:
                probe_has_comma = True
        probed += 1
        if len(probe_types) > 1 and not (probe_types <= {"integer", "float"}):
            return _finish_string_column()
        if probed >= 8:
            break

    if not probe_types:
        return ("string", [None] * total_rows, 0, None, [])

    raw_df = pl.DataFrame({"raw": pl.Series("raw", col_raws, dtype=pl.String)})
    lower_expr = pl.col("raw").str.to_lowercase()
    is_null_expr = lower_expr.is_in(_NULL_TOKENS_LIST)

    if probe_types == {"boolean"}:
        bool_df = raw_df.select(
            is_null_expr.alias("is_null"),
            lower_expr.is_in(_BOOL_TRUE_LIST).alias("is_true"),
            lower_expr.is_in(_BOOL_FALSE_LIST).alias("is_false"),
        )
        has_invalid_bool = bool(bool_df.select((~pl.col("is_null") & ~pl.col("is_true") & ~pl.col("is_false")).any()).item())
        if has_invalid_bool:
            return _finish_string_column()
        bool_series = bool_df.select(
            pl.when(pl.col("is_null")).then(None).when(pl.col("is_true")).then(True).otherwise(False).alias("v"),
        )["v"]
        non_null_count = total_rows - int(bool_series.null_count())
        return ("boolean", bool_series.to_list(), non_null_count, None, [])

    # 向量化数值清洗快速路径：当样本具有单一前后缀（含无单位）时直接以 Polars 字面量剥离 + Rust cast，免百分支正则编译开销
    if len(probe_prefixes) <= 1 and len(probe_suffixes) <= 1:
        p_str = next(iter(probe_prefixes), "")
        s_str = next(iter(probe_suffixes), "")
        cleaned_expr = pl.col("raw")
        if p_str:
            cleaned_expr = cleaned_expr.str.strip_prefix(p_str).str.strip_chars()
        if s_str:
            cleaned_expr = cleaned_expr.str.strip_suffix(s_str).str.strip_chars()
        if probe_has_comma:
            cleaned_expr = cleaned_expr.str.replace_all(",", "")

        non_null_expr = ~is_null_expr
        has_underscore_expr = non_null_expr & pl.col("raw").str.contains("_", literal=True)
        pref_ok_expr = pl.col("raw").str.starts_with(p_str) if p_str else pl.lit(True)
        suf_ok_expr = pl.col("raw").str.ends_with(s_str) if s_str else pl.lit(True)
        unit_consistent_expr = ~non_null_expr | (pref_ok_expr & suf_ok_expr)

        eval_df = raw_df.select(
            non_null_expr.alias("nn"),
            has_underscore_expr.alias("bad_us"),
            unit_consistent_expr.alias("u_ok"),
            cleaned_expr.str.contains(r"[.eE]").alias("is_flt"),
            pl.when(non_null_expr).then(cleaned_expr.cast(pl.Int64, strict=False)).otherwise(None).alias("vi"),
            pl.when(non_null_expr).then(cleaned_expr.cast(pl.Float64, strict=False)).otherwise(None).alias("vf"),
        )
        any_us, any_u_mismatch, any_flt, any_vi_fail, any_vf_fail = eval_df.select(
            pl.col("bad_us").any().alias("any_us"),
            (~pl.col("u_ok")).any().alias("any_u_mismatch"),
            (pl.col("nn") & pl.col("is_flt")).any().alias("any_flt"),
            (pl.col("nn") & pl.col("vi").is_null()).any().alias("any_vi_fail"),
            (pl.col("nn") & (pl.col("vf").is_null() | ~pl.col("vf").is_finite())).any().alias("any_vf_fail"),
        ).row(0)
        if not any_us and not any_u_mismatch:
            unit_str: str | None = None
            if p_str and s_str:
                unit_str = f"{p_str}/{s_str}"
            elif s_str:
                unit_str = s_str
            elif p_str:
                unit_str = p_str

            if not any_flt and not any_vi_fail:
                val_series = eval_df["vi"]
                non_null_count = total_rows - int(val_series.null_count())
                primary_unit = unit_str or _extract_header_unit(original_name)
                detected_units = [primary_unit] if primary_unit else []
                return ("integer", val_series.to_list(), non_null_count, primary_unit, detected_units)
            if any_flt and not any_vf_fail:
                val_series = eval_df["vf"]
                non_null_count = total_rows - int(val_series.null_count())
                primary_unit = unit_str or _extract_header_unit(original_name)
                detected_units = [primary_unit] if primary_unit else []
                return ("float", val_series.to_list(), non_null_count, primary_unit, detected_units)

    # 混合单位、非规整千分位或超 64 位整数等长尾列安全回退至逐单元格清洗，确保 100% 语义等价
    return _fallback_python_column()


def build_structured_table_from_rows(
    rows: Sequence[Sequence[str]],
    *,
    table_index: int = 0,
    node_id: str = "table-0",
    page_no: int = 1,
    table_title: str | None = None,
    kv_context: dict[str, Any] | None = None,
    min_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
    explicit_header_rows: int | None = None,
    vmerge_coords: Collection[tuple[int, int]] | None = None,
    allow_caret_sentinel: bool | None = None,
) -> ExtractedStructuredTable | None:
    """将二维字符串行矩阵（含 ``^`` 纵向合并续行前向填充与复合表头展平）清洗为列式结构表。

    若有效数据行数低于 ``min_rows``、无有效表头或属于异构/非规整合并表，则返回 ``None``（保留检索/HTML 轨）。
    """
    compiled = compile_logical_table(
        rows,
        max_header_rows=3,
        explicit_header_rows=explicit_header_rows,
        vmerge_coords=vmerge_coords,
        allow_caret_sentinel=allow_caret_sentinel,
    )
    if compiled is None or not compiled.logical_rows:
        return None

    header_row = compiled.header_row
    data_rows = compiled.logical_rows
    if len(data_rows) < min_rows:
        return None

    max_width = compiled.num_cols
    if max_width < 1:
        return None

    if _is_heterogeneous_table(
        rows,
        header_row_count=compiled.header_row_count,
        num_cols=max_width,
        merged_col_indices=compiled.merged_col_indices,
    ):
        return None

    normalized_headers = _normalize_headers(header_row, max_width)
    column_names = [name for name, _ in normalized_headers]

    typed_columns: dict[str, list[Any]] = {}
    raw_columns: dict[str, list[str]] = {}
    schema_columns: list[dict[str, Any]] = []
    unit_map: dict[str, str] = {}

    for col_idx, (col_name, original_name) in enumerate(normalized_headers):
        col_raws = [row[col_idx].strip() if col_idx < len(row) else "" for row in data_rows]
        inferred_type, col_values, non_null_count, primary_unit, detected_units = _clean_column_fast(
            col_raws,
            original_name=original_name,
        )
        if primary_unit:
            unit_map[col_name] = primary_unit

        sample_values: list[Any] = []
        sample_raw_values: list[str] = []
        for raw_val, val in zip(col_raws, col_values, strict=True):
            if val is not None:
                sample_values.append(val)
                sample_raw_values.append(raw_val)
                if len(sample_values) >= 3:
                    break

        typed_columns[col_name] = col_values
        raw_columns[col_name] = col_raws
        schema_columns.append(
            {
                "name": col_name,
                "original_name": original_name,
                "type": inferred_type,
                "unit": primary_unit,
                "units": detected_units,
                "nullable": non_null_count < len(data_rows),
                "non_null_count": non_null_count,
                "sample_values": sample_values,
                "sample_raw_values": sample_raw_values,
            },
        )

    schema_json: dict[str, Any] = {
        "format": COLUMNAR_FORMAT_VERSION,
        "columns": schema_columns,
        "column_names": column_names,
        "unit_map": unit_map,
    }
    return ExtractedStructuredTable(
        table_index=table_index,
        node_id=node_id,
        page_no=page_no,
        table_title=table_title.strip() if isinstance(table_title, str) and table_title.strip() else None,
        kv_context=dict(kv_context) if kv_context else None,
        row_count=len(data_rows),
        schema_json=schema_json,
        columns=typed_columns,
        raw_columns=raw_columns,
    )


def _extract_markdown_tables_from_text(text: str) -> list[list[list[str]]]:
    """从纯文本或 Markdown 切块中解析管道分隔表格矩阵。"""
    lines = text.splitlines()
    tables: list[list[list[str]]] = []
    idx = 0
    while idx < len(lines):
        stripped = lines[idx].strip()
        if "|" in stripped and stripped.count("|") >= 2:
            block_rows: list[list[str]] = []
            while idx < len(lines):
                row_line = lines[idx].strip()
                if not row_line or "|" not in row_line:
                    break
                if not _MARKDOWN_SEP_PATTERN.match(row_line):
                    inner = row_line.strip("|")
                    parsed = [cell.strip() for cell in inner.split("|")]
                    if any(parsed):
                        block_rows.append(parsed)
                idx += 1
            if len(block_rows) >= 2:
                tables.append(block_rows)
            continue
        idx += 1
    return tables


def extract_structured_tables(
    dom: UnifiedDOM | None = None,
    *,
    chunks: Sequence[ChunkRecord] | None = None,
    min_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
) -> list[ExtractedStructuredTable]:
    """从 UnifiedDOM（或回退切块列表）抽取有效数据行数 ``>= min_rows`` 的结构化表格。

    Args:
        dom: 已解析的统一文档结构树。
        chunks: 可选切块列表，仅当 ``dom`` 未提供时作为 Markdown 表格抽取回退输入。
        min_rows: 导出列存双轨的最小有效数据行数阈值，默认 20。

    Returns:
        满足行数阈值的 ``ExtractedStructuredTable`` 列表。
    """
    threshold = max(1, int(min_rows))
    extracted: list[ExtractedStructuredTable] = []

    if dom is not None:
        table_counter = 0

        def _walk(nodes: Sequence[DOMNode]) -> None:
            nonlocal table_counter
            for node in nodes:
                if node.layer in {ContentLayer.INVISIBLE, ContentLayer.NOTES}:
                    continue
                grid = node.table_grid
                if node.kind == "table" and grid is not None:
                    raw_rows, explicit_hdr, vmerge_set, allow_caret = grid.compile_inputs()
                    built = build_structured_table_from_rows(
                        raw_rows,
                        table_index=table_counter,
                        node_id=node.node_id,
                        page_no=node.page_no,
                        table_title=node.title or None,
                        kv_context=dict(node.kv_header) if node.kv_header else None,
                        min_rows=threshold,
                        explicit_header_rows=explicit_hdr,
                        vmerge_coords=vmerge_set,
                        allow_caret_sentinel=allow_caret,
                    )
                    if built is not None:
                        extracted.append(built)
                        table_counter += 1
                if node.children:
                    _walk(node.children)

        _walk(dom.root_nodes)
        return extracted

    if chunks:
        table_counter = 0
        for chunk in chunks:
            raw_source = chunk.raw_text or chunk.chunk_text
            for matrix in _extract_markdown_tables_from_text(raw_source):
                built = build_structured_table_from_rows(
                    matrix,
                    table_index=table_counter,
                    node_id=chunk.node_id,
                    page_no=chunk.page_start,
                    table_title=chunk.heading_path or chunk.doc_title,
                    kv_context=None,
                    min_rows=threshold,
                )
                if built is not None:
                    extracted.append(built)
                    table_counter += 1

    return extracted


def _infer_column_type_from_values(values: Sequence[Any]) -> str:
    """在缺少显式 schema 列定义时，从列值列表安全推导逻辑类型。"""
    non_null = [v for v in values if v is not None]
    if not non_null:
        return "string"
    if all(isinstance(v, bool) for v in non_null):
        return "boolean"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
        return "integer"
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
        return "float"
    return "string"


def _logical_type_to_polars_dtype(logical_type: str) -> pl.DataType:
    """将逻辑列类型字符串映射为强类型 Polars DataType。"""
    if logical_type == "integer":
        return pl.Int64()
    if logical_type == "float":
        return pl.Float64()
    if logical_type == "boolean":
        return pl.Boolean()
    return pl.String()


def _arrow_type_to_logical_type(arrow_type: pa.DataType) -> str:
    """将 PyArrow 字段类型反向映射为逻辑列类型。"""
    if pa.types.is_boolean(arrow_type):
        return "boolean"
    if pa.types.is_integer(arrow_type):
        return "integer"
    if pa.types.is_floating(arrow_type) or pa.types.is_decimal(arrow_type):
        return "float"
    return "string"


def _coerce_series_values(values: Sequence[Any], logical_type: str) -> list[Any]:
    """按目标逻辑类型规范化列值序列，避免混合类型导致 Polars Series 构造异常。"""
    if logical_type == "integer":
        return [int(v) if v is not None else None for v in values]
    if logical_type == "float":
        return [float(v) if v is not None else None for v in values]
    if logical_type == "boolean":
        return [bool(v) if v is not None else None for v in values]
    return [str(v) if v is not None else None for v in values]


def _payload_to_arrow_table(payload: Mapping[str, Any]) -> tuple[pa.Table, dict[str, Any]]:
    """使用 Polars 构造强类型列存 DataFrame 与伴随 ``__raw__`` 原始文本列，转换为附带元数据的 PyArrow Table。"""
    raw_schema = payload.get("schema")
    schema_obj: Mapping[str, Any] = raw_schema if isinstance(raw_schema, Mapping) else {}
    raw_cols_candidate = schema_obj.get("columns")
    raw_col_defs: Sequence[Any] = raw_cols_candidate if isinstance(raw_cols_candidate, Sequence) else []
    raw_columns_obj = payload.get("columns")
    columns_data: Mapping[str, Any] = raw_columns_obj if isinstance(raw_columns_obj, Mapping) else {}
    raw_display_obj = payload.get("raw_columns")
    raw_columns_data: Mapping[str, Any] = raw_display_obj if isinstance(raw_display_obj, Mapping) else {}

    schema_types: dict[str, str] = {}
    schema_units: dict[str, str | None] = {}
    ordered_columns: list[str] = []
    for col_def in raw_col_defs:
        if not isinstance(col_def, Mapping) or "name" not in col_def:
            continue
        col_name = str(col_def["name"])
        if col_name in columns_data and col_name not in ordered_columns:
            ordered_columns.append(col_name)
        schema_types[col_name] = str(col_def.get("type") or "string")
        unit_val = col_def.get("unit")
        schema_units[col_name] = str(unit_val) if isinstance(unit_val, str) and unit_val else None

    for key in columns_data:
        col_name = str(key)
        if col_name not in ordered_columns:
            ordered_columns.append(col_name)

    if payload.get("row_count") is not None:
        row_count = int(payload["row_count"])
    elif ordered_columns:
        row_count = len(columns_data[ordered_columns[0]])
    else:
        row_count = 0

    existing_col_set = set(ordered_columns)
    series_list: list[pl.Series] = []
    column_types: dict[str, str] = {}
    column_units: dict[str, str | None] = {}
    raw_column_map: dict[str, str] = {}

    for col_name in ordered_columns:
        raw_vals_list = list(columns_data.get(col_name, []))
        logical_type = schema_types.get(col_name) or _infer_column_type_from_values(raw_vals_list)
        column_types[col_name] = logical_type
        column_units[col_name] = schema_units.get(col_name)
        coerced_vals = _coerce_series_values(raw_vals_list, logical_type)
        series_list.append(pl.Series(name=col_name, values=coerced_vals, dtype=_logical_type_to_polars_dtype(logical_type)))

        if col_name in raw_columns_data:
            raw_display_vals = [str(v) for v in raw_columns_data[col_name]]
            differs = len(raw_display_vals) != len(coerced_vals) or any(
                raw_val != ("" if cleaned_val is None else str(cleaned_val)) for cleaned_val, raw_val in zip(coerced_vals, raw_display_vals, strict=True)
            )
            if differs:
                candidate_raw_name = f"{RAW_COLUMN_PREFIX}{col_name}"
                while candidate_raw_name in existing_col_set:
                    candidate_raw_name = f"{RAW_COLUMN_PREFIX}{candidate_raw_name}"
                existing_col_set.add(candidate_raw_name)
                aligned_raws = list(raw_display_vals[: len(coerced_vals)])
                if len(aligned_raws) < len(coerced_vals):
                    aligned_raws.extend([""] * (len(coerced_vals) - len(aligned_raws)))
                series_list.append(pl.Series(name=candidate_raw_name, values=aligned_raws, dtype=pl.String()))
                raw_column_map[col_name] = candidate_raw_name

    df = pl.DataFrame(series_list) if series_list else pl.DataFrame()
    arrow_table: pa.Table = df.to_arrow()

    loom_meta: dict[str, Any] = {
        "format": COLUMNAR_FORMAT_VERSION,
        "table_uid": payload.get("table_uid"),
        "table_title": payload.get("table_title"),
        "node_id": payload.get("node_id"),
        "page_no": payload.get("page_no"),
        "row_count": row_count,
        "kv_context": dict(payload["kv_context"]) if isinstance(payload.get("kv_context"), Mapping) else None,
        "schema": dict(schema_obj),
        "column_names": ordered_columns,
        "column_types": column_types,
        "column_units": column_units,
        "raw_column_names": list(raw_column_map.values()),
        "raw_column_map": raw_column_map,
    }
    existing_metadata = dict(arrow_table.schema.metadata or {})
    existing_metadata[PARQUET_META_KEY] = json.dumps(loom_meta, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    arrow_table = arrow_table.replace_schema_metadata(existing_metadata)
    return arrow_table, loom_meta


def serialize_columnar_table(payload: Mapping[str, Any]) -> bytes:
    """将结构化表格列式载荷编码为标准 Zstd 压缩的 Apache Parquet（``PAR1``）字节流。

    通过 ``Polars`` 构造强类型列与伴随 ``__raw__<col>`` 原始展示列，转换为 ``PyArrow`` 表并附加
    ``b"loom_table_meta"`` 元数据后写出标准 ``.parquet`` 二进制流。
    """
    arrow_table, _loom_meta = _payload_to_arrow_table(payload)
    buf = io.BytesIO()
    pq.write_table(arrow_table, buf, compression="zstd")
    return buf.getvalue()


def _synthesize_meta_from_arrow(arrow_table: pa.Table) -> dict[str, Any]:
    """当读取外部未附带 ``loom_table_meta`` 的标准 Parquet 文件时，按 Arrow Schema 推导表元数据。"""
    logical_cols: list[str] = []
    raw_col_map: dict[str, str] = {}
    all_names = list(arrow_table.column_names)
    for name in all_names:
        if name.startswith(RAW_COLUMN_PREFIX):
            target = name[len(RAW_COLUMN_PREFIX) :]
            if target in all_names:
                raw_col_map[target] = name
                continue
        logical_cols.append(name)

    col_types: dict[str, str] = {}
    col_units: dict[str, str | None] = {}
    schema_cols: list[dict[str, Any]] = []
    for name in logical_cols:
        field = arrow_table.schema.field(name)
        inferred = _arrow_type_to_logical_type(field.type)
        col_types[name] = inferred
        col_units[name] = None
        schema_cols.append(
            {
                "name": name,
                "original_name": name,
                "type": inferred,
                "unit": None,
                "units": [],
                "nullable": field.nullable,
                "non_null_count": arrow_table.num_rows - int(arrow_table.column(name).null_count),
                "sample_values": [],
                "sample_raw_values": [],
            },
        )
    return {
        "format": COLUMNAR_FORMAT_VERSION,
        "table_uid": None,
        "table_title": None,
        "node_id": None,
        "page_no": None,
        "row_count": int(arrow_table.num_rows),
        "kv_context": None,
        "schema": {
            "format": COLUMNAR_FORMAT_VERSION,
            "columns": schema_cols,
            "column_names": logical_cols,
            "unit_map": {},
        },
        "column_names": logical_cols,
        "column_types": col_types,
        "column_units": col_units,
        "raw_column_names": list(raw_col_map.values()),
        "raw_column_map": raw_col_map,
    }


def deserialize_parquet_arrow_table(
    blob: bytes,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_TABLE_BYTES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES,
) -> tuple[pa.Table, dict[str, Any]]:
    """有界读取并校验 Apache Parquet 字节流，预检 Footer 元数据防止 Parquet 解压炸弹耗尽内存。"""
    max_compressed_limit = max(1, int(max_compressed_bytes))
    max_uncompressed_limit = max(1, int(max_uncompressed_bytes))

    if len(blob) > max_compressed_limit:
        raise CustomException(
            status_code=413,
            detail=f"结构化表格列存压缩数据超出安全上限（{len(blob)} > {max_compressed_limit} 字节）",
            custom_code=41302,
        )

    if len(blob) < 12 or blob[:4] != PARQUET_MAGIC or blob[-4:] != PARQUET_MAGIC:
        raise CustomException(
            status_code=500,
            detail="结构化表格 Parquet 列存数据损坏，无法解析",
            custom_code=50041,
        )

    try:
        pf = pq.ParquetFile(io.BytesIO(blob))
        file_meta = pf.metadata
        num_rows = int(file_meta.num_rows)
        if num_rows > max_uncompressed_limit:
            raise CustomException(
                status_code=413,
                detail=f"结构化表格 Parquet 行数超出安全上限（{num_rows} > {max_uncompressed_limit}）",
                custom_code=41302,
            )

        total_meta_uncompressed = 0
        for rg_idx in range(file_meta.num_row_groups):
            rg = file_meta.row_group(rg_idx)
            rg_bytes = int(rg.total_byte_size)
            col_bytes = sum(int(rg.column(c_idx).total_uncompressed_size) for c_idx in range(rg.num_columns))
            total_meta_uncompressed += max(rg_bytes, col_bytes)

        if total_meta_uncompressed > max_uncompressed_limit:
            raise CustomException(
                status_code=413,
                detail=f"结构化表格 Parquet 解压体积超出安全上限（{total_meta_uncompressed} > {max_uncompressed_limit} 字节）",
                custom_code=41302,
            )

        if file_meta.num_row_groups == 0:
            arrow_table = pf.read()
        else:
            rg_tables: list[pa.Table] = []
            accumulated_nbytes = 0
            for rg_idx in range(file_meta.num_row_groups):
                rg_table = pf.read_row_group(rg_idx)
                accumulated_nbytes += int(rg_table.nbytes)
                if accumulated_nbytes > max_uncompressed_limit:
                    raise CustomException(
                        status_code=413,
                        detail=f"结构化表格 Parquet 展开体积超出安全上限（{accumulated_nbytes} > {max_uncompressed_limit} 字节）",
                        custom_code=41302,
                    )
                rg_tables.append(rg_table)
            arrow_table = rg_tables[0] if len(rg_tables) == 1 else pa.concat_tables(rg_tables)
    except CustomException:
        raise
    except (pa.ArrowInvalid, pa.ArrowException, OSError, ValueError) as exc:
        raise CustomException(
            status_code=500,
            detail="结构化表格 Parquet 列存数据损坏，无法解析",
            custom_code=50041,
        ) from exc

    raw_schema_meta = arrow_table.schema.metadata or pf.schema_arrow.metadata or {}
    meta_bytes = raw_schema_meta.get(PARQUET_META_KEY)
    if meta_bytes is not None:
        try:
            loom_meta = json.loads(meta_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CustomException(
                status_code=500,
                detail="结构化表格 Parquet 元数据载荷损坏",
                custom_code=50042,
            ) from exc
        if not isinstance(loom_meta, dict) or not isinstance(loom_meta.get("schema"), dict):
            raise CustomException(
                status_code=500,
                detail="结构化表格 Parquet 元数据格式不合法",
                custom_code=50042,
            )
    else:
        loom_meta = _synthesize_meta_from_arrow(arrow_table)

    return arrow_table, loom_meta


def deserialize_columnar_table(
    blob: bytes,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_TABLE_BYTES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES,
) -> dict[str, Any]:
    """有界解析 Apache Parquet（``PAR1``）列存字节流，并兼容旧版 ``.json.zlib`` 有界解压回退。"""
    max_compressed_limit = max(1, int(max_compressed_bytes))
    max_uncompressed_limit = max(1, int(max_uncompressed_bytes))

    if len(blob) > max_compressed_limit:
        raise CustomException(
            status_code=413,
            detail=f"结构化表格列存压缩数据超出安全上限（{len(blob)} > {max_compressed_limit} 字节）",
            custom_code=41302,
        )

    if blob[:4] == PARQUET_MAGIC:
        arrow_table, loom_meta = deserialize_parquet_arrow_table(
            blob,
            max_compressed_bytes=max_compressed_limit,
            max_uncompressed_bytes=max_uncompressed_limit,
        )
        py_dict = arrow_table.to_pydict()
        raw_col_map: dict[str, str] = dict(loom_meta.get("raw_column_map") or {})
        raw_logical_cols = loom_meta.get("column_names")
        if isinstance(raw_logical_cols, list):
            logical_cols = [str(c) for c in raw_logical_cols]
        else:
            raw_set = set(raw_col_map.values())
            logical_cols = [c for c in arrow_table.column_names if c not in raw_set]

        columns: dict[str, list[Any]] = {col: list(py_dict.get(col, [])) for col in logical_cols}
        raw_columns: dict[str, list[str]] = {}
        for col in logical_cols:
            raw_col_name = raw_col_map.get(col)
            if raw_col_name and raw_col_name in py_dict:
                raw_columns[col] = ["" if v is None else str(v) for v in py_dict[raw_col_name]]
            else:
                raw_columns[col] = ["" if v is None else str(v) for v in columns[col]]

        meta_row_count = loom_meta.get("row_count")
        resolved_row_count = int(meta_row_count) if meta_row_count is not None else int(arrow_table.num_rows)
        return {
            "format": str(loom_meta.get("format") or COLUMNAR_FORMAT_VERSION),
            "table_uid": loom_meta.get("table_uid"),
            "table_title": loom_meta.get("table_title"),
            "node_id": loom_meta.get("node_id"),
            "page_no": loom_meta.get("page_no"),
            "row_count": resolved_row_count,
            "kv_context": loom_meta.get("kv_context"),
            "schema": dict(loom_meta.get("schema") or {}),
            "columns": columns,
            "raw_columns": raw_columns,
        }

    # 兼容历史遗留非 PAR1 的 .json.zlib 列存对象（保留严格有界解压防炸弹）。
    try:
        decompressor = zlib.decompressobj()
        raw = decompressor.decompress(blob, max_uncompressed_limit + 1)
        if len(raw) > max_uncompressed_limit or bool(decompressor.unconsumed_tail):
            raise CustomException(
                status_code=413,
                detail=f"结构化表格列存解压体积超出安全上限（>{max_uncompressed_limit} 字节）",
                custom_code=41302,
            )
        if not decompressor.eof:
            raise zlib.error("不完整的 zlib 压缩流")
        parsed = json.loads(raw.decode("utf-8"))
    except CustomException:
        raise
    except (zlib.error, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CustomException(
            status_code=500,
            detail="结构化表格列存数据损坏，无法解析",
            custom_code=50041,
        ) from exc

    if not isinstance(parsed, dict) or not isinstance(parsed.get("columns"), dict) or not isinstance(parsed.get("schema"), dict):
        raise CustomException(
            status_code=500,
            detail="结构化表格列存载荷格式不合法",
            custom_code=50042,
        )
    return parsed


def _parse_order_by_string(raw_expr: str) -> list[dict[str, str]]:
    """将字符串简写排序表达式（如 ``'-col'``、``'col desc'``、``'a, -b'``）规范化为标准排序规则列表。"""
    cleaned = raw_expr.strip()
    if not cleaned:
        raise CustomException(status_code=400, detail="order_by 排序列名不能为空", custom_code=40046)

    parsed_rules: list[dict[str, str]] = []
    for raw_part in cleaned.split(","):
        part = raw_part.strip()
        if not part:
            raise CustomException(status_code=400, detail="order_by 包含空的排序项", custom_code=40046)

        direction = "asc"
        if part.startswith("-"):
            direction = "desc"
            col_expr = part[1:].strip()
        elif part.startswith("+"):
            direction = "asc"
            col_expr = part[1:].strip()
        else:
            match = _ORDER_BY_DIR_SUFFIX_PATTERN.match(part)
            if match is not None:
                col_expr = match.group("col").strip()
                direction = match.group("dir").strip().lower()
            else:
                col_expr = part

        if not col_expr:
            raise CustomException(status_code=400, detail="order_by 排序列名不能为空", custom_code=40046)
        parsed_rules.append({"column": col_expr, "direction": direction})

    return parsed_rules


def normalize_order_by_spec(raw_order_by: Any) -> list[dict[str, str]]:
    """将多种形式的 ``order_by`` 入参（字符串简写、单对象或规则列表）规范化为 ``[{"column", "direction"}]``。"""
    if raw_order_by is None:
        return []
    if isinstance(raw_order_by, str):
        return _parse_order_by_string(raw_order_by)
    if isinstance(raw_order_by, Mapping):
        raw_items: list[Any] = [raw_order_by]
    elif isinstance(raw_order_by, Sequence) and not isinstance(raw_order_by, (str, bytes)):
        raw_items = list(raw_order_by)
    else:
        raise CustomException(status_code=400, detail="order_by 必须为排序规则列表或字符串简写", custom_code=40046)

    normalized: list[dict[str, str]] = []
    for item in raw_items:
        if isinstance(item, str):
            normalized.extend(_parse_order_by_string(item))
        elif isinstance(item, Mapping):
            raw_col = str(item.get("column") or "").strip()
            direction = str(item.get("direction") or "asc").strip().lower()
            if direction not in SUPPORTED_SORT_DIRECTIONS:
                raise CustomException(
                    status_code=400,
                    detail=f"不支持的排序方向 '{direction}'，仅允许 asc 或 desc",
                    custom_code=40046,
                )
            normalized.append({"column": raw_col, "direction": direction})
        else:
            raise CustomException(status_code=400, detail="单条排序规则必须为对象字典或字符串简写", custom_code=40046)
    return normalized


def _resolve_column_name(
    requested: str,
    *,
    valid_columns: Sequence[str],
    original_to_name: Mapping[str, str],
    auto_correct: bool,
    corrections: dict[str, str],
) -> str:
    """按严格白名单校验列名；未知列名时用 difflib 给出高置信度建议或按需自动纠偏。"""
    candidate = str(requested).strip()
    if candidate in valid_columns:
        return candidate
    if candidate in original_to_name:
        return original_to_name[candidate]

    suggestions = difflib.get_close_matches(candidate, list(valid_columns), n=3, cutoff=FUZZY_COLUMN_CUTOFF)
    if auto_correct and suggestions:
        corrected = suggestions[0]
        corrections[candidate] = corrected
        return corrected

    available_str = ", ".join(valid_columns)
    if suggestions:
        suggestion_str = ", ".join(suggestions)
        detail = f"未知列名 '{candidate}'，您是否想查询: {suggestion_str}（可用列: {available_str}）"
    else:
        detail = f"未知列名 '{candidate}'（可用列: {available_str}）"
    raise CustomException(
        status_code=400,
        detail=detail,
        custom_code=40041,
        data={
            "unknown_column": candidate,
            "suggestions": suggestions,
            "available_columns": list(valid_columns),
        },
    )


def _coerce_numeric_operand(value: Any, *, column: str) -> float:
    """将过滤操作数规范化为有限浮点数值，支持带单位字符串（如 ``100ms``、``99.5%``）。"""
    if isinstance(value, bool):
        raise CustomException(
            status_code=400,
            detail=f"数值列 '{column}' 的过滤值不能为布尔值",
            custom_code=40044,
        )
    if isinstance(value, (int, float)):
        num = float(value)
        if not math.isfinite(num):
            raise CustomException(
                status_code=400,
                detail=f"数值列 '{column}' 的过滤值必须为有限实数",
                custom_code=40044,
            )
        return num
    if isinstance(value, str):
        cleaned = clean_numeric_cell(value)
        if cleaned.value_type in {"integer", "float"} and isinstance(cleaned.value, (int, float)):
            return float(cleaned.value)
    raise CustomException(
        status_code=400,
        detail=f"数值列 '{column}' 需要可解析的数值比较条件，收到: {value!r}",
        custom_code=40044,
    )


def _coerce_boolean_operand(value: Any, *, column: str) -> bool:
    """将过滤操作数规范化为布尔值。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in _BOOL_TRUE_TOKENS:
            return True
        if lowered in _BOOL_FALSE_TOKENS:
            return False
    raise CustomException(
        status_code=400,
        detail=f"布尔列 '{column}' 需要布尔过滤值，收到: {value!r}",
        custom_code=40044,
    )


def _round_stat(value: float) -> float:
    """对数值统计结果执行 6 位有效小数规整，消除二进制浮点尾差。"""
    return round(float(value), 6)


def _normalize_duckdb_value(value: Any, *, logical_type: str | None = None, round_float: bool = False) -> Any:
    """将 DuckDB 返回值规范化为标准 JSON 兼容 Python 标量。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, Decimal):
        if logical_type == "integer":
            return int(value)
        return _round_stat(float(value)) if round_float else float(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return _round_stat(value) if round_float else value
    if isinstance(value, int):
        return int(value)
    return value


def validate_readonly_duckdb_sql(
    sql: str,
    allowed_columns: Collection[str],
    *,
    allowed_tables: Collection[str] = (AUTHORIZED_TABLE_NAME,),
) -> exp.Select:
    """使用 SQLGlot 解析并严格校验只读 DuckDB SELECT 语句 AST，拒绝一切 DDL/DML/外部 I/O 与越权列访问。"""
    stripped = sql.strip()
    if not stripped:
        raise CustomException(status_code=400, detail="待校验 SQL 语句不能为空", custom_code=40047)

    try:
        parsed_statements = [stmt for stmt in sqlglot.parse(stripped, read="duckdb") if stmt is not None]
    except sqlglot.errors.ParseError as exc:
        raise CustomException(status_code=400, detail=f"SQLGlot 方言解析失败: {exc}", custom_code=40047) from exc

    if len(parsed_statements) != 1:
        raise CustomException(
            status_code=400,
            detail="安全门禁仅允许执行单条只读 SELECT 语句",
            custom_code=40047,
        )

    try:
        tree = sqlglot.parse_one(stripped, read="duckdb")
    except sqlglot.errors.ParseError as exc:
        raise CustomException(status_code=400, detail=f"SQLGlot 单语句解析失败: {exc}", custom_code=40047) from exc

    if not isinstance(tree, exp.Select):
        raise CustomException(
            status_code=400,
            detail=f"安全门禁仅允许只读 SELECT 语句，已拦截: {type(tree).__name__}",
            custom_code=40047,
        )

    allowed_table_set = {str(tbl) for tbl in allowed_tables}
    allowed_col_set = {str(col) for col in allowed_columns}

    table_nodes: list[exp.Table] = []
    for node in tree.walk():
        if isinstance(node, _FORBIDDEN_SQL_NODES):
            raise CustomException(
                status_code=400,
                detail=f"安全门禁已拦截禁止的 SQL 语句或表达式节点: {type(node).__name__}",
                custom_code=40047,
            )
        if isinstance(node, exp.Star) and not isinstance(node.parent, exp.Count):
            raise CustomException(
                status_code=400,
                detail="安全门禁禁止使用通配符 SELECT *，请显式指定授权列名",
                custom_code=40047,
            )
        if isinstance(node, exp.Anonymous):
            fn_name = (node.name or node.sql_name() or "anonymous").lower()
            raise CustomException(
                status_code=400,
                detail=f"安全门禁已拦截未授权函数或表函数调用: {fn_name}",
                custom_code=40047,
            )
        if isinstance(node, exp.Func):
            sql_fn = (node.sql_name() or "").lower()
            node_fn = str(getattr(node, "name", "") or "").lower()
            if sql_fn in _FORBIDDEN_EXTERNAL_FUNCTIONS or node_fn in _FORBIDDEN_EXTERNAL_FUNCTIONS or sql_fn.startswith("read_") or node_fn.startswith("read_"):
                raise CustomException(
                    status_code=400,
                    detail=f"安全门禁已拦截外部 I/O 或系统探测函数: {sql_fn or node_fn}",
                    custom_code=40047,
                )
        if isinstance(node, exp.Table):
            table_nodes.append(node)
            if not isinstance(node.this, exp.Identifier):
                raise CustomException(
                    status_code=400,
                    detail="安全门禁已拦截非标识符表数据源或表函数",
                    custom_code=40047,
                )
            if node.db or node.catalog:
                raise CustomException(
                    status_code=400,
                    detail="安全门禁禁止跨库或跨 Schema 表访问",
                    custom_code=40047,
                )
            if node.name not in allowed_table_set:
                raise CustomException(
                    status_code=400,
                    detail=f"安全门禁已拦截未授权表访问: {node.name}",
                    custom_code=40047,
                )

    if not table_nodes:
        raise CustomException(
            status_code=400,
            detail="安全门禁要求只读查询必须显式访问已授权表对象",
            custom_code=40047,
        )

    select_aliases: set[str] = {expr.alias for expr in tree.expressions if isinstance(expr, exp.Alias) and expr.alias}
    sorted_allowed_cols = sorted(allowed_col_set)

    for col_node in tree.find_all(exp.Column):
        if col_node.table and col_node.table not in allowed_table_set:
            raise CustomException(
                status_code=400,
                detail=f"安全门禁已拦截未授权表限定符: {col_node.table}",
                custom_code=40047,
            )
        col_name = col_node.name
        in_order_by = col_node.find_ancestor(exp.Order) is not None
        effective_allowed = (allowed_col_set | select_aliases) if in_order_by else allowed_col_set
        if col_name not in effective_allowed:
            suggestions = difflib.get_close_matches(col_name, sorted_allowed_cols, n=3, cutoff=FUZZY_COLUMN_CUTOFF)
            available_str = ", ".join(sorted_allowed_cols)
            if suggestions:
                detail = f"未知列名 '{col_name}'，您是否想查询: {', '.join(suggestions)}（可用列: {available_str}）"
            else:
                detail = f"未知列名 '{col_name}'（可用列: {available_str}）"
            raise CustomException(
                status_code=400,
                detail=detail,
                custom_code=40041,
                data={
                    "unknown_column": col_name,
                    "suggestions": suggestions,
                    "available_columns": sorted_allowed_cols,
                },
            )

    return tree


def create_locked_duckdb_sandbox(
    arrow_table: pa.Table,
    *,
    table_name: str = AUTHORIZED_TABLE_NAME,
) -> duckdb.DuckDBPyConnection:
    """创建并锁定内存只读 DuckDB 沙箱，注册已授权 Arrow 表后立即关闭外部访问、扩展加载并锁定配置。"""
    conn = duckdb.connect(":memory:")
    try:
        conn.register(table_name, arrow_table)
        conn.execute("SET enable_external_access = false")
        conn.execute("SET autoinstall_known_extensions = false")
        conn.execute("SET autoload_known_extensions = false")
        conn.execute("SET memory_limit = '256MB'")
        conn.execute("SET threads = 2")
        conn.execute("SET lock_configuration = true")
    except Exception:
        conn.close()
        raise
    return conn


def _compile_filter_expression(
    *,
    col_name: str,
    col_type: str,
    op: str,
    target_value: Any,
    raw_column_map: Mapping[str, str],
    params: list[Any],
) -> exp.Expression:
    """将单条过滤条件编译为参数化 SQLGlot AST 布尔表达式（绝不将用户值拼接进 SQL 字符串）。"""
    col_expr = exp.column(col_name, quoted=True)

    if op == "in":
        if not isinstance(target_value, (list, tuple, set)):
            raise CustomException(
                status_code=400,
                detail=f"操作符 'in' 要求 value 为数组列表（列: {col_name}）",
                custom_code=40044,
            )
        has_null = any(item is None for item in target_value)
        non_null_raw = [item for item in target_value if item is not None]
        if col_type in {"integer", "float"}:
            coerced_items: list[Any] = [_coerce_numeric_operand(item, column=col_name) for item in non_null_raw]
        elif col_type == "boolean":
            coerced_items = [_coerce_boolean_operand(item, column=col_name) for item in non_null_raw]
        else:
            coerced_items = [str(item) for item in non_null_raw]

        if not coerced_items and not has_null:
            return exp.Boolean(this=False)
        if not coerced_items and has_null:
            return exp.Is(this=col_expr, expression=exp.Null())

        placeholders = [exp.Placeholder() for _ in coerced_items]
        params.extend(coerced_items)
        in_expr: exp.Expression = exp.In(this=col_expr, expressions=placeholders)
        if has_null:
            return exp.Paren(this=exp.Or(this=in_expr, expression=exp.Is(this=col_expr, expression=exp.Null())))
        return in_expr

    if op == "contains":
        if target_value is None:
            return exp.Boolean(this=False)
        raw_col_name = raw_column_map.get(col_name)
        target_col_expr = exp.column(raw_col_name, quoted=True) if (col_type in {"integer", "float"} and raw_col_name) else col_expr
        haystack_expr = exp.Lower(
            this=exp.Coalesce(
                this=exp.Cast(this=target_col_expr, to=exp.DataType.build("VARCHAR")),
                expressions=[exp.Literal.string("")],
            ),
        )
        params.append(str(target_value))
        return exp.Contains(this=haystack_expr, expression=exp.Lower(this=exp.Placeholder()))

    if target_value is None:
        if op == "eq":
            return exp.Is(this=col_expr, expression=exp.Null())
        if op == "ne":
            return exp.Not(this=exp.Is(this=col_expr, expression=exp.Null()))
        return exp.Boolean(this=False)

    if col_type in {"integer", "float"}:
        bound_val: Any = _coerce_numeric_operand(target_value, column=col_name)
    elif col_type == "boolean":
        if op not in {"eq", "ne"}:
            raise CustomException(
                status_code=400,
                detail=f"布尔列 '{col_name}' 不支持大小比较操作符 '{op}'",
                custom_code=40044,
            )
        bound_val = _coerce_boolean_operand(target_value, column=col_name)
    else:
        bound_val = str(target_value)

    params.append(bound_val)
    placeholder = exp.Placeholder()
    if op == "eq":
        return exp.EQ(this=col_expr, expression=placeholder)
    if op == "ne":
        return exp.Paren(
            this=exp.Or(
                this=exp.Is(this=col_expr, expression=exp.Null()),
                expression=exp.NEQ(this=col_expr, expression=placeholder),
            ),
        )
    if op == "gt":
        return exp.GT(this=col_expr, expression=placeholder)
    if op == "gte":
        return exp.GTE(this=col_expr, expression=placeholder)
    if op == "lt":
        return exp.LT(this=col_expr, expression=placeholder)
    if op == "lte":
        return exp.LTE(this=col_expr, expression=placeholder)
    return exp.Boolean(this=False)


def _compile_where_clause(
    resolved_filters: Sequence[tuple[str, str, Any]],
    *,
    column_types: Mapping[str, str],
    raw_column_map: Mapping[str, str],
) -> tuple[exp.Expression | None, list[Any]]:
    """将全部过滤条件合取编译为单一 SQLGlot WHERE 表达式与参数绑定列表。"""
    params: list[Any] = []
    combined: exp.Expression | None = None
    for col_name, op, target_val in resolved_filters:
        cond = _compile_filter_expression(
            col_name=col_name,
            col_type=column_types.get(col_name, "string"),
            op=op,
            target_value=target_val,
            raw_column_map=raw_column_map,
            params=params,
        )
        combined = cond if combined is None else exp.And(this=combined, expression=cond)
    return combined, params


def _build_summary_stats_sql(
    *,
    numeric_columns: Sequence[str],
    where_expr: exp.Expression | None,
) -> str:
    """使用 SQLGlot AST 构建在 DuckDB 内一步完成全量过滤集数值列 summary_stats 的只读 SELECT SQL。"""
    projections: list[exp.Expression] = [
        exp.Alias(this=exp.Count(this=exp.Star()), alias=exp.to_identifier(_TOTAL_FILTERED_ALIAS, quoted=True)),
    ]
    for idx, col_name in enumerate(numeric_columns):
        col_expr = exp.column(col_name, quoted=True)
        projections.extend(
            [
                exp.Alias(this=exp.Count(this=col_expr), alias=exp.to_identifier(f"__cnt_{idx}", quoted=True)),
                exp.Alias(this=exp.Min(this=col_expr), alias=exp.to_identifier(f"__min_{idx}", quoted=True)),
                exp.Alias(this=exp.Max(this=col_expr), alias=exp.to_identifier(f"__max_{idx}", quoted=True)),
                exp.Alias(this=exp.Sum(this=col_expr), alias=exp.to_identifier(f"__sum_{idx}", quoted=True)),
                exp.Alias(this=exp.Avg(this=col_expr), alias=exp.to_identifier(f"__avg_{idx}", quoted=True)),
            ],
        )

    stmt = exp.select(*projections).from_(exp.table_(AUTHORIZED_TABLE_NAME, quoted=True))
    if where_expr is not None:
        stmt = stmt.where(where_expr.copy())
    return stmt.sql(dialect="duckdb")


def execute_arrow_table_query(
    arrow_table: pa.Table,
    table_meta: Mapping[str, Any],
    query_spec: Mapping[str, Any],
    *,
    max_scan_rows: int = DEFAULT_MAX_SCAN_ROWS,
    timeout_ms: int = DEFAULT_QUERY_TIMEOUT_MS,
) -> dict[str, Any]:
    """在锁定只读 DuckDB 沙箱中对 PyArrow 表执行 SQLGlot 校验后的参数化只读查询 DSL。

    支持 ``select``、``filters``（``eq/ne/gt/gte/lt/lte/in/contains``）、``group_by``、
    ``aggregations``（``count/sum/avg/min/max``）、``order_by``、``limit <= 50`` 硬截断、
    白名单列名校验与 ``difflib`` 模糊纠偏，以及截断前全量命中集的 ``summary_stats`` 统计与资源预算拦截。
    """
    if arrow_table.num_rows > max(1, int(max_scan_rows)):
        raise CustomException(
            status_code=413,
            detail=f"ERR_TABLE_QUERY_BUDGET_EXCEEDED: 表格行数 {arrow_table.num_rows} 超出单次查询扫描预算 {max_scan_rows}",
            custom_code=41303,
        )

    raw_schema = table_meta.get("schema")
    schema_obj: Mapping[str, Any] = raw_schema if isinstance(raw_schema, Mapping) else {}
    raw_cols_candidate = schema_obj.get("columns")
    raw_col_defs: Sequence[Any] = raw_cols_candidate if isinstance(raw_cols_candidate, Sequence) else []
    raw_column_map: dict[str, str] = {str(k): str(v) for k, v in (table_meta.get("raw_column_map") or {}).items() if str(v) in arrow_table.column_names}
    raw_col_names_set = set(raw_column_map.values())

    valid_columns: list[str] = []
    original_to_name: dict[str, str] = {}
    column_types: dict[str, str] = {}
    column_units: dict[str, str | None] = {}
    for col_def in raw_col_defs:
        if not isinstance(col_def, Mapping) or "name" not in col_def:
            continue
        name = str(col_def["name"])
        if name not in arrow_table.column_names:
            continue
        original = str(col_def.get("original_name") or name)
        valid_columns.append(name)
        if original not in original_to_name:
            original_to_name[original] = name
        column_types[name] = str(col_def.get("type") or _arrow_type_to_logical_type(arrow_table.schema.field(name).type))
        unit_val = col_def.get("unit")
        column_units[name] = str(unit_val) if isinstance(unit_val, str) and unit_val else None

    if not valid_columns:
        meta_col_names = table_meta.get("column_names")
        if isinstance(meta_col_names, list):
            valid_columns = [str(c) for c in meta_col_names if str(c) in arrow_table.column_names]
        else:
            valid_columns = [name for name in arrow_table.column_names if name not in raw_col_names_set]
        raw_meta_types = table_meta.get("column_types")
        meta_types: Mapping[str, Any] = raw_meta_types if isinstance(raw_meta_types, Mapping) else {}
        raw_meta_units = table_meta.get("column_units")
        meta_units: Mapping[str, Any] = raw_meta_units if isinstance(raw_meta_units, Mapping) else {}
        for name in valid_columns:
            column_types.setdefault(name, str(meta_types.get(name) or _arrow_type_to_logical_type(arrow_table.schema.field(name).type)))
            unit_val = meta_units.get(name)
            column_units.setdefault(name, str(unit_val) if isinstance(unit_val, str) and unit_val else None)

    auto_correct = bool(query_spec.get("auto_correct_columns", False))
    corrections: dict[str, str] = {}

    raw_limit = query_spec.get("limit", DEFAULT_QUERY_LIMIT)
    if raw_limit is None:
        effective_limit = DEFAULT_QUERY_LIMIT
    elif isinstance(raw_limit, bool) or not isinstance(raw_limit, int):
        raise CustomException(status_code=400, detail="limit 必须为正整数", custom_code=40045)
    elif raw_limit < 1:
        raise CustomException(status_code=400, detail="limit 必须大于等于 1", custom_code=40045)
    else:
        effective_limit = min(raw_limit, MAX_QUERY_LIMIT)

    # 1. 解析并白名单校验 filters（含数量与 IN 列表预算限制）
    raw_filters = query_spec.get("filters") or []
    if not isinstance(raw_filters, Sequence) or isinstance(raw_filters, (str, bytes)):
        raise CustomException(status_code=400, detail="filters 必须为过滤条件列表", custom_code=40042)
    if len(raw_filters) > MAX_QUERY_FILTERS:
        raise CustomException(
            status_code=400,
            detail=f"ERR_TABLE_QUERY_BUDGET_EXCEEDED: filters 条件数 {len(raw_filters)} 超出上限 {MAX_QUERY_FILTERS}",
            custom_code=40049,
        )

    resolved_filters: list[tuple[str, str, Any]] = []
    for item in raw_filters:
        if not isinstance(item, Mapping):
            raise CustomException(status_code=400, detail="单条过滤条件必须为对象字典", custom_code=40042)
        raw_col = item.get("column")
        raw_op = str(item.get("op") or "").strip().lower()
        if not isinstance(raw_col, str) or not raw_col.strip():
            raise CustomException(status_code=400, detail="过滤条件缺少有效的 column 字段", custom_code=40042)
        if raw_op not in SUPPORTED_FILTER_OPS:
            raise CustomException(
                status_code=400,
                detail=f"不支持的过滤操作符 '{raw_op}'，仅允许: {', '.join(sorted(SUPPORTED_FILTER_OPS))}",
                custom_code=40042,
            )
        val = item.get("value")
        if raw_op == "in" and isinstance(val, (list, tuple, set)) and len(val) > MAX_IN_FILTER_VALUES:
            raise CustomException(
                status_code=400,
                detail=f"ERR_TABLE_QUERY_BUDGET_EXCEEDED: in 过滤值数量 {len(val)} 超出上限 {MAX_IN_FILTER_VALUES}",
                custom_code=40049,
            )
        col_name = _resolve_column_name(
            raw_col,
            valid_columns=valid_columns,
            original_to_name=original_to_name,
            auto_correct=auto_correct,
            corrections=corrections,
        )
        resolved_filters.append((col_name, raw_op, val))

    # 2. 解析并校验 group_by 与 aggregations（含维度与聚合数量预算限制）
    raw_group_by = query_spec.get("group_by") or []
    if not isinstance(raw_group_by, Sequence) or isinstance(raw_group_by, (str, bytes)):
        raise CustomException(status_code=400, detail="group_by 必须为列名列表", custom_code=40043)
    if len(raw_group_by) > MAX_QUERY_GROUP_BY:
        raise CustomException(
            status_code=400,
            detail=f"ERR_TABLE_QUERY_BUDGET_EXCEEDED: group_by 列数 {len(raw_group_by)} 超出上限 {MAX_QUERY_GROUP_BY}",
            custom_code=40049,
        )
    resolved_group_by: list[str] = list(
        dict.fromkeys(
            _resolve_column_name(
                str(col),
                valid_columns=valid_columns,
                original_to_name=original_to_name,
                auto_correct=auto_correct,
                corrections=corrections,
            )
            for col in raw_group_by
        ),
    )

    raw_aggregations = query_spec.get("aggregations") or []
    if not isinstance(raw_aggregations, Sequence) or isinstance(raw_aggregations, (str, bytes)):
        raise CustomException(status_code=400, detail="aggregations 必须为聚合规则列表", custom_code=40043)
    if len(raw_aggregations) > MAX_QUERY_AGGREGATIONS:
        raise CustomException(
            status_code=400,
            detail=f"ERR_TABLE_QUERY_BUDGET_EXCEEDED: aggregations 数量 {len(raw_aggregations)} 超出上限 {MAX_QUERY_AGGREGATIONS}",
            custom_code=40049,
        )

    resolved_aggs: list[tuple[str, str, str]] = []
    for agg in raw_aggregations:
        if not isinstance(agg, Mapping):
            raise CustomException(status_code=400, detail="单条聚合规则必须为对象字典", custom_code=40043)
        raw_func = str(agg.get("func") or "").strip().lower()
        if raw_func not in SUPPORTED_AGG_FUNCS:
            raise CustomException(
                status_code=400,
                detail=f"不支持的聚合函数 '{raw_func}'，仅允许: {', '.join(sorted(SUPPORTED_AGG_FUNCS))}",
                custom_code=40043,
            )
        raw_col = str(agg.get("column") or "").strip()
        if raw_func == "count" and raw_col in {"*", ""}:
            resolved_col = "*"
        else:
            resolved_col = _resolve_column_name(
                raw_col,
                valid_columns=valid_columns,
                original_to_name=original_to_name,
                auto_correct=auto_correct,
                corrections=corrections,
            )
            if raw_func in {"sum", "avg"} and column_types.get(resolved_col) not in {"integer", "float"}:
                raise CustomException(
                    status_code=400,
                    detail=f"聚合函数 '{raw_func}' 仅支持数值列，列 '{resolved_col}' 类型为 {column_types.get(resolved_col)}",
                    custom_code=40043,
                )
        raw_alias = agg.get("alias")
        default_alias = "count_all" if resolved_col == "*" else f"{raw_func}_{resolved_col}"
        alias = raw_alias.strip() if isinstance(raw_alias, str) and raw_alias.strip() else default_alias
        resolved_aggs.append((resolved_col, raw_func, alias))

    is_aggregated = bool(resolved_group_by or resolved_aggs)
    if resolved_group_by and not resolved_aggs:
        resolved_aggs.append(("*", "count", "row_count"))

    # 3. 确定输出列元数据
    out_column_types: dict[str, str] = {}
    out_column_units: dict[str, str | None] = {}
    if is_aggregated:
        output_columns = list(resolved_group_by)
        for col_name in resolved_group_by:
            out_column_types[col_name] = column_types.get(col_name, "string")
            out_column_units[col_name] = column_units.get(col_name)
        for src_col, func_name, alias in resolved_aggs:
            if alias not in output_columns:
                output_columns.append(alias)
            if func_name == "count":
                out_column_types[alias] = "integer"
                out_column_units[alias] = None
            elif func_name in {"sum", "avg"}:
                out_column_types[alias] = "float"
                out_column_units[alias] = column_units.get(src_col)
            else:
                out_column_types[alias] = column_types.get(src_col, "string")
                out_column_units[alias] = column_units.get(src_col)
    else:
        raw_select = query_spec.get("select")
        if raw_select is not None:
            if not isinstance(raw_select, Sequence) or isinstance(raw_select, (str, bytes)) or not raw_select:
                raise CustomException(status_code=400, detail="select 必须为非空列名列表", custom_code=40041)
            output_columns = [
                _resolve_column_name(
                    str(col),
                    valid_columns=valid_columns,
                    original_to_name=original_to_name,
                    auto_correct=auto_correct,
                    corrections=corrections,
                )
                for col in raw_select
            ]
        else:
            output_columns = list(valid_columns)

        for col_name in output_columns:
            out_column_types[col_name] = column_types.get(col_name, "string")
            out_column_units[col_name] = column_units.get(col_name)

    # 4. 解析并校验 order_by
    order_items = normalize_order_by_spec(query_spec.get("order_by"))
    order_valid_cols = output_columns if is_aggregated else valid_columns
    order_orig_map = {col: col for col in order_valid_cols} if is_aggregated else original_to_name
    resolved_order_by: list[tuple[str, str]] = []
    for item in order_items:
        col_name = _resolve_column_name(
            item["column"],
            valid_columns=order_valid_cols,
            original_to_name=order_orig_map,
            auto_correct=auto_correct,
            corrections=corrections,
        )
        resolved_order_by.append((col_name, item["direction"]))

    # 空列边界快速返回
    if not valid_columns:
        empty_summary: dict[str, Any] = {
            "total_matched_rows": 0,
            "returned_rows": 0,
            "truncated": False,
            "columns": {},
        }
        return {
            "columns": output_columns,
            "column_types": out_column_types,
            "column_units": out_column_units,
            "rows": [],
            "raw_rows": None if is_aggregated else [],
            "total_matched_rows": 0,
            "returned_rows": 0,
            "truncated": False,
            "summary_stats": empty_summary,
            "column_corrections": corrections,
        }

    # 5. 编译参数化 WHERE AST 与全量 summary_stats SQL
    where_expr, where_params = _compile_where_clause(
        resolved_filters,
        column_types=column_types,
        raw_column_map=raw_column_map,
    )
    numeric_columns = [col for col in valid_columns if column_types.get(col) in {"integer", "float"}]
    summary_sql = _build_summary_stats_sql(numeric_columns=numeric_columns, where_expr=where_expr)

    # 6. 编译主查询 SQLGlot AST
    sql_allowed_columns = set(valid_columns) | set(raw_column_map.values())
    main_projections: list[exp.Expression] = []
    unique_select_cols: list[str] = []
    selected_raw_cols: list[tuple[str, str]] = []

    if is_aggregated:
        main_projections.extend(exp.column(col_name, quoted=True) for col_name in resolved_group_by)
        for src_col, func_name, alias in resolved_aggs:
            if func_name == "count":
                agg_expr: exp.Expression = exp.Count(this=exp.Star() if src_col == "*" else exp.column(src_col, quoted=True))
            elif func_name == "sum":
                agg_expr = exp.Sum(this=exp.column(src_col, quoted=True))
            elif func_name == "avg":
                agg_expr = exp.Avg(this=exp.column(src_col, quoted=True))
            elif func_name == "min":
                agg_expr = exp.Min(this=exp.column(src_col, quoted=True))
            else:
                agg_expr = exp.Max(this=exp.column(src_col, quoted=True))
            main_projections.append(exp.Alias(this=agg_expr, alias=exp.to_identifier(alias, quoted=True)))

        if resolved_group_by:
            main_projections.append(
                exp.Alias(
                    this=exp.Window(this=exp.Count(this=exp.Star())),
                    alias=exp.to_identifier(_TOTAL_GROUPS_ALIAS, quoted=True),
                ),
            )
    else:
        unique_select_cols = list(dict.fromkeys(output_columns))
        main_projections.extend(exp.column(col_name, quoted=True) for col_name in unique_select_cols)
        for col_name in unique_select_cols:
            raw_col_name = raw_column_map.get(col_name)
            if raw_col_name:
                selected_raw_cols.append((col_name, raw_col_name))
                main_projections.append(exp.column(raw_col_name, quoted=True))

    main_stmt = exp.select(*main_projections).from_(exp.table_(AUTHORIZED_TABLE_NAME, quoted=True))
    if where_expr is not None:
        main_stmt = main_stmt.where(where_expr.copy())
    if resolved_group_by:
        main_stmt = main_stmt.group_by(*(exp.column(col, quoted=True) for col in resolved_group_by))
    if resolved_order_by:
        order_exprs = [
            exp.Ordered(this=exp.column(col_name, quoted=True), desc=(direction == "desc"), nulls_first=False) for col_name, direction in resolved_order_by
        ]
        main_stmt = main_stmt.order_by(*order_exprs)
    main_stmt = main_stmt.limit(effective_limit)
    main_sql = main_stmt.sql(dialect="duckdb")

    # 7. SQLGlot 反向解析并执行只读安全门禁校验（主查询 + summary_stats 均通过安全门禁）
    validate_readonly_duckdb_sql(summary_sql, allowed_columns=sql_allowed_columns)
    validate_readonly_duckdb_sql(main_sql, allowed_columns=sql_allowed_columns)

    # 8. 在锁定只读内存 DuckDB 沙箱中执行参数化查询与全量统计（带超时中断保护）
    conn = create_locked_duckdb_sandbox(arrow_table)
    timed_out = threading.Event()
    timer: threading.Timer | None = None
    effective_timeout_ms = max(1, int(timeout_ms)) if timeout_ms is not None else DEFAULT_QUERY_TIMEOUT_MS
    if effective_timeout_ms > 0:

        def _interrupt_conn() -> None:
            timed_out.set()
            with contextlib.suppress(Exception):
                conn.interrupt()

        timer = threading.Timer(effective_timeout_ms / 1000.0, _interrupt_conn)
        timer.daemon = True
        timer.start()

    try:
        summary_row = conn.execute(summary_sql, where_params).fetchone()
        fetched_rows = conn.execute(main_sql, where_params).fetchall()
    except duckdb.Error as exc:
        if timed_out.is_set() or isinstance(exc, duckdb.InterruptException):
            raise CustomException(
                status_code=408,
                detail=f"ERR_TABLE_QUERY_TIMEOUT: DuckDB 只读沙箱查询超过时间预算 ({effective_timeout_ms}ms)",
                custom_code=40848,
            ) from exc
        raise CustomException(
            status_code=400,
            detail=f"DuckDB 只读沙箱查询执行失败: {exc}",
            custom_code=40048,
        ) from exc
    finally:
        if timer is not None:
            timer.cancel()
        conn.close()

    total_filtered_rows = int(summary_row[0]) if summary_row is not None and summary_row[0] is not None else 0
    numeric_summary_columns: dict[str, dict[str, Any]] = {}
    for idx, col_name in enumerate(numeric_columns):
        base = 1 + idx * 5
        cnt_val = int(summary_row[base]) if summary_row is not None and summary_row[base] is not None else 0
        if cnt_val > 0 and summary_row is not None:
            numeric_summary_columns[col_name] = {
                "count": cnt_val,
                "min": _round_stat(float(summary_row[base + 1])),
                "max": _round_stat(float(summary_row[base + 2])),
                "sum": _round_stat(float(summary_row[base + 3])),
                "avg": _round_stat(float(summary_row[base + 4])),
                "unit": column_units.get(col_name),
            }
        else:
            numeric_summary_columns[col_name] = {
                "count": 0,
                "min": None,
                "max": None,
                "sum": None,
                "avg": None,
                "unit": column_units.get(col_name),
            }

    limited_rows: list[dict[str, Any]] = []
    limited_raw_rows: list[dict[str, str]] | None = None

    if is_aggregated:
        total_groups = 0
        group_count = len(resolved_group_by)
        agg_count = len(resolved_aggs)
        for row_tuple in fetched_rows:
            row_dict: dict[str, Any] = {}
            for g_idx, g_col in enumerate(resolved_group_by):
                row_dict[g_col] = _normalize_duckdb_value(row_tuple[g_idx], logical_type=column_types.get(g_col))
            for a_idx, (src_col, func_name, alias) in enumerate(resolved_aggs):
                raw_val = row_tuple[group_count + a_idx]
                if func_name == "count":
                    row_dict[alias] = int(raw_val) if raw_val is not None else 0
                elif func_name in {"sum", "avg"}:
                    row_dict[alias] = _round_stat(float(raw_val)) if raw_val is not None else None
                else:
                    src_type = column_types.get(src_col)
                    row_dict[alias] = _normalize_duckdb_value(
                        raw_val,
                        logical_type=src_type,
                        round_float=(src_type == "float"),
                    )
            if resolved_group_by:
                total_groups = int(row_tuple[group_count + agg_count])
            limited_rows.append(row_dict)

        returned_rows = len(limited_rows)
        if resolved_group_by:
            total_matched_rows = total_groups
            truncated = total_groups > returned_rows
        else:
            total_matched_rows = total_filtered_rows
            truncated = False
    else:
        limited_raw_rows = []
        clean_len = len(unique_select_cols)
        raw_idx_by_col = {col_name: clean_len + pos for pos, (col_name, _raw_name) in enumerate(selected_raw_cols)}
        for row_tuple in fetched_rows:
            clean_map = {
                col_name: _normalize_duckdb_value(row_tuple[pos], logical_type=column_types.get(col_name)) for pos, col_name in enumerate(unique_select_cols)
            }
            limited_rows.append({col: clean_map[col] for col in output_columns})
            raw_row: dict[str, str] = {}
            for col in output_columns:
                if col in raw_idx_by_col:
                    raw_cell = row_tuple[raw_idx_by_col[col]]
                    raw_row[col] = "" if raw_cell is None else str(raw_cell)
                else:
                    clean_val = clean_map[col]
                    raw_row[col] = "" if clean_val is None else str(clean_val)
            limited_raw_rows.append(raw_row)

        returned_rows = len(limited_rows)
        total_matched_rows = total_filtered_rows
        truncated = total_filtered_rows > returned_rows

    summary_stats: dict[str, Any] = {
        "total_matched_rows": total_matched_rows,
        "returned_rows": returned_rows,
        "truncated": truncated,
        "columns": numeric_summary_columns,
    }
    return {
        "columns": output_columns,
        "column_types": out_column_types,
        "column_units": out_column_units,
        "rows": limited_rows,
        "raw_rows": limited_raw_rows,
        "total_matched_rows": total_matched_rows,
        "returned_rows": returned_rows,
        "truncated": truncated,
        "summary_stats": summary_stats,
        "column_corrections": corrections,
    }


def execute_table_query(
    columnar_payload: Mapping[str, Any],
    query_spec: Mapping[str, Any],
) -> dict[str, Any]:
    """将列式载荷字典转换为 Arrow 表并在 SQLGlot+DuckDB 只读沙箱中执行查询 DSL。"""
    arrow_table, loom_meta = _payload_to_arrow_table(columnar_payload)
    return execute_arrow_table_query(arrow_table, loom_meta, query_spec)


__all__ = [
    "AUTHORIZED_TABLE_NAME",
    "COLUMNAR_FORMAT_VERSION",
    "DEFAULT_MAX_COMPRESSED_TABLE_BYTES",
    "DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES",
    "DEFAULT_MIN_STRUCTURED_TABLE_ROWS",
    "DEFAULT_QUERY_LIMIT",
    "FUZZY_COLUMN_CUTOFF",
    "LEGACY_COLUMNAR_FORMAT_VERSION",
    "MAX_QUERY_LIMIT",
    "PARQUET_MAGIC",
    "PARQUET_META_KEY",
    "RAW_COLUMN_PREFIX",
    "SUPPORTED_AGG_FUNCS",
    "SUPPORTED_FILTER_OPS",
    "CleanedCell",
    "ExtractedStructuredTable",
    "build_structured_table_from_rows",
    "build_table_columnar_key",
    "clean_numeric_cell",
    "create_locked_duckdb_sandbox",
    "deserialize_columnar_table",
    "deserialize_parquet_arrow_table",
    "execute_arrow_table_query",
    "execute_table_query",
    "extract_structured_tables",
    "normalize_order_by_spec",
    "serialize_columnar_table",
    "validate_readonly_duckdb_sql",
]
