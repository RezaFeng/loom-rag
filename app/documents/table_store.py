# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 02:35:00
# @Author  : yangyuexiong
# @File    : table_store.py
"""双轨结构化表格抽取、数值量纲剥离清洗、列存压缩序列化与只读查询 DSL 执行引擎。"""

from __future__ import annotations

import difflib
import json
import math
import re
import zlib
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM

DEFAULT_MIN_STRUCTURED_TABLE_ROWS = 20
MAX_QUERY_LIMIT = 50
DEFAULT_QUERY_LIMIT = 20
FUZZY_COLUMN_CUTOFF = 0.75
COLUMNAR_FORMAT_VERSION = "columnar_json_zlib/v1"
DEFAULT_MAX_COMPRESSED_TABLE_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES = 64 * 1024 * 1024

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
        """构建待 zlib 压缩写入对象存储的列式 JSON 载荷。"""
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
    """构造结构化表格列存压缩对象键 ``kb-parquet/{tenant_id}/{kb_id}/{build_uid}/{table_uid}.json.zlib``。"""
    parts = {
        "tenant_id": tenant_id.strip(),
        "kb_id": kb_id.strip(),
        "build_uid": build_uid.strip(),
        "table_uid": table_uid.strip(),
    }
    for name, val in parts.items():
        if not val or "/" in val or "\\" in val or ".." in val or "\x00" in val:
            raise ValueError(f"非法的列存对象键参数 {name}: {val!r}")
    return f"kb-parquet/{parts['tenant_id']}/{parts['kb_id']}/{parts['build_uid']}/{parts['table_uid']}.json.zlib"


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


def _is_separator_row(row: Sequence[str]) -> bool:
    """判断一行单元格是否全部由 Markdown 表格分隔符（如 ``---``、``:---:``）组成。"""
    if not row:
        return False
    return all(bool(re.fullmatch(r":?-{2,}:?", str(cell).strip())) for cell in row if str(cell).strip()) and any(str(cell).strip() for cell in row)


def build_structured_table_from_rows(
    rows: Sequence[Sequence[str]],
    *,
    table_index: int = 0,
    node_id: str = "table-0",
    page_no: int = 1,
    table_title: str | None = None,
    kv_context: dict[str, Any] | None = None,
    min_rows: int = DEFAULT_MIN_STRUCTURED_TABLE_ROWS,
) -> ExtractedStructuredTable | None:
    """将二维字符串行矩阵清洗为带列类型、单位元数据与原始文本列的列式结构表。

    若有效数据行数低于 ``min_rows`` 或无有效表头，则返回 ``None``（走文本检索轨）。
    """
    cleaned_rows: list[list[str]] = [
        [str(cell) for cell in row] for row in rows if row and any(str(cell).strip() for cell in row) and not _is_separator_row(row)
    ]
    if len(cleaned_rows) < 2:
        return None

    header_row = cleaned_rows[0]
    data_rows = cleaned_rows[1:]
    if len(data_rows) < min_rows:
        return None

    max_width = max(len(header_row), *(len(row) for row in data_rows))
    if max_width < 1:
        return None

    normalized_headers = _normalize_headers(header_row, max_width)
    column_names = [name for name, _ in normalized_headers]

    typed_columns: dict[str, list[Any]] = {}
    raw_columns: dict[str, list[str]] = {}
    schema_columns: list[dict[str, Any]] = []
    unit_map: dict[str, str] = {}

    for col_idx, (col_name, original_name) in enumerate(normalized_headers):
        col_raws = [row[col_idx].strip() if col_idx < len(row) else "" for row in data_rows]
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
        if primary_unit:
            unit_map[col_name] = primary_unit

        sample_values = [val for val in col_values if val is not None][:3]
        sample_raw_values = [raw_val for raw_val, val in zip(col_raws, col_values, strict=True) if val is not None][:3]

        typed_columns[col_name] = col_values
        raw_columns[col_name] = col_raws
        schema_columns.append(
            {
                "name": col_name,
                "original_name": original_name,
                "type": inferred_type,
                "unit": primary_unit,
                "units": detected_units,
                "nullable": len(non_null_cells) < len(data_rows),
                "non_null_count": len(non_null_cells),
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
                if node.kind == "table" and node.table_rows:
                    built = build_structured_table_from_rows(
                        node.table_rows,
                        table_index=table_counter,
                        node_id=node.node_id,
                        page_no=node.page_no,
                        table_title=node.title or None,
                        kv_context=dict(node.kv_header) if node.kv_header else None,
                        min_rows=threshold,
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


def serialize_columnar_table(payload: Mapping[str, Any]) -> bytes:
    """将列式 JSON 载荷序列化并使用标准库 zlib 压缩为紧凑字节流。"""
    raw_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return zlib.compress(raw_json, level=6)


def deserialize_columnar_table(
    blob: bytes,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_TABLE_BYTES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES,
) -> dict[str, Any]:
    """有界解压并校验标准库 zlib 列式 JSON 表格载荷，防止压缩炸弹耗尽内存。"""
    max_compressed_limit = max(1, int(max_compressed_bytes))
    max_uncompressed_limit = max(1, int(max_uncompressed_bytes))

    if len(blob) > max_compressed_limit:
        raise CustomException(
            status_code=413,
            detail=f"结构化表格列存压缩数据超出安全上限（{len(blob)} > {max_compressed_limit} 字节）",
            custom_code=41302,
        )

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


def _evaluate_filter_condition(
    *,
    cell_val: Any,
    raw_val: str,
    col_name: str,
    col_type: str,
    op: str,
    target_value: Any,
) -> bool:
    """对单行单元格执行类型感知的只读 DSL 过滤求值。"""
    if op == "in":
        if not isinstance(target_value, (list, tuple, set)):
            raise CustomException(
                status_code=400,
                detail=f"操作符 'in' 要求 value 为数组列表（列: {col_name}）",
                custom_code=40044,
            )
        if cell_val is None:
            return any(item is None for item in target_value)
        if col_type in {"integer", "float"}:
            numeric_targets = [_coerce_numeric_operand(item, column=col_name) for item in target_value if item is not None]
            return float(cell_val) in numeric_targets
        if col_type == "boolean":
            bool_targets = [_coerce_boolean_operand(item, column=col_name) for item in target_value if item is not None]
            return bool(cell_val) in bool_targets
        str_targets = {str(item) for item in target_value if item is not None}
        return str(cell_val) in str_targets

    if op == "contains":
        if target_value is None:
            return False
        needle = str(target_value).lower()
        haystack = raw_val.lower() if col_type in {"integer", "float"} else ("" if cell_val is None else str(cell_val).lower())
        return needle in haystack

    if cell_val is None:
        if op == "eq":
            return target_value is None
        if op == "ne":
            return target_value is not None
        return False

    if target_value is None:
        return op == "ne"

    if col_type in {"integer", "float"}:
        lhs = float(cell_val)
        rhs = _coerce_numeric_operand(target_value, column=col_name)
        if op == "eq":
            return lhs == rhs
        if op == "ne":
            return lhs != rhs
        if op == "gt":
            return lhs > rhs
        if op == "gte":
            return lhs >= rhs
        if op == "lt":
            return lhs < rhs
        if op == "lte":
            return lhs <= rhs
        return False

    if col_type == "boolean":
        lhs_b = bool(cell_val)
        rhs_b = _coerce_boolean_operand(target_value, column=col_name)
        if op == "eq":
            return lhs_b == rhs_b
        if op == "ne":
            return lhs_b != rhs_b
        raise CustomException(
            status_code=400,
            detail=f"布尔列 '{col_name}' 不支持大小比较操作符 '{op}'",
            custom_code=40044,
        )

    lhs_s = str(cell_val)
    rhs_s = str(target_value)
    if op == "eq":
        return lhs_s == rhs_s
    if op == "ne":
        return lhs_s != rhs_s
    if op == "gt":
        return lhs_s > rhs_s
    if op == "gte":
        return lhs_s >= rhs_s
    if op == "lt":
        return lhs_s < rhs_s
    if op == "lte":
        return lhs_s <= rhs_s
    return False


def _round_stat(value: float) -> float:
    """对数值统计结果执行 6 位有效小数规整，消除二进制浮点尾差。"""
    return round(float(value), 6)


def _compute_numeric_summary_columns(
    *,
    filtered_indices: Sequence[int],
    columns_data: Mapping[str, Sequence[Any]],
    column_types: Mapping[str, str],
    column_units: Mapping[str, str | None],
    ordered_columns: Sequence[str],
) -> dict[str, dict[str, Any]]:
    """在应用 limit 截断之前，对全量过滤命中行计算所有数值列的统计摘要。"""
    stats_by_col: dict[str, dict[str, Any]] = {}
    for col_name in ordered_columns:
        if column_types.get(col_name) not in {"integer", "float"}:
            continue
        col_values = columns_data.get(col_name, ())
        nums = [float(col_values[idx]) for idx in filtered_indices if idx < len(col_values) and col_values[idx] is not None]
        if nums:
            total = sum(nums)
            stats_by_col[col_name] = {
                "count": len(nums),
                "min": _round_stat(min(nums)),
                "max": _round_stat(max(nums)),
                "sum": _round_stat(total),
                "avg": _round_stat(total / len(nums)),
                "unit": column_units.get(col_name),
            }
        else:
            stats_by_col[col_name] = {
                "count": 0,
                "min": None,
                "max": None,
                "sum": None,
                "avg": None,
                "unit": column_units.get(col_name),
            }
    return stats_by_col


def _sort_rows_nulls_last(
    rows: list[dict[str, Any]],
    *,
    order_rules: Sequence[tuple[str, str]],
    paired_raw_rows: list[dict[str, str]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, str]] | None]:
    """按多列排序规则稳定排序，且始终将空值排在末尾（NULLS LAST）。"""
    if not order_rules or len(rows) <= 1:
        return rows, paired_raw_rows

    indices = list(range(len(rows)))
    for col_name, direction in reversed(order_rules):
        reverse = direction == "desc"
        non_null_indices = [idx for idx in indices if rows[idx].get(col_name) is not None]
        null_indices = [idx for idx in indices if rows[idx].get(col_name) is None]

        def _sort_key(idx: int, col: str = col_name) -> tuple[int, Any]:
            val = rows[idx].get(col)
            if isinstance(val, bool):
                return (0, int(val))
            if isinstance(val, (int, float)):
                return (0, float(val))
            return (1, str(val))

        non_null_indices.sort(key=_sort_key, reverse=reverse)
        indices = non_null_indices + null_indices

    sorted_rows = [rows[idx] for idx in indices]
    sorted_raw = [paired_raw_rows[idx] for idx in indices] if paired_raw_rows is not None else None
    return sorted_rows, sorted_raw


def execute_table_query(
    columnar_payload: Mapping[str, Any],
    query_spec: Mapping[str, Any],
) -> dict[str, Any]:
    """在内存只读沙箱中对列式 JSON 载荷执行结构化查询 DSL（零 eval/exec、零原始 SQL 拼接）。

    支持 ``select``、``filters``（``eq/ne/gt/gte/lt/lte/in/contains``）、``group_by``、
    ``aggregations``（``count/sum/avg/min/max``）、``order_by``、``limit <= 50`` 硬截断、
    白名单列名校验与 ``difflib`` 模糊纠偏，以及截断前全量命中集的 ``summary_stats`` 统计。
    """
    schema_obj = columnar_payload.get("schema", {})
    raw_col_defs = schema_obj.get("columns", [])
    columns_data: dict[str, list[Any]] = columnar_payload.get("columns", {})
    raw_columns_data: dict[str, list[str]] = columnar_payload.get("raw_columns", {})
    row_count = int(columnar_payload.get("row_count", 0))

    valid_columns: list[str] = []
    original_to_name: dict[str, str] = {}
    column_types: dict[str, str] = {}
    column_units: dict[str, str | None] = {}
    for col_def in raw_col_defs:
        if not isinstance(col_def, Mapping):
            continue
        name = str(col_def["name"])
        original = str(col_def.get("original_name") or name)
        valid_columns.append(name)
        if original not in original_to_name:
            original_to_name[original] = name
        column_types[name] = str(col_def.get("type") or "string")
        unit_val = col_def.get("unit")
        column_units[name] = str(unit_val) if isinstance(unit_val, str) and unit_val else None

    if not valid_columns:
        valid_columns = list(columns_data.keys())
        for name in valid_columns:
            column_types.setdefault(name, "string")
            column_units.setdefault(name, None)

    auto_correct = bool(query_spec.get("auto_correct_columns", False))
    corrections: dict[str, str] = {}

    raw_limit = query_spec.get("limit", DEFAULT_QUERY_LIMIT)
    if raw_limit is None:
        effective_limit = DEFAULT_QUERY_LIMIT
    elif isinstance(raw_limit, bool) or not isinstance(raw_limit, int):
        raise CustomException(
            status_code=400,
            detail="limit 必须为正整数",
            custom_code=40045,
        )
    elif raw_limit < 1:
        raise CustomException(
            status_code=400,
            detail="limit 必须大于等于 1",
            custom_code=40045,
        )
    else:
        effective_limit = min(raw_limit, MAX_QUERY_LIMIT)

    # 1. 解析并校验 filters
    raw_filters = query_spec.get("filters") or []
    if not isinstance(raw_filters, Sequence) or isinstance(raw_filters, (str, bytes)):
        raise CustomException(status_code=400, detail="filters 必须为过滤条件列表", custom_code=40042)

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
        col_name = _resolve_column_name(
            raw_col,
            valid_columns=valid_columns,
            original_to_name=original_to_name,
            auto_correct=auto_correct,
            corrections=corrections,
        )
        resolved_filters.append((col_name, raw_op, item.get("value")))

    # 2. 执行行过滤
    filtered_indices: list[int] = []
    for row_idx in range(row_count):
        matched = True
        for col_name, op, target_val in resolved_filters:
            col_vals = columns_data.get(col_name, [])
            raw_vals = raw_columns_data.get(col_name, [])
            cell_val = col_vals[row_idx] if row_idx < len(col_vals) else None
            raw_val = raw_vals[row_idx] if row_idx < len(raw_vals) else ""
            if not _evaluate_filter_condition(
                cell_val=cell_val,
                raw_val=raw_val,
                col_name=col_name,
                col_type=column_types.get(col_name, "string"),
                op=op,
                target_value=target_val,
            ):
                matched = False
                break
        if matched:
            filtered_indices.append(row_idx)

    # 3. 在应用 limit 前对全量过滤集计算数值列 summary_stats
    numeric_summary_columns = _compute_numeric_summary_columns(
        filtered_indices=filtered_indices,
        columns_data=columns_data,
        column_types=column_types,
        column_units=column_units,
        ordered_columns=valid_columns,
    )

    # 4. 解析 group_by 与 aggregations
    raw_group_by = query_spec.get("group_by") or []
    if not isinstance(raw_group_by, Sequence) or isinstance(raw_group_by, (str, bytes)):
        raise CustomException(status_code=400, detail="group_by 必须为列名列表", custom_code=40043)
    resolved_group_by: list[str] = [
        _resolve_column_name(
            str(col),
            valid_columns=valid_columns,
            original_to_name=original_to_name,
            auto_correct=auto_correct,
            corrections=corrections,
        )
        for col in raw_group_by
    ]

    raw_aggregations = query_spec.get("aggregations") or []
    if not isinstance(raw_aggregations, Sequence) or isinstance(raw_aggregations, (str, bytes)):
        raise CustomException(status_code=400, detail="aggregations 必须为聚合规则列表", custom_code=40043)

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

    # 5. 构建输出行与输出列定义
    out_column_types: dict[str, str] = {}
    out_column_units: dict[str, str | None] = {}
    result_rows: list[dict[str, Any]] = []
    paired_raw_rows: list[dict[str, str]] | None = None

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

        groups: dict[tuple[Any, ...], list[int]] = {}
        if resolved_group_by:
            for row_idx in filtered_indices:
                key = tuple(columns_data[col][row_idx] for col in resolved_group_by)
                groups.setdefault(key, []).append(row_idx)
        else:
            groups[()] = list(filtered_indices)

        for group_key, group_indices in groups.items():
            row_dict: dict[str, Any] = dict(zip(resolved_group_by, group_key, strict=True))
            for src_col, func_name, alias in resolved_aggs:
                if func_name == "count":
                    if src_col == "*":
                        row_dict[alias] = len(group_indices)
                    else:
                        col_vals = columns_data[src_col]
                        row_dict[alias] = sum(1 for idx in group_indices if col_vals[idx] is not None)
                else:
                    col_vals = columns_data[src_col]
                    non_null_vals = [col_vals[idx] for idx in group_indices if col_vals[idx] is not None]
                    if not non_null_vals:
                        row_dict[alias] = None
                    elif func_name == "sum":
                        row_dict[alias] = _round_stat(sum(float(v) for v in non_null_vals))
                    elif func_name == "avg":
                        row_dict[alias] = _round_stat(sum(float(v) for v in non_null_vals) / len(non_null_vals))
                    elif func_name == "min":
                        min_val = min(non_null_vals)
                        row_dict[alias] = _round_stat(min_val) if isinstance(min_val, float) else min_val
                    elif func_name == "max":
                        max_val = max(non_null_vals)
                        row_dict[alias] = _round_stat(max_val) if isinstance(max_val, float) else max_val
            result_rows.append(row_dict)

        total_matched_rows = len(result_rows) if resolved_group_by else len(filtered_indices)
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

        paired_raw_rows = []
        for row_idx in filtered_indices:
            result_rows.append({col: columns_data[col][row_idx] for col in output_columns})
            paired_raw_rows.append({col: raw_columns_data[col][row_idx] for col in output_columns})
        total_matched_rows = len(filtered_indices)

    # 6. 解析并执行 order_by
    order_items = normalize_order_by_spec(query_spec.get("order_by"))

    order_valid_cols = output_columns if is_aggregated else valid_columns
    order_orig_map = {col: col for col in order_valid_cols} if is_aggregated else original_to_name
    resolved_order_by: list[tuple[str, str]] = []
    for item in order_items:
        raw_col = item["column"]
        direction = item["direction"]
        col_name = _resolve_column_name(
            raw_col,
            valid_columns=order_valid_cols,
            original_to_name=order_orig_map,
            auto_correct=auto_correct,
            corrections=corrections,
        )
        resolved_order_by.append((col_name, direction))

    if resolved_order_by:
        if not is_aggregated and any(col not in output_columns for col, _ in resolved_order_by):
            # 允许按未出现在 select 投影中的合法列排序：先带排序列排序再裁回输出列。
            sort_cols = [col for col, _ in resolved_order_by if col not in output_columns]
            augmented_rows = [
                {**row, **{col: columns_data[col][row_idx] for col in sort_cols}} for row_idx, row in zip(filtered_indices, result_rows, strict=True)
            ]
            sorted_aug, paired_raw_rows = _sort_rows_nulls_last(
                augmented_rows,
                order_rules=resolved_order_by,
                paired_raw_rows=paired_raw_rows,
            )
            result_rows = [{col: row[col] for col in output_columns} for row in sorted_aug]
        else:
            result_rows, paired_raw_rows = _sort_rows_nulls_last(
                result_rows,
                order_rules=resolved_order_by,
                paired_raw_rows=paired_raw_rows,
            )

    # 7. 应用 limit <= 50 硬截断
    total_result_candidates = len(result_rows)
    limited_rows = result_rows[:effective_limit]
    limited_raw_rows = paired_raw_rows[:effective_limit] if paired_raw_rows is not None else None
    returned_rows = len(limited_rows)
    truncated = total_result_candidates > returned_rows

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


__all__ = [
    "COLUMNAR_FORMAT_VERSION",
    "DEFAULT_MAX_COMPRESSED_TABLE_BYTES",
    "DEFAULT_MAX_UNCOMPRESSED_TABLE_BYTES",
    "DEFAULT_MIN_STRUCTURED_TABLE_ROWS",
    "DEFAULT_QUERY_LIMIT",
    "FUZZY_COLUMN_CUTOFF",
    "MAX_QUERY_LIMIT",
    "SUPPORTED_AGG_FUNCS",
    "SUPPORTED_FILTER_OPS",
    "CleanedCell",
    "ExtractedStructuredTable",
    "build_structured_table_from_rows",
    "build_table_columnar_key",
    "clean_numeric_cell",
    "deserialize_columnar_table",
    "execute_table_query",
    "extract_structured_tables",
    "normalize_order_by_spec",
    "serialize_columnar_table",
]
