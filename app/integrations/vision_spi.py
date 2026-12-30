# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 15:20:00
# @Author  : yangyuexiong
# @File    : vision_spi.py
"""算子化内网视觉解析提供方 SPI、双引擎标准协议接入（PaddleOCR /layout-parsing & MinerU mineru-vl-utils）、分舱 QoS 与 SHA-256 页面缓存。"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import io
import json
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from contextlib import nullcontext
from copy import copy
from enum import StrEnum
from typing import Any, Literal, Protocol, runtime_checkable

import httpx
from loguru import logger
from mineru_vl_utils import MinerUClient
from mineru_vl_utils.post_process.otsl2html import convert_otsl_to_html
from PIL import Image
from pydantic import BaseModel, Field, ValidationError

from app.core.custom_exception import CustomException, QoSDeferred, QoSWeightError
from app.core.enums import BBoxPrecision, CircuitCompartment, CircuitState, QoSPriority, VisionProviderKind
from app.integrations.model_gateway import ModelGatewayClient, ModelGatewayError
from app.integrations.qos import (
    WEIGHT_TEXT_UNIT,
    WEIGHT_VLM_ELEMENT,
    WEIGHT_VLM_PAGE,
    AdaptiveConcurrencyGate,
    LeaseToken,
    QoSGovernor,
    WindowedMinRttAimd,
)
from app.integrations.storage import RustFSClient
from app.utils.html_table import (
    fade_red_seal_for_ocr,
    parse_html_table_to_grid,
    table_grid_from_rows_and_meta,
)

VisionTransport = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
PdfSliceFn = Callable[[bytes, int, int], bytes]
PdfRenderPageFn = Callable[[bytes, int], bytes | None]

_MODEL_VER_SANITIZE_PATTERN = re.compile(r"[^a-zA-Z0-9._-]+")
_OTSL_TOKENS = ("<fcel>", "<lcel>", "<ucel>", "<xcel>", "<ecel>", "<nl>")

DEFAULT_QWEN_TEMPERATURE = 0.0
DEFAULT_QWEN_REPETITION_PENALTY = 1.02
DEFAULT_QWEN_MAX_TOKENS = 2048
DEFAULT_NGRAM_SIZE = 6
DEFAULT_NGRAM_MAX_REPEATS = 3
DEFAULT_LOW_CONFIDENCE_THRESHOLD = 0.6
MAX_PADDLEOCR_BATCH_PAGES = 8

VisionBlockKind = Literal[
    "heading",
    "paragraph",
    "table",
    "formula",
    "seal",
    "chart",
    "figure",
    "caption",
    "toc",
    "furniture",
]

_VISUAL_FOOTNOTE_LABELS: frozenset[str] = frozenset({"vision_footnote", "table_footnote", "image_footnote"})


class VisionRoutingState(StrEnum):
    """视觉解析提供方四态路由状态枚举。"""

    NO_VISION = "NO_VISION"
    SINGLE_OCR = "SINGLE_OCR"
    OCR_PLUS_VLM = "OCR_PLUS_VLM"
    FULL_TRIAD = "FULL_TRIAD"


class VisionProviderError(RuntimeError):
    """视觉解析提供方调用异常基类。"""


class VisionProviderUnavailableError(VisionProviderError):
    """视觉解析提供方未配置传输通道或服务不可用异常。"""


class VisionBlock(BaseModel):
    """与 PR16 单一 2D DOMNode 对齐的结构化视觉块契约（携带精确块级 bbox、polygon 与无损表格拓扑）。"""

    kind: VisionBlockKind = Field(default="paragraph", description="结构化视觉块类型")
    text: str = Field(default="", description="块正文、公式 LaTeX 或表格 Markdown 视图")
    html: str = Field(default="", description="原始或归一化 HTML 表格片段")
    table_rows: list[list[str]] = Field(default_factory=list, description="展开后的二维表格行矩阵")
    table_span_meta: dict[str, Any] | None = Field(default=None, description="保留 rowspan/colspan 的无损表格拓扑")
    bbox: list[int] | None = Field(default=None, description="归一化 [0, 1000] 块主体边界框 [x0, y0, x1, y1]")
    group_bbox: list[int] | None = Field(default=None, description="归一化 [0, 1000] 块与题注联合边界框")
    polygon: list[list[int]] | None = Field(default=None, description="归一化 [0, 1000] 多边形顶点坐标（支持倾斜块/红章）")
    angle: int | None = Field(default=None, description="块旋转角度（0/90/180/270）")
    level: int = Field(default=0, ge=0, le=6, description="标题层级（仅 heading 有效）")
    title: str = Field(default="", description="可选块标题或表格题注")
    confidence: float = Field(default=0.9, ge=0.0, le=1.0, description="单块识别置信度")
    failed: bool = Field(default=False, description="单块隔离失败标记（isolate_block_errors）")


class VisionPageResult(BaseModel):
    """单页结构化 2D 视觉解析输出契约（以 blocks 为唯一内容真源，废除扁平整页 text 字段）。"""

    page_no: int = Field(ge=1, description="页码（从 1 开始）", examples=[1])
    blocks: list[VisionBlock] = Field(default_factory=list, description="按阅读顺序排列的结构化 2D 视觉块列表")
    bbox_precision: BBoxPrecision = Field(
        default=BBoxPrecision.EXACT_ELEMENT,
        description="边界框定位精度等级",
        examples=[BBoxPrecision.EXACT_ELEMENT],
    )
    confidence: float = Field(default=0.0, ge=0.0, le=1.0, description="页面视觉解析综合置信度（0~1）")
    degraded: bool = Field(default=False, description="是否处于视觉降级、单块失败隔离或重复循环截断状态")
    provider_kind: VisionProviderKind = Field(description="产出结果的视觉解析提供方类型")
    cached: bool = Field(default=False, description="是否命中 SHA-256 页面缓存")

    def plain_text(self) -> str:
        """从结构化块派生的正文纯文本视图（排除页眉页脚与空失败块）。"""
        parts: list[str] = []
        for blk in self.blocks:
            if blk.failed or blk.kind == "furniture":
                continue
            if blk.kind == "table":
                continue
            cleaned = blk.text.strip()
            if cleaned:
                parts.append(cleaned)
        return "\n".join(parts)

    def table_blocks(self) -> list[VisionBlock]:
        """返回本页所有有效表格块。"""
        return [blk for blk in self.blocks if not blk.failed and (blk.kind == "table" or bool(blk.table_rows))]

    def has_content(self) -> bool:
        """判定本页是否产出任何有效正文、表格、公式、印章或图表内容。"""
        for blk in self.blocks:
            if blk.failed or blk.kind == "furniture":
                continue
            if blk.text.strip() or blk.table_rows or blk.html.strip():
                return True
        return False

    def to_markdown(self) -> str:
        """按阅读顺序将 2D 视觉块渲染为完整 Markdown，保留标题层级、公式与无损表格。"""
        parts: list[str] = []
        for blk in self.blocks:
            if blk.failed or blk.kind == "furniture":
                continue
            if blk.kind == "heading":
                lvl = max(1, min(6, blk.level or 2))
                heading_text = (blk.title or blk.text).strip()
                if heading_text:
                    parts.append(f"{'#' * lvl} {heading_text}")
            elif blk.kind == "table" or blk.table_rows:
                grid = table_grid_from_rows_and_meta(blk.table_rows, blk.table_span_meta, title=blk.title)
                if grid is not None:
                    rendered = grid.to_markdown()
                    if rendered:
                        parts.append(rendered)
                elif blk.text.strip():
                    parts.append(blk.text.strip())
            elif blk.kind == "formula":
                cleaned = blk.text.strip()
                if cleaned:
                    parts.append(cleaned if cleaned.startswith("$") else f"$$\n{cleaned}\n$$")
            else:
                cleaned = blk.text.strip()
                if cleaned:
                    parts.append(cleaned)
        return "\n\n".join(parts)


def escape_markdown_table_cell(value: Any) -> str:
    r"""对 Markdown 表格单元格文本执行换行折叠与管道符转义（``|`` -> ``\|``）。"""
    text = "" if value is None else str(value)
    collapsed = text.replace("\r\n", " ").replace("\r", " ").replace("\n", " ").strip()
    return collapsed.replace("|", r"\|")


def render_vision_table_markdown(table: dict[str, Any]) -> str:
    """将视觉解析产出的表格字典渲染为 Markdown，保留 ``title`` 并转义单元格中的 ``|``。"""
    if not isinstance(table, dict):
        return ""
    raw_html = table.get("html")
    raw_title = str(table.get("title") or "").strip()
    if isinstance(raw_html, str) and "<table" in raw_html.lower():
        grid = parse_html_table_to_grid(raw_html, title=raw_title)
        if grid is not None:
            return grid.to_markdown()

    all_rows: list[list[str]] = []
    raw_headers = table.get("headers")
    if isinstance(raw_headers, list) and raw_headers:
        all_rows.append([str(cell) for cell in raw_headers])
    raw_rows = table.get("rows")
    if isinstance(raw_rows, list):
        all_rows.extend([str(cell) for cell in row] for row in raw_rows if isinstance(row, (list, tuple)))
    grid = table_grid_from_rows_and_meta(all_rows, table.get("table_span_meta"), title=raw_title)
    return grid.to_markdown() if grid is not None else ""


def provider_compartment(kind: VisionProviderKind) -> CircuitCompartment:
    """将视觉提供方类型映射至其专属独立熔断隔离舱（单方故障互不拖垮）。"""
    if kind == VisionProviderKind.PADDLEOCR:
        return CircuitCompartment.VISION_PADDLEOCR
    if kind == VisionProviderKind.MINERU:
        return CircuitCompartment.VISION_MINERU
    return CircuitCompartment.VISION_QWEN_VLM


@runtime_checkable
class VisionProvider(Protocol):
    """可插拔内网视觉解析提供方协议。"""

    kind: VisionProviderKind

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str = "image/png",
    ) -> VisionPageResult:
        """解析单页图像字节流并返回结构化 2D 页面结果。"""
        ...


def compute_image_sha256(image_bytes: bytes) -> str:
    """计算单页图像字节流的 SHA-256 十六进制摘要。"""
    return hashlib.sha256(image_bytes).hexdigest()


def _normalize_cache_model_ver(model_ver: str) -> str:
    """规范化视觉缓存键中的模型版本段，避免路径穿越与空段。"""
    cleaned = _MODEL_VER_SANITIZE_PATTERN.sub("_", str(model_ver or "").strip()).strip("._")
    return cleaned or "default"


def build_vision_cache_key(
    provider_kind: VisionProviderKind | str,
    image_sha256: str,
    page_no: int = 1,
    model_ver: str = "",
) -> str:
    """按 ``(provider_kind, model_ver, sha256, page_no)`` 构造视觉解析页面缓存对象键。"""
    kind_value = provider_kind.value if isinstance(provider_kind, VisionProviderKind) else str(provider_kind).strip().lower()
    digest = image_sha256.strip().lower()
    if not kind_value:
        raise ValueError("provider_kind 不能为空")
    if len(digest) < 4:
        raise ValueError("image_sha256 长度不能少于 4 个字符")
    if int(page_no) < 1:
        raise ValueError("page_no 必须大于等于 1")
    normalized_ver = _normalize_cache_model_ver(model_ver)
    return f"vision_cache/{kind_value}/{normalized_ver}/{digest}_p{int(page_no)}.json"


def build_vision_element_cache_key(
    provider_kind: VisionProviderKind | str,
    image_sha256: str,
    *,
    tier: str = "default",
    model_ver: str = "",
) -> str:
    """按 ``(provider_kind, model_ver, tier, sha256)`` 构造跨页共享的元素级视觉缓存键。"""
    kind_value = provider_kind.value if isinstance(provider_kind, VisionProviderKind) else str(provider_kind).strip().lower()
    digest = image_sha256.strip().lower()
    if not kind_value:
        raise ValueError("provider_kind 不能为空")
    if len(digest) < 4:
        raise ValueError("image_sha256 长度不能少于 4 个字符")
    normalized_ver = _normalize_cache_model_ver(model_ver)
    normalized_tier = _normalize_cache_model_ver(tier)
    return f"vision_cache/element/{kind_value}/{normalized_ver}/{normalized_tier}/{digest}.json"


def _has_meaningful_chars(segment: str) -> bool:
    """判断片段是否包含足够的字母或汉字，避免对分隔符与空白误触发截断。"""
    return sum(1 for ch in segment if ch.isalpha()) >= 2


def detect_and_trim_ngram_loop(
    text: str,
    n: int = DEFAULT_NGRAM_SIZE,
    max_repeats: int = DEFAULT_NGRAM_MAX_REPEATS,
) -> tuple[str, bool]:
    """检测并截断 VLM 失控的 N-gram 重复生成循环。"""
    if n < 1:
        raise ValueError("n 必须大于等于 1")
    if max_repeats < 1:
        raise ValueError("max_repeats 必须大于等于 1")
    if not text:
        return ("", False)

    token_spans: list[tuple[str, int]] = []
    idx = 0
    text_len = len(text)
    while idx < text_len:
        while idx < text_len and text[idx].isspace():
            idx += 1
        if idx >= text_len:
            break
        start = idx
        while idx < text_len and not text[idx].isspace():
            idx += 1
        token_spans.append((text[start:idx], start))

    if len(token_spans) >= n:
        token_occurrences: dict[tuple[str, ...], list[int]] = {}
        token_window = max(32, n * 8)
        for pos in range(len(token_spans) - n + 1):
            token_gram = tuple(token_spans[pos + offset][0] for offset in range(n))
            if not _has_meaningful_chars("".join(token_gram)):
                continue
            occ = token_occurrences.setdefault(token_gram, [])
            occ.append(pos)

            if len(occ) >= max_repeats:
                recent = occ[-max_repeats:]
                is_exact_consecutive = all(
                    text[token_spans[recent[k]][1] : token_spans[recent[k + 1]][1]] == text[token_spans[recent[0]][1] : token_spans[recent[1]][1]]
                    for k in range(len(recent) - 1)
                )
                if is_exact_consecutive:
                    cut_char = token_spans[recent[1]][1]
                    return (text[:cut_char].rstrip(), True)

            if len(occ) > max_repeats:
                recent_window = occ[-(max_repeats + 1) :]
                if all(recent_window[k + 1] - recent_window[k] <= token_window for k in range(len(recent_window) - 1)):
                    cut_char = token_spans[recent_window[1]][1]
                    return (text[:cut_char].rstrip(), True)

    if len(text) < n * 2:
        return (text, False)

    char_window = max(200, n * 32)
    char_occurrences: dict[str, list[int]] = {}
    for pos in range(len(text) - n + 1):
        char_gram = text[pos : pos + n]
        if not _has_meaningful_chars(char_gram):
            continue
        occ = char_occurrences.setdefault(char_gram, [])
        if occ and pos - occ[-1] < n:
            continue
        occ.append(pos)

        if len(occ) >= max_repeats:
            recent = occ[-max_repeats:]
            step = recent[1] - recent[0]
            if step <= char_window:
                unit = text[recent[0] : recent[1]]
                is_exact_periodic = all(recent[k + 1] - recent[k] == step and text[recent[k] : recent[k + 1]] == unit for k in range(len(recent) - 1))
                if is_exact_periodic:
                    return (text[: recent[1]].rstrip(), True)

        if len(occ) > max_repeats:
            recent_window = occ[-(max_repeats + 1) :]
            if all(recent_window[k + 1] - recent_window[k] <= char_window for k in range(len(recent_window) - 1)):
                return (text[: recent_window[1]].rstrip(), True)

    return (text, False)


def _clamp_1000(val: float) -> int:
    """将坐标值约束并四舍五入至 [0, 1000] 整数区间。"""
    return max(0, min(1000, round(val)))


def _normalize_pixel_bbox(raw_bbox: Any, page_w: float, page_h: float) -> list[int] | None:
    """按页面真实宽高 ``(page_w, page_h)`` 将像素边界框归一化至 ``[0, 1000]``。"""
    if not isinstance(raw_bbox, (list, tuple)) or len(raw_bbox) != 4:
        return None
    if page_w <= 0 or page_h <= 0:
        return None
    try:
        x0, y0, x1, y1 = (float(v) for v in raw_bbox)
    except (TypeError, ValueError):
        return None
    nx0 = _clamp_1000((x0 / page_w) * 1000.0)
    ny0 = _clamp_1000((y0 / page_h) * 1000.0)
    nx1 = _clamp_1000((x1 / page_w) * 1000.0)
    ny1 = _clamp_1000((y1 / page_h) * 1000.0)
    return [min(nx0, nx1), min(ny0, ny1), max(nx0, nx1), max(ny0, ny1)]


def _normalize_unit_bbox(raw_bbox: Any) -> list[int] | None:
    """将 MinerU 归一化浮点坐标 ``[0.0, 1.0]`` 映射至 ``[0, 1000]`` 整数坐标。"""
    if not isinstance(raw_bbox, (list, tuple)) or len(raw_bbox) != 4:
        return None
    try:
        x0, y0, x1, y1 = (float(v) for v in raw_bbox)
    except (TypeError, ValueError):
        return None
    # 若上游返回 0..1 归一化浮点，放大 1000 倍；若已处于 0..1000 区间则直接规整
    scale = 1000.0 if max(abs(x0), abs(y0), abs(x1), abs(y1)) <= 1.001 else 1.0
    nx0 = _clamp_1000(x0 * scale)
    ny0 = _clamp_1000(y0 * scale)
    nx1 = _clamp_1000(x1 * scale)
    ny1 = _clamp_1000(y1 * scale)
    return [min(nx0, nx1), min(ny0, ny1), max(nx0, nx1), max(ny0, ny1)]


def _normalize_pixel_polygon(raw_poly: Any, page_w: float, page_h: float) -> list[list[int]] | None:
    """按页面真实宽高 ``(page_w, page_h)`` 将像素多边形顶点归一化至 ``[0, 1000]``。"""
    if not isinstance(raw_poly, (list, tuple)) or len(raw_poly) < 3 or page_w <= 0 or page_h <= 0:
        return None
    pts: list[list[int]] = []
    for item in raw_poly:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        try:
            px, py = float(item[0]), float(item[1])
        except (TypeError, ValueError):
            continue
        pts.append([_clamp_1000((px / page_w) * 1000.0), _clamp_1000((py / page_h) * 1000.0)])
    return pts if len(pts) >= 3 else None


def _union_bboxes(*boxes: list[int] | None) -> list[int] | None:
    """计算多个有效 [0, 1000] 边界框的最小外接矩形。"""
    valid = [b for b in boxes if isinstance(b, list) and len(b) == 4]
    if not valid:
        return None
    return [
        min(b[0] for b in valid),
        min(b[1] for b in valid),
        max(b[2] for b in valid),
        max(b[3] for b in valid),
    ]


def _link_captions_to_group_bboxes(blocks: list[VisionBlock]) -> list[VisionBlock]:
    """将相邻题注块（caption）的边界框联合写入对应表格/图表块的 ``group_bbox`` 与 ``title``。"""
    if len(blocks) < 2:
        return blocks
    updated = list(blocks)
    for idx, blk in enumerate(updated):
        if blk.kind != "caption" or not blk.text.strip():
            continue
        caption_text = blk.text.strip()
        target_idx: int | None = None
        if idx + 1 < len(updated) and updated[idx + 1].kind in {"table", "figure", "chart"}:
            target_idx = idx + 1
        elif idx - 1 >= 0 and updated[idx - 1].kind in {"table", "figure", "chart"}:
            target_idx = idx - 1
        if target_idx is not None:
            target = updated[target_idx]
            merged_box = _union_bboxes(target.group_bbox or target.bbox, blk.bbox)
            updated[target_idx] = target.model_copy(
                update={
                    "title": target.title or caption_text,
                    "group_bbox": merged_box,
                },
            )
    return updated


def _merge_footnote_bboxes_into_visual_groups(
    blocks: list[VisionBlock],
    footnote_indices: set[int],
) -> list[VisionBlock]:
    """将紧随表格/图表/图片之后的表注/图注边框并入主体 ``group_bbox``，保留原题注 ``title``。"""
    if not footnote_indices or len(blocks) < 2:
        return blocks
    updated = list(blocks)
    for idx in sorted(footnote_indices):
        if idx < 1 or idx >= len(updated):
            continue
        target = updated[idx - 1]
        if target.kind not in {"table", "figure", "chart"}:
            continue
        merged_box = _union_bboxes(target.group_bbox or target.bbox, updated[idx].bbox)
        if merged_box is not None:
            updated[idx - 1] = target.model_copy(update={"group_bbox": merged_box})
    return updated


def _apply_paddle_optional_flags(
    payload: dict[str, Any],
    *,
    use_seal_recognition: bool = False,
    needs_deskew: bool = False,
    element_tier: str | None = None,
) -> None:
    """按 CPU 探针或元素级分诊向 PaddleOCR ``/layout-parsing`` 载荷按需附加官方参数。"""
    if element_tier == "layout_formula":
        payload["useLayoutDetection"] = False
        payload["promptLabel"] = "formula"
        return
    if use_seal_recognition:
        payload["useSealRecognition"] = True
    if needs_deskew:
        payload["useDocUnwarping"] = True
        payload["useLayoutDeform"] = True


def _map_paddle_label(raw_label: str) -> tuple[VisionBlockKind, int]:
    """将 PaddleOCR PP-DocLayoutV4 ``block_label`` 映射为统一 2D 块类型与标题层级。"""
    label = raw_label.strip().lower()
    if label == "doc_title":
        return ("heading", 1)
    if label in {"paragraph_title", "title", "section_title", "sub_title"}:
        return ("heading", 2)
    if label == "table":
        return ("table", 0)
    if label in {"display_formula", "inline_formula", "formula", "equation"}:
        return ("formula", 0)
    if label == "seal":
        return ("seal", 0)
    if label == "chart":
        return ("chart", 0)
    if label in {"table_title", "figure_title", "chart_title", "caption"}:
        return ("caption", 0)
    if label == "content":
        return ("toc", 0)
    if label in _VISUAL_FOOTNOTE_LABELS:
        return ("paragraph", 0)
    if label in {"header", "footer", "header_image", "footer_image", "page_number", "number", "footnote", "page_footnote", "aside_text"}:
        return ("furniture", 0)
    if label in {"image", "figure"}:
        return ("figure", 0)
    return ("paragraph", 0)


def _parse_paddle_layout_page(
    page_result: dict[str, Any],
    *,
    page_no: int,
    page_info: dict[str, Any] | None = None,
    fallback_page_size: tuple[int, int] | None = None,
    default_block_kind: VisionBlockKind = "paragraph",
) -> VisionPageResult:
    """将 PaddleOCR ``POST /layout-parsing`` 单页结果转换为带精确坐标与合并单元格的 ``VisionPageResult``。"""
    pruned = page_result.get("prunedResult")
    pruned_dict = pruned if isinstance(pruned, dict) else {}

    # 严格优先使用 dataInfo 真实宽高，其次回退 prunedResult，最后兜底图像头像素尺寸
    raw_w = (page_info or {}).get("width") if isinstance(page_info, dict) else None
    raw_h = (page_info or {}).get("height") if isinstance(page_info, dict) else None
    if raw_w is None:
        raw_w = pruned_dict.get("width")
    if raw_h is None:
        raw_h = pruned_dict.get("height")
    try:
        page_w = float(raw_w) if raw_w is not None else 0.0
        page_h = float(raw_h) if raw_h is not None else 0.0
    except (TypeError, ValueError):
        page_w, page_h = 0.0, 0.0
    if (page_w <= 0 or page_h <= 0) and fallback_page_size is not None:
        fb_w, fb_h = fallback_page_size
        if fb_w > 0 and fb_h > 0:
            page_w, page_h = float(fb_w), float(fb_h)

    raw_list = pruned_dict.get("parsing_res_list")
    if not isinstance(raw_list, list):
        raw_list = page_result.get("parsing_res_list")
    items = [item for item in raw_list if isinstance(item, dict)] if isinstance(raw_list, list) else []
    items.sort(key=lambda it: int(it.get("block_order", 10**9)) if it.get("block_order") is not None else 10**9)

    blocks: list[VisionBlock] = []
    footnote_indices: set[int] = set()
    for item in items:
        label = str(item.get("block_label") or "text")
        norm_label = label.strip().lower()
        kind, level = _map_paddle_label(label)
        content = str(item.get("block_content") or "").strip()
        bbox = _normalize_pixel_bbox(item.get("block_bbox"), page_w, page_h)
        polygon = _normalize_pixel_polygon(item.get("block_polygon_points"), page_w, page_h)
        if bbox is None and polygon is not None:
            bbox = [
                min(p[0] for p in polygon),
                min(p[1] for p in polygon),
                max(p[0] for p in polygon),
                max(p[1] for p in polygon),
            ]

        if kind == "table" or (kind == "chart" and "<table" in content.lower()):
            grid = parse_html_table_to_grid(content)
            if grid is not None:
                blocks.append(
                    VisionBlock(
                        kind=kind,
                        text=grid.to_markdown(),
                        html=grid.to_html(),
                        table_rows=grid.to_expanded_rows(),
                        table_span_meta=grid.to_span_meta(),
                        bbox=bbox,
                        polygon=polygon,
                        title=grid.title,
                        confidence=0.95,
                    ),
                )
                continue

        if not content and kind not in {"figure", "chart"}:
            continue
        if norm_label in _VISUAL_FOOTNOTE_LABELS:
            footnote_indices.add(len(blocks))
        blocks.append(
            VisionBlock(
                kind=kind,
                text=content,
                title=content if kind == "heading" else "",
                level=level,
                bbox=bbox,
                polygon=polygon,
                confidence=0.94,
            ),
        )

    # 兜底：若服务端仅返回 markdown.text 而无 parsing_res_list（极简响应或无检测直出），仍按单块保留
    if not blocks:
        md_obj = page_result.get("markdown")
        md_text = str(md_obj.get("text") or "").strip() if isinstance(md_obj, dict) else ""
        if md_text:
            blocks.append(VisionBlock(kind=default_block_kind, text=md_text, bbox=None, confidence=0.8))

    blocks = _link_captions_to_group_bboxes(blocks)
    blocks = _merge_footnote_bboxes_into_visual_groups(blocks, footnote_indices)
    has_element_boxes = any(b.bbox is not None for b in blocks if not b.failed)
    precision = BBoxPrecision.EXACT_ELEMENT if has_element_boxes else BBoxPrecision.PAGE_ANCHOR
    confidence = 0.94 if blocks else 0.0
    return VisionPageResult(
        page_no=page_no,
        blocks=blocks,
        bbox_precision=precision,
        confidence=confidence,
        degraded=False,
        provider_kind=VisionProviderKind.PADDLEOCR,
        cached=False,
    )


def _map_mineru_block_type(raw_type: str) -> tuple[VisionBlockKind, int]:
    """将 MinerU ``ContentBlock.type`` 映射为统一 2D 块类型与标题层级。"""
    t = raw_type.strip().lower()
    if t == "doc_title":
        return ("heading", 1)
    if t in {"title", "section_title", "paragraph_title"}:
        return ("heading", 2)
    if t == "table":
        return ("table", 0)
    if t in {"equation", "interline_equation", "inline_equation"}:
        return ("formula", 0)
    if t in {"table_caption", "image_caption", "chart_caption", "code_caption", "caption"}:
        return ("caption", 0)
    if t == "index":
        return ("toc", 0)
    if t in {"table_footnote", "image_footnote"}:
        return ("paragraph", 0)
    if t in {"header", "footer", "page_number", "page_footnote", "aside_text"}:
        return ("furniture", 0)
    if t == "chart":
        return ("chart", 0)
    if t == "image":
        return ("figure", 0)
    if t == "seal":
        return ("seal", 0)
    return ("paragraph", 0)


def _convert_mineru_blocks_to_page_result(
    raw_blocks: Sequence[Any],
    *,
    page_no: int,
) -> VisionPageResult:
    """将 ``mineru-vl-utils`` 两阶段提取的 ``ContentBlock`` 列表转换为统一 2D ``VisionPageResult``。"""
    blocks: list[VisionBlock] = []
    footnote_indices: set[int] = set()
    any_block_failed = False

    for raw_blk in raw_blocks:
        if isinstance(raw_blk, dict):
            btype = str(raw_blk.get("type") or "text")
            raw_bbox = raw_blk.get("bbox")
            raw_angle = raw_blk.get("angle")
            raw_content = raw_blk.get("content")
            block_error = raw_blk.get("error")
        else:
            btype = str(getattr(raw_blk, "type", "text") or "text")
            raw_bbox = getattr(raw_blk, "bbox", None)
            raw_angle = getattr(raw_blk, "angle", None)
            raw_content = getattr(raw_blk, "content", None)
            block_error = getattr(raw_blk, "error", None)

        norm_type = btype.strip().lower()
        kind, level = _map_mineru_block_type(btype)
        bbox = _normalize_unit_bbox(raw_bbox)
        angle = int(raw_angle) if isinstance(raw_angle, (int, float)) else None

        if block_error is not None or (raw_content is None and kind not in {"figure", "chart"}):
            any_block_failed = True
            blocks.append(
                VisionBlock(
                    kind=kind,
                    text="",
                    bbox=bbox,
                    angle=angle,
                    level=level,
                    confidence=0.0,
                    failed=True,
                ),
            )
            continue

        content = str(raw_content or "").strip()
        if kind == "table":
            html_str = content
            if any(tok in content for tok in _OTSL_TOKENS):
                try:
                    html_str = convert_otsl_to_html(content)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"MinerU OTSL 转 HTML 失败，保留原始文本: page_no={page_no}, err={exc}")
            grid = parse_html_table_to_grid(html_str)
            if grid is not None:
                blocks.append(
                    VisionBlock(
                        kind="table",
                        text=grid.to_markdown(),
                        html=grid.to_html(),
                        table_rows=grid.to_expanded_rows(),
                        table_span_meta=grid.to_span_meta(),
                        bbox=bbox,
                        angle=angle,
                        title=grid.title,
                        confidence=0.95,
                    ),
                )
                continue

        if not content and kind not in {"figure", "chart"}:
            continue
        if norm_type in _VISUAL_FOOTNOTE_LABELS:
            footnote_indices.add(len(blocks))
        blocks.append(
            VisionBlock(
                kind=kind,
                text=content,
                title=content if kind == "heading" else "",
                level=level,
                bbox=bbox,
                angle=angle,
                confidence=0.94,
            ),
        )

    blocks = _link_captions_to_group_bboxes(blocks)
    blocks = _merge_footnote_bboxes_into_visual_groups(blocks, footnote_indices)
    valid_blocks = [b for b in blocks if not b.failed]
    has_element_boxes = any(b.bbox is not None for b in valid_blocks)
    precision = BBoxPrecision.EXACT_ELEMENT if has_element_boxes else BBoxPrecision.PAGE_ANCHOR
    confidence = 0.94 if valid_blocks else 0.0
    return VisionPageResult(
        page_no=page_no,
        blocks=blocks,
        bbox_precision=precision,
        confidence=confidence,
        degraded=any_block_failed,
        provider_kind=VisionProviderKind.MINERU,
        cached=False,
    )


class PaddleOCRProvider:
    """PaddleOCR-VL 单轨官方产线算子（唯一协议：``POST /layout-parsing`` + ``<=8`` 页微批切片）。"""

    kind = VisionProviderKind.PADDLEOCR
    compartment = CircuitCompartment.VISION_PADDLEOCR
    endpoint_path = "/layout-parsing"
    default_model_name = "paddleocr-vl-1.8"

    def __init__(
        self,
        *,
        base_url: str = "",
        api_key: str = "",
        model_name: str = "",
        model_ver: str = "",
        timeout_seconds: float = 120.0,
        max_batch_pages: int = MAX_PADDLEOCR_BATCH_PAGES,
        gateway: ModelGatewayClient | None = None,
        transport: VisionTransport | None = None,
    ) -> None:
        """初始化 PaddleOCR `/layout-parsing` 独立算子端点与微批页数上限（严格 <= 8 页）。"""
        self.base_url = base_url.strip().rstrip("/")
        self.api_key = api_key.strip()
        self.model_name = str(model_name or self.default_model_name).strip()
        self.model_ver = str(model_ver or self.model_name).strip()
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self.max_batch_pages = max(1, min(int(max_batch_pages), MAX_PADDLEOCR_BATCH_PAGES))
        self._transport = transport
        if gateway is not None:
            self.gateway: ModelGatewayClient | None = gateway
            self._owns_gateway = False
        elif self.base_url:
            self.gateway = ModelGatewayClient(
                base_url=self.base_url,
                api_key=self.api_key,
                read_timeout_seconds=self.timeout_seconds,
            )
            self._owns_gateway = True
        else:
            self.gateway = None
            self._owns_gateway = False

    async def aclose(self) -> None:
        """释放算子自建的异步 HTTP 客户端。"""
        if self._owns_gateway and self.gateway is not None:
            await self.gateway.close()

    async def _post_layout_parsing(self, payload: dict[str, Any], *, bypass_qos: bool = False) -> dict[str, Any]:
        """向唯一端点 ``POST /layout-parsing`` 发送请求并返回响应字典。"""
        if self._transport is not None:
            raw_resp = self._transport(payload)
            resolved = await raw_resp if inspect.isawaitable(raw_resp) else raw_resp
            if not isinstance(resolved, dict):
                raise VisionProviderError("PaddleOCR /layout-parsing 返回响应必须为字典对象")
            return resolved

        if self.gateway is None or not self.gateway.base_url:
            raise VisionProviderUnavailableError("PaddleOCR 算子未配置 VISION_PADDLEOCR_BASE_URL 或传输适配器")

        return await self.gateway.post_json(
            path=self.endpoint_path,
            payload=payload,
            timeout_seconds=self.timeout_seconds,
            compartment=self.compartment,
            bypass_qos=bypass_qos,
        )

    @staticmethod
    def _unwrap_layout_response(response: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """解包 PaddleOCR ``/layout-parsing`` 标准外层信封并提取 ``layoutParsingResults`` 与页面像素尺寸。"""
        inner = response.get("result")
        body = inner if isinstance(inner, dict) else response
        raw_results = body.get("layoutParsingResults")
        if not isinstance(raw_results, list):
            raise VisionProviderError("PaddleOCR /layout-parsing 响应缺少 layoutParsingResults 列表")
        layout_results = [item for item in raw_results if isinstance(item, dict)]

        data_info = body.get("dataInfo")
        if isinstance(data_info, dict):
            raw_pages = data_info.get("pages")
            if isinstance(raw_pages, list):
                page_infos = [item for item in raw_pages if isinstance(item, dict)]
            elif data_info.get("width") is not None and data_info.get("height") is not None:
                page_infos = [{"width": data_info["width"], "height": data_info["height"]}]
            else:
                page_infos = []
        else:
            page_infos = []
        return layout_results, page_infos

    @staticmethod
    def _probe_image_pixel_size(image_bytes: bytes) -> tuple[int, int] | None:
        """从单图像素头信息读取真实 ``(width, height)``，用于响应缺失尺寸时的坐标归一化兜底。"""
        try:
            with Image.open(io.BytesIO(image_bytes)) as img:
                width, height = int(img.width), int(img.height)
            return (width, height) if width > 0 and height > 0 else None
        except Exception:  # noqa: BLE001
            return None

    async def parse_pdf_batch(
        self,
        pdf_bytes: bytes,
        *,
        page_nos: Sequence[int],
        slice_fn: PdfSliceFn,
        red_seal_pages: set[int] | None = None,
        deskew_pages: set[int] | None = None,
        bypass_qos: bool = False,
    ) -> list[VisionPageResult]:
        """按 ``<= 8`` 页微批切片调用 ``POST /layout-parsing``，严格校验返回页数防静默截断。"""
        ordered_pages = sorted({int(p) for p in page_nos if int(p) >= 1})
        if not ordered_pages:
            return []
        if not pdf_bytes:
            raise ValueError("pdf_bytes 不能为空")

        # 先将可能非连续的页码集合按连续段拆分，再对每段按 <= max_batch_pages 微批切片
        contiguous_runs: list[list[int]] = []
        current_run: list[int] = [ordered_pages[0]]
        for pno in ordered_pages[1:]:
            if pno == current_run[-1] + 1:
                current_run.append(pno)
            else:
                contiguous_runs.append(current_run)
                current_run = [pno]
        contiguous_runs.append(current_run)

        all_results: list[VisionPageResult] = []
        for run in contiguous_runs:
            for offset in range(0, len(run), self.max_batch_pages):
                batch_pages = run[offset : offset + self.max_batch_pages]
                sub_pdf = slice_fn(pdf_bytes, batch_pages[0], batch_pages[-1])
                payload: dict[str, Any] = {
                    "file": base64.b64encode(sub_pdf).decode("ascii"),
                    "fileType": 0,
                    "visualize": False,
                    "restructurePages": False,
                }
                _apply_paddle_optional_flags(
                    payload,
                    use_seal_recognition=bool(red_seal_pages and any(pno in red_seal_pages for pno in batch_pages)),
                    needs_deskew=bool(deskew_pages and any(pno in deskew_pages for pno in batch_pages)),
                )
                response = await self._post_layout_parsing(payload, bypass_qos=bypass_qos)
                layout_results, page_infos = self._unwrap_layout_response(response)
                if len(layout_results) != len(batch_pages):
                    raise VisionProviderError(
                        f"PaddleOCR /layout-parsing 返回页数不完整（拒绝静默丢页）: "
                        f"expected={len(batch_pages)}, actual={len(layout_results)}, pages={batch_pages[0]}..{batch_pages[-1]}",
                    )
                for idx, page_no in enumerate(batch_pages):
                    pinfo = page_infos[idx] if idx < len(page_infos) else None
                    all_results.append(
                        _parse_paddle_layout_page(
                            layout_results[idx],
                            page_no=page_no,
                            page_info=pinfo,
                        ),
                    )
        return all_results

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int = 1,
        mime_type: str = "image/png",
        prefer_layout: bool = False,
        prompt: str | None = None,
        max_tokens: int | None = None,
        fade_red_seal: bool = False,
        has_red_seal: bool = False,
        needs_deskew: bool = False,
        element_tier: str | None = None,
        bypass_qos: bool = False,
    ) -> VisionPageResult:
        """单图调用 ``POST /layout-parsing``（``fileType=1``, ``visualize=false``），支持探针联动与公式直出。"""
        del mime_type, prefer_layout, prompt, max_tokens
        if page_no < 1:
            raise ValueError("page_no 必须大于等于 1")
        if not image_bytes:
            raise ValueError("image_bytes 不能为空")

        effective_bytes = fade_red_seal_for_ocr(image_bytes) if fade_red_seal else image_bytes
        payload: dict[str, Any] = {
            "file": base64.b64encode(effective_bytes).decode("ascii"),
            "fileType": 1,
            "visualize": False,
            "restructurePages": False,
        }
        _apply_paddle_optional_flags(
            payload,
            use_seal_recognition=bool(has_red_seal and not fade_red_seal),
            needs_deskew=needs_deskew,
            element_tier=element_tier,
        )
        response = await self._post_layout_parsing(payload, bypass_qos=bypass_qos)
        layout_results, page_infos = self._unwrap_layout_response(response)
        if len(layout_results) != 1:
            raise VisionProviderError(f"PaddleOCR /layout-parsing 单图返回页数异常: expected=1, actual={len(layout_results)}")
        pinfo = page_infos[0] if page_infos else None
        fallback_size = self._probe_image_pixel_size(effective_bytes)
        default_kind: VisionBlockKind = "formula" if element_tier == "layout_formula" else "paragraph"
        return _parse_paddle_layout_page(
            layout_results[0],
            page_no=page_no,
            page_info=pinfo,
            fallback_page_size=fallback_size,
            default_block_kind=default_kind,
        )


_VISION_CACHE_CONCURRENCY = 16
_VISION_PAGE_FALLBACK_CONCURRENCY = 8
_VISION_PDF_RASTER_DPI = 150


def _encode_pil_png(pil_image: Image.Image) -> bytes:
    """将 PIL 图像编码为 PNG 字节流。"""
    buf = io.BytesIO()
    pil_image.save(buf, format="PNG")
    return buf.getvalue()


def _rasterize_pdf_pages_single_doc(
    pdf_bytes: bytes,
    page_nos: Sequence[int],
    *,
    dpi: int = _VISION_PDF_RASTER_DPI,
) -> dict[int, bytes]:
    """复用单个 ``pypdfium2.PdfDocument`` 批量光栅化指定页为 PNG 字节流。"""
    import pypdfium2

    safe_dpi = max(72, min(int(dpi), 300))
    scale = safe_dpi / 72.0
    rendered: dict[int, bytes] = {}
    pdfium_doc = pypdfium2.PdfDocument(pdf_bytes)
    try:
        total_pages = len(pdfium_doc)
        for pno in page_nos:
            if pno < 1 or pno > total_pages:
                continue
            page = pdfium_doc[pno - 1]
            try:
                bitmap = page.render(scale=scale)
                try:
                    pil_img = bitmap.to_pil()
                    rendered[pno] = _encode_pil_png(pil_img)
                finally:
                    bitmap.close()
            finally:
                page.close()
    finally:
        pdfium_doc.close()
    return rendered


class MinerUProvider:
    """MinerU 官方 ``mineru-vl-utils`` 两阶段算子（单轨 OpenAI ``/v1``，无分支兼容 NPU 2.5 与 GPU 4.x）。"""

    kind = VisionProviderKind.MINERU
    compartment = CircuitCompartment.VISION_MINERU
    default_model_name = "mineru2.5-pro-2605-1.2b"

    def __init__(
        self,
        *,
        base_url: str = "",
        api_key: str = "",
        model_name: str = "",
        model_ver: str = "",
        timeout_seconds: float = 120.0,
        mineru_client: Any | None = None,
    ) -> None:
        """初始化 MinerU ``mineru-vl-utils`` HTTP 算子（默认启用 ``isolate_block_errors=True``）。"""
        self.base_url = base_url.strip().rstrip("/")
        self.api_key = api_key.strip()
        self.model_name = str(model_name or self.default_model_name).strip()
        self.model_ver = str(model_ver or self.model_name).strip()
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self._client = mineru_client
        self._owns_client = mineru_client is None

    def _get_client(self) -> Any:
        """懒初始化 ``MinerUClient(backend='http-client')``，统一对接昇腾 NPU 与 GPU OpenAI ``/v1`` 服务。"""
        if self._client is not None:
            return self._client
        if not self.base_url:
            raise VisionProviderUnavailableError("MinerU 算子未配置 VISION_MINERU_BASE_URL")
        headers: dict[str, str] | None = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else None
        client = MinerUClient(
            backend="http-client",
            model_name=self.model_name,
            server_url=self.base_url,
            server_headers=headers,
            http_timeout=int(self.timeout_seconds),
            use_tqdm=False,
            skip_model_name_checking=True,
            isolate_block_errors=True,
        )
        self._client = client
        return client

    async def aclose(self) -> None:
        """关闭自建的 ``MinerUClient`` 底层连接池。"""
        if self._owns_client and self._client is not None:
            aclose_fn = getattr(self._client, "aclose", None)
            if callable(aclose_fn):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res

    @staticmethod
    def _decode_pil_image(image_bytes: bytes) -> Image.Image:
        """将原始图像字节解码为 RGB PIL.Image 供 ``mineru-vl-utils`` 两阶段裁块。"""
        with Image.open(io.BytesIO(image_bytes)) as img:
            return img.convert("RGB")

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int = 1,
        mime_type: str = "image/png",
        prefer_layout: bool = True,
        prompt: str | None = None,
        max_tokens: int | None = None,
        element_tier: str | None = None,
        bypass_qos: bool = False,
    ) -> VisionPageResult:
        """执行 ``MinerUClient`` 提取：整页走两阶段高清裁块，裁切公式条带直调单步提取并支持空结果救援。"""
        del mime_type, prefer_layout, prompt, max_tokens, bypass_qos
        if page_no < 1:
            raise ValueError("page_no 必须大于等于 1")
        if not image_bytes:
            raise ValueError("image_bytes 不能为空")

        client = self._get_client()
        pil_image = await asyncio.to_thread(self._decode_pil_image, image_bytes)
        content_extract_fn = getattr(client, "aio_content_extract", None)
        if element_tier == "layout_formula" and callable(content_extract_fn):
            extracted = await content_extract_fn(pil_image, type="equation")
            text = str(extracted).strip() if extracted is not None else ""
            if not text:
                return VisionPageResult(
                    page_no=page_no,
                    blocks=[],
                    bbox_precision=BBoxPrecision.PAGE_ANCHOR,
                    confidence=0.0,
                    degraded=False,
                    provider_kind=VisionProviderKind.MINERU,
                    cached=False,
                )
            return _convert_mineru_blocks_to_page_result(
                [{"type": "equation", "bbox": [0.0, 0.0, 1.0, 1.0], "angle": 0, "content": text}],
                page_no=page_no,
            )
        if element_tier == "ocr_only" and callable(content_extract_fn):
            extracted = await content_extract_fn(pil_image, type="text")
            text = str(extracted).strip() if extracted is not None else ""
            if text:
                return _convert_mineru_blocks_to_page_result(
                    [{"type": "text", "bbox": [0.0, 0.0, 1.0, 1.0], "angle": 0, "content": text}],
                    page_no=page_no,
                )

        raw_blocks = await client.aio_two_step_extract(pil_image)
        page_res = _convert_mineru_blocks_to_page_result(raw_blocks, page_no=page_no)
        if element_tier and not page_res.has_content() and callable(content_extract_fn):
            extracted = await content_extract_fn(pil_image, type="text")
            text = str(extracted).strip() if extracted is not None else ""
            if text:
                return _convert_mineru_blocks_to_page_result(
                    [{"type": "text", "bbox": [0.0, 0.0, 1.0, 1.0], "angle": 0, "content": text}],
                    page_no=page_no,
                )
        return page_res

    async def parse_pages_batch(
        self,
        page_images: Sequence[tuple[int, bytes]],
    ) -> list[VisionPageResult]:
        """批量并发调用 ``MinerUClient.aio_batch_two_step_extract`` 解析多页图像。"""
        if not page_images:
            return []
        client = self._get_client()
        decode_sem = asyncio.Semaphore(_VISION_CACHE_CONCURRENCY)

        async def _decode_one(img_bytes: bytes) -> Image.Image:
            async with decode_sem:
                return await asyncio.to_thread(self._decode_pil_image, img_bytes)

        pil_images = list(await asyncio.gather(*(_decode_one(img_bytes) for _, img_bytes in page_images)))
        batch_fn = getattr(client, "aio_batch_two_step_extract", None)
        if callable(batch_fn):
            batch_results = await batch_fn(pil_images)
        else:
            extract_sem = asyncio.Semaphore(_VISION_PAGE_FALLBACK_CONCURRENCY)

            async def _extract_one(img: Image.Image) -> Any:
                async with extract_sem:
                    return await client.aio_two_step_extract(img)

            batch_results = list(await asyncio.gather(*(_extract_one(img) for img in pil_images)))
        if len(batch_results) != len(page_images):
            raise VisionProviderError(f"MinerU 批量提取返回页数不匹配: expected={len(page_images)}, actual={len(batch_results)}")
        return [_convert_mineru_blocks_to_page_result(raw_blocks, page_no=page_no) for (page_no, _), raw_blocks in zip(page_images, batch_results, strict=True)]


class QwenVlmFallbackProvider:
    """Qwen-VL 独立元素级多模态算子（唯一协议：OpenAI ``/v1/chat/completions``，内置防幻觉铁笼与 N-gram 熔断）。"""

    kind = VisionProviderKind.QWEN_VLM
    compartment = CircuitCompartment.VISION_QWEN_VLM
    endpoint_path = "/v1/chat/completions"
    default_model_name = "qwen-vl"
    default_chat_prompt = (
        "你是企业工程文档多模态解析专家。请严格依据图片内容输出简洁准确的中文解析，"
        "包含图中的关键标注文字、结构/流程/数据含义；若含表格请输出 Markdown 表格，禁止臆测编造。"
    )

    def __init__(
        self,
        *,
        base_url: str = "",
        api_key: str = "",
        model_name: str = "",
        model_ver: str = "",
        timeout_seconds: float = 60.0,
        gateway: ModelGatewayClient | None = None,
        transport: VisionTransport | None = None,
        temperature: float = DEFAULT_QWEN_TEMPERATURE,
        repetition_penalty: float = DEFAULT_QWEN_REPETITION_PENALTY,
        max_tokens: int = DEFAULT_QWEN_MAX_TOKENS,
        ngram_size: int = DEFAULT_NGRAM_SIZE,
        max_ngram_repeats: int = DEFAULT_NGRAM_MAX_REPEATS,
        enable_thinking: bool = False,
    ) -> None:
        """初始化 Qwen-VL 单图元素级算子，锁定 ``temperature=0.0``、``repetition_penalty=1.02`` 与默认关闭思考模式。"""
        self.base_url = base_url.strip().rstrip("/")
        self.api_key = api_key.strip()
        self.model_name = str(model_name or self.default_model_name).strip()
        self.model_ver = str(model_ver or self.model_name).strip()
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self._transport = transport
        self.temperature = float(temperature)
        self.repetition_penalty = float(repetition_penalty)
        self.max_tokens = max(1, int(max_tokens))
        self.ngram_size = max(1, int(ngram_size))
        self.max_ngram_repeats = max(1, int(max_ngram_repeats))
        self.enable_thinking = bool(enable_thinking)
        if gateway is not None:
            self.gateway: ModelGatewayClient | None = gateway
            self._owns_gateway = False
        elif self.base_url:
            self.gateway = ModelGatewayClient(
                base_url=self.base_url,
                api_key=self.api_key,
                read_timeout_seconds=self.timeout_seconds,
            )
            self._owns_gateway = True
        else:
            self.gateway = None
            self._owns_gateway = False

    async def aclose(self) -> None:
        """释放算子自建的异步 HTTP 客户端。"""
        if self._owns_gateway and self.gateway is not None:
            await self.gateway.close()

    def _build_payload(
        self,
        image_bytes: bytes,
        *,
        mime_type: str,
        prompt: str | None = None,
        max_tokens: int | None = None,
    ) -> dict[str, Any]:
        """构造唯一 OpenAI ``/v1/chat/completions`` 多模态单图请求载荷。"""
        b64_data = base64.b64encode(image_bytes).decode("ascii")
        effective_mime = mime_type if mime_type and mime_type.startswith("image/") else "image/png"
        effective_prompt = (prompt or self.default_chat_prompt).strip()
        return {
            "model": self.model_name,
            "temperature": self.temperature,
            "repetition_penalty": self.repetition_penalty,
            "max_tokens": max(1, int(max_tokens if max_tokens is not None else self.max_tokens)),
            "chat_template_kwargs": {"enable_thinking": self.enable_thinking},
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "image_url",
                            "image_url": {"url": f"data:{effective_mime};base64,{b64_data}"},
                        },
                        {"type": "text", "text": effective_prompt},
                    ],
                },
            ],
        }

    @staticmethod
    def _extract_chat_content(response: dict[str, Any]) -> str:
        """从 OpenAI Chat Completions 响应中提取文本内容。"""
        choices = response.get("choices")
        if isinstance(choices, list) and choices:
            first = choices[0]
            if isinstance(first, dict):
                message = first.get("message")
                if isinstance(message, dict) and isinstance(message.get("content"), str):
                    return message["content"]
        raise VisionProviderError("Qwen-VL /v1/chat/completions 响应缺少 choices[0].message.content")

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int = 1,
        mime_type: str = "image/png",
        prefer_layout: bool = False,
        prompt: str | None = None,
        max_tokens: int | None = None,
        bypass_qos: bool = False,
    ) -> VisionPageResult:
        """调用 Qwen-VL 解析单块图表/手写体，强制 ``PAGE_ANCHOR`` 防幻觉铁笼并执行 N-gram 熔断。"""
        del prefer_layout
        if page_no < 1:
            raise ValueError("page_no 必须大于等于 1")
        if not image_bytes:
            raise ValueError("image_bytes 不能为空")

        payload = self._build_payload(image_bytes, mime_type=mime_type, prompt=prompt, max_tokens=max_tokens)
        if self._transport is not None:
            raw_resp = self._transport(payload)
            response = await raw_resp if inspect.isawaitable(raw_resp) else raw_resp
            if not isinstance(response, dict):
                raise VisionProviderError("Qwen-VL 返回响应必须为字典对象")
        else:
            if self.gateway is None or not self.gateway.base_url:
                raise VisionProviderUnavailableError("Qwen-VL 算子未配置 VISION_QWEN_VLM_BASE_URL 或传输适配器")
            response = await self.gateway.post_json(
                path=self.endpoint_path,
                payload=payload,
                timeout_seconds=self.timeout_seconds,
                compartment=self.compartment,
                bypass_qos=bypass_qos,
            )

        raw_text = self._extract_chat_content(response)
        trimmed_text, loop_detected = detect_and_trim_ngram_loop(
            raw_text,
            n=self.ngram_size,
            max_repeats=self.max_ngram_repeats,
        )
        if loop_detected:
            logger.warning(
                f"Qwen VLM 触发 N-gram 重复循环熔断: page_no={page_no}, raw_len={len(raw_text)}, trimmed_len={len(trimmed_text)}",
            )

        blocks: list[VisionBlock] = []
        if trimmed_text.strip():
            blocks.append(
                VisionBlock(
                    kind="paragraph",
                    text=trimmed_text.strip(),
                    bbox=None,
                    confidence=0.85 if not loop_detected else 0.5,
                ),
            )

        return VisionPageResult(
            page_no=page_no,
            blocks=blocks,
            bbox_precision=BBoxPrecision.PAGE_ANCHOR,
            confidence=0.85 if blocks else 0.0,
            degraded=bool(response.get("degraded", False)) or loop_detected,
            provider_kind=VisionProviderKind.QWEN_VLM,
            cached=False,
        )


class VisionPageCache:
    """基于 RustFS 的单页与元素级视觉解析 SHA-256 持久化缓存。"""

    def __init__(self, storage: RustFSClient, bucket: str | None = None) -> None:
        """初始化视觉页面缓存的底层对象存储客户端与目标桶。"""
        self.storage = storage
        self.bucket = bucket or getattr(storage, "bucket_raw", "kb-raw")

    async def get(
        self,
        provider_kind: VisionProviderKind,
        image_bytes: bytes,
        *,
        page_no: int = 1,
        model_ver: str = "",
        content_sha256: str | None = None,
    ) -> VisionPageResult | None:
        """按 ``(provider_kind, model_ver, sha256, page_no)`` 查询页面级视觉缓存。"""
        digest = content_sha256 or compute_image_sha256(image_bytes)
        cache_key = build_vision_cache_key(provider_kind, digest, page_no=page_no, model_ver=model_ver)
        try:
            raw_bytes = await self.storage.get_object(self.bucket, cache_key)
        except FileNotFoundError:
            return None
        except OSError as exc:
            logger.warning(f"读取视觉页面缓存失败（降级为未命中）: key={cache_key}, error={exc}")
            return None

        try:
            parsed = VisionPageResult.model_validate_json(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValidationError, ValueError) as exc:
            logger.warning(f"视觉页面缓存反序列化失败（忽略旧版或损坏条目）: key={cache_key}, error={exc}")
            return None

        return parsed.model_copy(update={"page_no": page_no, "cached": True})

    async def put(
        self,
        provider_kind: VisionProviderKind,
        image_bytes: bytes,
        result: VisionPageResult,
        *,
        page_no: int | None = None,
        model_ver: str = "",
        content_sha256: str | None = None,
    ) -> str:
        """将结构化 2D 视觉页面结果写入对象存储缓存。"""
        digest = content_sha256 or compute_image_sha256(image_bytes)
        resolved_page_no = result.page_no if page_no is None else int(page_no)
        cache_key = build_vision_cache_key(provider_kind, digest, page_no=resolved_page_no, model_ver=model_ver)
        payload = result.model_copy(update={"page_no": resolved_page_no, "cached": False}).model_dump_json()
        await self.storage.put_object(
            bucket=self.bucket,
            key=cache_key,
            body=payload.encode("utf-8"),
            content_type="application/json",
        )
        return cache_key

    async def get_element(
        self,
        provider_kind: VisionProviderKind,
        image_bytes: bytes,
        *,
        tier: str = "default",
        model_ver: str = "",
        page_no: int = 1,
    ) -> VisionPageResult | None:
        """按跨页共享的 ``(provider_kind, model_ver, tier, sha256)`` 查询元素级视觉缓存。"""
        digest = compute_image_sha256(image_bytes)
        cache_key = build_vision_element_cache_key(provider_kind, digest, tier=tier, model_ver=model_ver)
        try:
            raw_bytes = await self.storage.get_object(self.bucket, cache_key)
        except FileNotFoundError:
            return None
        except OSError as exc:
            logger.warning(f"读取元素级视觉缓存失败（降级为未命中）: key={cache_key}, error={exc}")
            return None

        try:
            parsed = VisionPageResult.model_validate_json(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValidationError, ValueError) as exc:
            logger.warning(f"元素级视觉缓存反序列化失败（忽略旧版或损坏条目）: key={cache_key}, error={exc}")
            return None

        return parsed.model_copy(update={"page_no": max(1, int(page_no)), "cached": True})

    async def put_element(
        self,
        provider_kind: VisionProviderKind,
        image_bytes: bytes,
        result: VisionPageResult,
        *,
        tier: str = "default",
        model_ver: str = "",
    ) -> str:
        """将元素级视觉解析结果写入跨页共享缓存。"""
        digest = compute_image_sha256(image_bytes)
        cache_key = build_vision_element_cache_key(provider_kind, digest, tier=tier, model_ver=model_ver)
        payload = result.model_copy(update={"page_no": 1, "cached": False}).model_dump_json()
        await self.storage.put_object(
            bucket=self.bucket,
            key=cache_key,
            body=payload.encode("utf-8"),
            content_type="application/json",
        )
        return cache_key


_RECOVERABLE_PROVIDER_ERRORS = (
    VisionProviderError,
    ModelGatewayError,
    httpx.HTTPError,
    TimeoutError,
    OSError,
    RuntimeError,
    ValueError,
)


class VisionProviderRegistry:
    """算子化视觉提供方注册中心：支持三方正交独立配置、按算子分舱熔断、PDF 微批切片与页面缓存。"""

    def __init__(
        self,
        providers: Sequence[VisionProvider] | None = None,
        *,
        cache: VisionPageCache | None = None,
        storage: RustFSClient | None = None,
        cache_bucket: str | None = None,
        low_confidence_threshold: float = DEFAULT_LOW_CONFIDENCE_THRESHOLD,
        qos_governor: QoSGovernor | None = None,
        default_qos_priority: QoSPriority = QoSPriority.P1_FASTTRACK,
    ) -> None:
        """初始化视觉提供方注册表、分舱 QoS 治理器与可选页面缓存。"""
        self._providers: dict[VisionProviderKind, VisionProvider] = {}
        if cache is not None:
            self.cache: VisionPageCache | None = cache
        elif storage is not None:
            self.cache = VisionPageCache(storage=storage, bucket=cache_bucket)
        else:
            self.cache = None
        self.low_confidence_threshold = max(0.0, min(1.0, float(low_confidence_threshold)))
        self.qos_governor = qos_governor
        self.default_qos_priority = default_qos_priority
        self._local_aimd: dict[CircuitCompartment, WindowedMinRttAimd] = {}
        self._dynamic_gates: dict[tuple[CircuitCompartment, str, int], AdaptiveConcurrencyGate] = {}
        if providers:
            for provider in providers:
                self.register(provider)

    @classmethod
    def from_settings(
        cls,
        settings: Any,
        *,
        gateway: ModelGatewayClient | None = None,
        storage: RustFSClient | None = None,
        qos_governor: QoSGovernor | None = None,
        default_qos_priority: QoSPriority = QoSPriority.P1_FASTTRACK,
    ) -> VisionProviderRegistry:
        """按独立算子配置（``VISION_PADDLEOCR_*`` / ``VISION_MINERU_*`` / ``VISION_QWEN_VLM_*``）注册视觉提供方，缺失配置不注册。"""
        explicit_names = {str(item).strip().lower() for item in (getattr(settings, "KB_VISION_PROVIDERS", []) or []) if str(item).strip()}
        shared_url = str(getattr(settings, "MODEL_GATEWAY_BASE_URL", "") or "").strip()
        shared_key = str(getattr(settings, "MODEL_GATEWAY_API_KEY", "") or "").strip()

        providers: list[VisionProvider] = []

        # 1. PaddleOCR (/layout-parsing)
        paddle_url = str(getattr(settings, "VISION_PADDLEOCR_BASE_URL", "") or "").strip()
        paddle_key = str(getattr(settings, "VISION_PADDLEOCR_API_KEY", "") or "").strip()
        paddle_model = str(getattr(settings, "VISION_PADDLEOCR_MODEL", "") or "").strip()
        paddle_timeout = float(getattr(settings, "VISION_PADDLEOCR_TIMEOUT_SECONDS", 120.0) or 120.0)
        paddle_batch = int(getattr(settings, "VISION_PADDLEOCR_MAX_BATCH_PAGES", MAX_PADDLEOCR_BATCH_PAGES) or MAX_PADDLEOCR_BATCH_PAGES)
        if paddle_url:
            providers.append(
                PaddleOCRProvider(
                    base_url=paddle_url,
                    api_key=paddle_key,
                    model_name=paddle_model or PaddleOCRProvider.default_model_name,
                    model_ver=paddle_model,
                    timeout_seconds=paddle_timeout,
                    max_batch_pages=paddle_batch,
                ),
            )
        elif VisionProviderKind.PADDLEOCR.value in explicit_names and (shared_url or gateway is not None):
            providers.append(
                PaddleOCRProvider(
                    base_url=shared_url,
                    api_key=paddle_key or shared_key,
                    model_name=paddle_model or PaddleOCRProvider.default_model_name,
                    model_ver=paddle_model,
                    timeout_seconds=paddle_timeout,
                    max_batch_pages=paddle_batch,
                    gateway=gateway,
                ),
            )

        # 2. MinerU (mineru-vl-utils OpenAI /v1)
        mineru_url = str(getattr(settings, "VISION_MINERU_BASE_URL", "") or "").strip()
        mineru_key = str(getattr(settings, "VISION_MINERU_API_KEY", "") or "").strip()
        mineru_model = str(getattr(settings, "VISION_MINERU_MODEL", "") or "").strip()
        mineru_timeout = float(getattr(settings, "VISION_MINERU_TIMEOUT_SECONDS", 120.0) or 120.0)
        if mineru_url:
            providers.append(
                MinerUProvider(
                    base_url=mineru_url,
                    api_key=mineru_key,
                    model_name=mineru_model or MinerUProvider.default_model_name,
                    model_ver=mineru_model,
                    timeout_seconds=mineru_timeout,
                ),
            )
        elif VisionProviderKind.MINERU.value in explicit_names and shared_url:
            providers.append(
                MinerUProvider(
                    base_url=shared_url,
                    api_key=mineru_key or shared_key,
                    model_name=mineru_model or MinerUProvider.default_model_name,
                    model_ver=mineru_model,
                    timeout_seconds=mineru_timeout,
                ),
            )

        # 3. Qwen-VL (OpenAI /v1/chat/completions single-element fallback)
        vlm_url = str(getattr(settings, "VISION_QWEN_VLM_BASE_URL", "") or "").strip()
        vlm_key = str(getattr(settings, "VISION_QWEN_VLM_API_KEY", "") or "").strip()
        vlm_model = str(getattr(settings, "VISION_QWEN_VLM_MODEL", "") or "").strip()
        vlm_timeout = float(getattr(settings, "VISION_QWEN_VLM_TIMEOUT_SECONDS", 60.0) or 60.0)
        if vlm_url:
            providers.append(
                QwenVlmFallbackProvider(
                    base_url=vlm_url,
                    api_key=vlm_key,
                    model_name=vlm_model or QwenVlmFallbackProvider.default_model_name,
                    model_ver=vlm_model,
                    timeout_seconds=vlm_timeout,
                ),
            )
        elif VisionProviderKind.QWEN_VLM.value in explicit_names and (shared_url or gateway is not None):
            providers.append(
                QwenVlmFallbackProvider(
                    base_url=shared_url,
                    api_key=vlm_key or shared_key,
                    model_name=vlm_model or QwenVlmFallbackProvider.default_model_name,
                    model_ver=vlm_model,
                    timeout_seconds=vlm_timeout,
                    gateway=gateway,
                ),
            )

        return cls(
            providers=providers,
            storage=storage,
            cache_bucket=getattr(settings, "RUSTFS_BUCKET_RAW", None),
            qos_governor=qos_governor,
            default_qos_priority=default_qos_priority,
        )

    def with_ingest_priority(self, priority: QoSPriority) -> VisionProviderRegistry:
        """Bind an attempt priority without mutating the shared provider registry."""
        registry = copy(self)
        registry.default_qos_priority = priority
        return registry

    async def aclose(self) -> None:
        """释放各视觉算子自建的异步 HTTP 客户端。"""
        for provider in self._providers.values():
            aclose_fn = getattr(provider, "aclose", None)
            if callable(aclose_fn):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res

    def register(self, provider: VisionProvider) -> None:
        """注册或替换指定类型的视觉解析提供方。"""
        self._providers[provider.kind] = provider

    def unregister(self, kind: VisionProviderKind) -> None:
        """注销指定类型的视觉解析提供方。"""
        self._providers.pop(kind, None)

    def get(self, kind: VisionProviderKind) -> VisionProvider | None:
        """按提供方类型查询已注册实例。"""
        return self._providers.get(kind)

    def list_kinds(self) -> list[VisionProviderKind]:
        """返回已注册的视觉解析提供方类型列表。"""
        return list(self._providers.keys())

    @property
    def state(self) -> VisionRoutingState:
        """根据当前已注册提供方组合计算四态路由模式。"""
        registered = set(self._providers.keys())
        if not registered:
            return VisionRoutingState.NO_VISION
        has_paddle = VisionProviderKind.PADDLEOCR in registered
        has_mineru = VisionProviderKind.MINERU in registered
        has_vlm = VisionProviderKind.QWEN_VLM in registered
        if has_paddle and has_mineru and has_vlm:
            return VisionRoutingState.FULL_TRIAD
        if has_vlm and (has_paddle or has_mineru):
            return VisionRoutingState.OCR_PLUS_VLM
        return VisionRoutingState.SINGLE_OCR

    def is_available(self) -> bool:
        """判断当前是否存在至少一个可用视觉解析提供方。"""
        return self.state != VisionRoutingState.NO_VISION

    def _resolve_chain(self, *, prefer_layout: bool) -> list[VisionProvider]:
        """按整页路由优先级生成当前可用的提供方执行链（Qwen-VL 仅做无版面引擎时的末级兜底）。"""
        order = (
            (VisionProviderKind.MINERU, VisionProviderKind.PADDLEOCR, VisionProviderKind.QWEN_VLM)
            if prefer_layout
            else (VisionProviderKind.PADDLEOCR, VisionProviderKind.MINERU, VisionProviderKind.QWEN_VLM)
        )
        return [self._providers[kind] for kind in order if kind in self._providers]

    def _resolve_element_chain(self, preferred_provider: str | None) -> list[VisionProvider]:
        """按元素级算力分级偏好构造视觉提供方执行链（OCR/公式优先轻量引擎，Qwen-VL 仅做复杂图或末级兜底）。"""
        pref = str(preferred_provider or "").strip().lower()
        if pref == VisionProviderKind.QWEN_VLM.value:
            order = (VisionProviderKind.QWEN_VLM, VisionProviderKind.MINERU, VisionProviderKind.PADDLEOCR)
        elif pref == VisionProviderKind.MINERU.value:
            order = (VisionProviderKind.MINERU, VisionProviderKind.PADDLEOCR, VisionProviderKind.QWEN_VLM)
        else:
            order = (VisionProviderKind.PADDLEOCR, VisionProviderKind.MINERU, VisionProviderKind.QWEN_VLM)
        return [self._providers[kind] for kind in order if kind in self._providers]

    @staticmethod
    def _provider_cache_model_ver(provider: VisionProvider, explicit_model_ver: str) -> str:
        """解析缓存键使用的模型版本号，调用方显式指定优先于提供方实例属性。"""
        if explicit_model_ver.strip():
            return explicit_model_ver.strip()
        return str(getattr(provider, "model_ver", "") or "").strip()

    @staticmethod
    def _provider_qos_weight(provider: VisionProvider) -> int:
        """按视觉提供方类型计算 QoS 算力权重（VLM 占 3，OCR/版面引擎占 1）。"""
        if provider.kind == VisionProviderKind.QWEN_VLM:
            return WEIGHT_VLM_PAGE
        return WEIGHT_TEXT_UNIT

    def _get_local_aimd(self, compartment: CircuitCompartment) -> WindowedMinRttAimd:
        """无外部 QoSGovernor 时返回按分舱隔离的本地 Min-RTT AIMD 动态窗口控制器。"""
        aimd = self._local_aimd.get(compartment)
        if aimd is None:
            aimd = WindowedMinRttAimd(initial_window=8, min_window=1, max_window=16)
            self._local_aimd[compartment] = aimd
        return aimd

    def _get_dynamic_gate(
        self,
        compartment: CircuitCompartment,
        governor: QoSGovernor | None,
        priority: QoSPriority,
        weight: int,
    ) -> AdaptiveConcurrencyGate:
        """返回与 QoSGovernor / AIMD 实时窗口绑定的动态背压闸门（零硬编码静态并发数）。"""
        key = (compartment, priority.value, max(1, int(weight)))
        gate = self._dynamic_gates.get(key)
        if gate is None:
            if governor is not None:
                bound_governor = governor
                bound_priority = priority
                bound_weight = weight

                def _gov_limit() -> int:
                    return bound_governor.dynamic_concurrency_limit(bound_priority, bound_weight)

                gate = AdaptiveConcurrencyGate(_gov_limit)
            else:
                local_aimd = self._get_local_aimd(compartment)

                def _local_limit() -> int:
                    return local_aimd.current_window

                gate = AdaptiveConcurrencyGate(_local_limit)
            self._dynamic_gates[key] = gate
        return gate

    async def _invoke_provider(
        self,
        provider: VisionProvider,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str,
        prefer_layout: bool,
        priority: QoSPriority,
        prompt: str | None = None,
        max_tokens: int | None = None,
        fade_red_seal: bool = False,
        has_red_seal: bool = False,
        needs_deskew: bool = False,
        element_tier: str | None = None,
        weight_override: int | None = None,
        batch_backpressure: bool = False,
    ) -> VisionPageResult:
        """在提供方专属分舱熔断、动态 AIMD 背压与 QoS 租约保护下调用单个视觉解析提供方。"""
        governor = self.qos_governor
        compartment = provider_compartment(provider.kind)
        lease_token: LeaseToken | None = None
        effective_weight = weight_override if weight_override is not None else self._provider_qos_weight(provider)
        if governor is not None:
            governor = governor.for_compartment(compartment)
            if governor.circuit_breaker.get_state(compartment) == CircuitState.OPEN:
                raise VisionProviderUnavailableError(f"视觉提供方 {provider.kind.value} 熔断")

        gate = self._get_dynamic_gate(compartment, governor, priority, effective_weight) if batch_backpressure else None
        async with gate.slot() if gate is not None else nullcontext():
            if governor is not None:
                if batch_backpressure:
                    lease_token = await governor.acquire_for_batch_work(compartment, priority, effective_weight)
                else:
                    lease_token = await governor.acquire_for_request(compartment, priority, effective_weight)

            parse_kwargs: dict[str, Any] = {"page_no": page_no, "mime_type": mime_type}
            try:
                sig = inspect.signature(provider.parse_page)
                has_var_kw = any(param.kind == inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values())
                if "prefer_layout" in sig.parameters or has_var_kw:
                    parse_kwargs["prefer_layout"] = prefer_layout
                if prompt is not None and ("prompt" in sig.parameters or has_var_kw):
                    parse_kwargs["prompt"] = prompt
                if max_tokens is not None and ("max_tokens" in sig.parameters or has_var_kw):
                    parse_kwargs["max_tokens"] = max_tokens
                if fade_red_seal and ("fade_red_seal" in sig.parameters or has_var_kw):
                    parse_kwargs["fade_red_seal"] = True
                if has_red_seal and ("has_red_seal" in sig.parameters or has_var_kw):
                    parse_kwargs["has_red_seal"] = True
                if needs_deskew and ("needs_deskew" in sig.parameters or has_var_kw):
                    parse_kwargs["needs_deskew"] = True
                if element_tier is not None and ("element_tier" in sig.parameters or has_var_kw):
                    parse_kwargs["element_tier"] = element_tier
                if governor is not None and ("bypass_qos" in sig.parameters or has_var_kw):
                    parse_kwargs["bypass_qos"] = True
            except (TypeError, ValueError):
                pass

            started = time.perf_counter()
            async with governor.active_request(lease_token) if governor is not None and lease_token is not None else nullcontext():
                try:
                    result = await provider.parse_page(image_bytes, **parse_kwargs)
                    elapsed = max(0.0, time.perf_counter() - started)
                    if governor is not None:
                        await governor.record_success_async(compartment, rtt_seconds=elapsed)
                    elif batch_backpressure:
                        self._get_local_aimd(compartment).record_success(elapsed)
                    return result
                except Exception as exc:
                    raw_status = getattr(exc, "status_code", None)
                    status_code = int(raw_status) if isinstance(raw_status, int) else None
                    if governor is not None:
                        await governor.record_failure_async(compartment, status_code=status_code)
                        if status_code in (429, 503):
                            raise await governor.bulk_deferral() or QoSDeferred("upstream_throttle") from exc
                    elif batch_backpressure and status_code in (429, 503):
                        self._get_local_aimd(compartment).record_throttle(status_code=status_code)
                    raise

    async def parse_pdf_batch_with_fallback(
        self,
        pdf_bytes: bytes,
        *,
        page_nos: Sequence[int],
        slice_fn: PdfSliceFn,
        render_page_fn: PdfRenderPageFn,
        prefer_layout: bool = False,
        use_cache: bool = True,
        model_ver: str = "",
        priority: QoSPriority | str | None = None,
        red_seal_pages: set[int] | None = None,
        deskew_pages: set[int] | None = None,
        content_sha256: str | None = None,
    ) -> dict[int, VisionPageResult]:
        """对连续 PDF 视觉页区间优先使用 PaddleOCR ``<=8`` 页子 PDF 微批或 MinerU 批提取，失败逐页回退链。"""
        if not self.is_available():
            raise CustomException(
                status_code=422,
                detail="ERR_NO_VISION_PROVIDER: 未注册任何可用视觉解析提供方",
                custom_code=42201,
            )

        ordered_pages = sorted({int(p) for p in page_nos if int(p) >= 1})
        if not ordered_pages:
            return {}

        effective_priority = (
            self.default_qos_priority if priority is None else (priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower()))
        )
        chain = self._resolve_chain(prefer_layout=prefer_layout)
        primary = chain[0]
        results_by_page: dict[int, VisionPageResult] = {}
        rasterized_pages: dict[int, bytes] = {}
        normalized_sha256 = content_sha256.strip().lower() if isinstance(content_sha256, str) and content_sha256.strip() else None

        async def _batch_cache_get(
            provider_kind: VisionProviderKind,
            pages: Sequence[int],
            *,
            cache_ver: str,
            pdf_sha256: str | None,
        ) -> list[int]:
            if not (use_cache and self.cache is not None):
                return list(pages)
            cache_sem = asyncio.Semaphore(_VISION_CACHE_CONCURRENCY)
            cache_obj = self.cache

            async def _get_one(pno: int) -> tuple[int, VisionPageResult | None]:
                async with cache_sem:
                    cached = await cache_obj.get(
                        provider_kind,
                        pdf_bytes,
                        page_no=pno,
                        model_ver=cache_ver,
                        content_sha256=pdf_sha256,
                    )
                    return pno, cached

            fetched = await asyncio.gather(*(_get_one(pno) for pno in pages))
            pending: list[int] = []
            for pno, cached in fetched:
                if cached is not None:
                    results_by_page[pno] = cached
                else:
                    pending.append(pno)
            return pending

        async def _batch_cache_put(
            provider_kind: VisionProviderKind,
            batch_results: Sequence[VisionPageResult],
            *,
            cache_ver: str,
            pdf_sha256: str | None,
        ) -> None:
            if not (use_cache and self.cache is not None and batch_results):
                return
            cache_sem = asyncio.Semaphore(_VISION_CACHE_CONCURRENCY)
            cache_obj = self.cache

            async def _put_one(res: VisionPageResult) -> None:
                async with cache_sem:
                    await cache_obj.put(
                        provider_kind,
                        pdf_bytes,
                        res,
                        page_no=res.page_no,
                        model_ver=cache_ver,
                        content_sha256=pdf_sha256,
                    )

            await asyncio.gather(*(_put_one(res) for res in batch_results))

        async def _rasterize_pages(pages: Sequence[int]) -> dict[int, bytes]:
            uncached = [pno for pno in pages if pno not in rasterized_pages]
            if uncached:
                try:
                    batch_rendered = await asyncio.to_thread(_rasterize_pdf_pages_single_doc, pdf_bytes, uncached)
                    rasterized_pages.update(batch_rendered)
                except Exception as exc:  # noqa: BLE001
                    logger.debug(f"pypdfium2 单文档批量光栅化回退至逐页回调: err={exc}")
                still_missing = [pno for pno in uncached if pno not in rasterized_pages]
                if still_missing:
                    render_sem = asyncio.Semaphore(_VISION_PAGE_FALLBACK_CONCURRENCY)

                    async def _render_one(pno: int) -> tuple[int, bytes]:
                        async with render_sem:
                            rendered = await asyncio.to_thread(render_page_fn, pdf_bytes, pno)
                            return pno, (rendered or pdf_bytes)

                    rendered_pairs = await asyncio.gather(*(_render_one(pno) for pno in still_missing))
                    rasterized_pages.update(dict(rendered_pairs))
            return {pno: rasterized_pages[pno] for pno in pages}

        # 当主算子是 PaddleOCRProvider 且支持 parse_pdf_batch，直接走 <=8 页子 PDF 批接口
        if isinstance(primary, PaddleOCRProvider):
            governor = self.qos_governor
            compartment = provider_compartment(primary.kind)
            if governor is not None:
                governor = governor.for_compartment(compartment)
            can_call_primary = governor is None or governor.circuit_breaker.get_state(compartment) != CircuitState.OPEN
            if can_call_primary:
                cache_ver = self._provider_cache_model_ver(primary, model_ver)
                pdf_sha256 = normalized_sha256 or (compute_image_sha256(pdf_bytes) if use_cache and self.cache is not None else None)
                pending_pages = await _batch_cache_get(
                    primary.kind,
                    ordered_pages,
                    cache_ver=cache_ver,
                    pdf_sha256=pdf_sha256,
                )

                if pending_pages:
                    lease_token: LeaseToken | None = None
                    if governor is not None:
                        lease_token = await governor.acquire_for_request(compartment, effective_priority, WEIGHT_TEXT_UNIT)
                    async with governor.active_request(lease_token) if governor is not None and lease_token is not None else nullcontext():
                        started = time.perf_counter()
                        try:
                            batch_results = await primary.parse_pdf_batch(
                                pdf_bytes,
                                page_nos=pending_pages,
                                slice_fn=slice_fn,
                                red_seal_pages=red_seal_pages,
                                deskew_pages=deskew_pages,
                                bypass_qos=governor is not None,
                            )
                            if governor is not None:
                                await governor.record_success_async(compartment, rtt_seconds=max(0.0, time.perf_counter() - started))
                            for res in batch_results:
                                results_by_page[res.page_no] = res
                            await _batch_cache_put(
                                primary.kind,
                                batch_results,
                                cache_ver=cache_ver,
                                pdf_sha256=pdf_sha256,
                            )
                        except (QoSDeferred, QoSWeightError):
                            raise
                        except _RECOVERABLE_PROVIDER_ERRORS as exc:
                            if governor is not None:
                                raw_status = getattr(exc, "status_code", None)
                                await governor.record_failure_async(
                                    compartment,
                                    status_code=int(raw_status) if isinstance(raw_status, int) else None,
                                )
                                if raw_status in (429, 503):
                                    raise await governor.bulk_deferral() or QoSDeferred("upstream_throttle") from exc
                            # 若无备用算子，直接上抛错误触发重试（杜绝静默吞掉页数不匹配等错误）
                            if len(chain) == 1:
                                raise CustomException(
                                    status_code=502,
                                    detail=f"PaddleOCR /layout-parsing 批量解析失败: {exc}",
                                    custom_code=50201,
                                ) from exc
                            logger.warning(f"PaddleOCR 批解析失败，降级逐页回退链: pages={pending_pages}, err={exc}")
        elif isinstance(primary, MinerUProvider):
            governor = self.qos_governor
            compartment = provider_compartment(primary.kind)
            if governor is not None:
                governor = governor.for_compartment(compartment)
            can_call_primary = governor is None or governor.circuit_breaker.get_state(compartment) != CircuitState.OPEN
            if can_call_primary:
                cache_ver = self._provider_cache_model_ver(primary, model_ver)
                pdf_sha256 = normalized_sha256 or (compute_image_sha256(pdf_bytes) if use_cache and self.cache is not None else None)
                pending_pages = await _batch_cache_get(
                    primary.kind,
                    ordered_pages,
                    cache_ver=cache_ver,
                    pdf_sha256=pdf_sha256,
                )

                if pending_pages:
                    page_imgs_map = await _rasterize_pages(pending_pages)
                    page_images = [(pno, page_imgs_map[pno]) for pno in pending_pages]
                    lease_token_mineru: LeaseToken | None = None
                    if governor is not None:
                        lease_token_mineru = await governor.acquire_for_request(compartment, effective_priority, WEIGHT_TEXT_UNIT)
                    async with governor.active_request(lease_token_mineru) if governor is not None and lease_token_mineru is not None else nullcontext():
                        started = time.perf_counter()
                        try:
                            batch_results = await primary.parse_pages_batch(page_images)
                            if governor is not None:
                                await governor.record_success_async(compartment, rtt_seconds=max(0.0, time.perf_counter() - started))
                            for res in batch_results:
                                results_by_page[res.page_no] = res
                            await _batch_cache_put(
                                primary.kind,
                                batch_results,
                                cache_ver=cache_ver,
                                pdf_sha256=pdf_sha256,
                            )
                        except (QoSDeferred, QoSWeightError):
                            raise
                        except _RECOVERABLE_PROVIDER_ERRORS as exc:
                            if governor is not None:
                                raw_status = getattr(exc, "status_code", None)
                                await governor.record_failure_async(
                                    compartment,
                                    status_code=int(raw_status) if isinstance(raw_status, int) else None,
                                )
                                if raw_status in (429, 503):
                                    raise await governor.bulk_deferral() or QoSDeferred("upstream_throttle") from exc
                            if len(chain) == 1:
                                raise CustomException(
                                    status_code=502,
                                    detail=f"MinerU 批量解析失败: {exc}",
                                    custom_code=50201,
                                ) from exc
                            logger.warning(f"MinerU 批解析失败，降级逐页回退链: pages={pending_pages}, err={exc}")

        # 对尚未产出的页码有界并发光栅化并走标准降级链，保持确定性页序
        missing_pages = [pno for pno in ordered_pages if pno not in results_by_page]
        if missing_pages:
            fallback_sem = asyncio.Semaphore(_VISION_PAGE_FALLBACK_CONCURRENCY)

            async def _resolve_missing_page(pno: int) -> tuple[int, VisionPageResult]:
                async with fallback_sem:
                    img_bytes = rasterized_pages.get(pno)
                    if img_bytes is None:
                        img_bytes = (await asyncio.to_thread(render_page_fn, pdf_bytes, pno)) or pdf_bytes
                    mime = "image/png" if img_bytes.startswith(b"\x89PNG") else "application/pdf"
                    page_has_seal = bool(red_seal_pages and pno in red_seal_pages)
                    page_needs_deskew = bool(deskew_pages and pno in deskew_pages)
                    res = await self.parse_page_with_fallback(
                        img_bytes,
                        page_no=pno,
                        mime_type=mime,
                        prefer_layout=prefer_layout,
                        use_cache=use_cache,
                        model_ver=model_ver,
                        priority=effective_priority,
                        fade_red_seal=page_has_seal,
                        has_red_seal=page_has_seal,
                        needs_deskew=page_needs_deskew,
                    )
                    return pno, res

            fallback_results = await asyncio.gather(*(_resolve_missing_page(pno) for pno in missing_pages))
            results_by_page.update(dict(fallback_results))

        return {pno: results_by_page[pno] for pno in ordered_pages if pno in results_by_page}

    async def parse_element_with_fallback(
        self,
        image_bytes: bytes,
        *,
        tenant_id: str = "",
        kb_id: str = "",
        page_no: int = 1,
        mime_type: str = "image/png",
        tier: str = "vlm_diagram",
        preferred_provider: str | None = None,
        prompt: str | None = None,
        max_tokens: int | None = None,
        use_cache: bool = True,
        model_ver: str = "",
        priority: QoSPriority | str | None = None,
        batch_backpressure: bool = False,
    ) -> VisionPageResult:
        """按元素级算力路由与跨页 SHA-256 缓存解析裁切后的内嵌图表/手写体/公式。"""
        if not self.is_available():
            raise CustomException(
                status_code=422,
                detail="ERR_NO_VISION_PROVIDER: 未注册任何可用视觉解析提供方",
                custom_code=42201,
            )

        effective_priority = (
            self.default_qos_priority if priority is None else (priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower()))
        )
        chain = self._resolve_element_chain(preferred_provider)
        context_key = json.dumps([tenant_id, kb_id, tier, prompt, max_tokens, mime_type], ensure_ascii=False)
        best_result: VisionPageResult | None = None
        best_model_ver = ""
        last_error: Exception | None = None
        had_failure = False

        for index, provider in enumerate(chain):
            has_next = index < len(chain) - 1
            provider_version = self._provider_cache_model_ver(provider, model_ver)
            cache_model_ver = hashlib.sha256(f"{provider_version}:{context_key}".encode()).hexdigest()

            if use_cache and self.cache is not None:
                cached_result = await self.cache.get_element(
                    provider.kind,
                    image_bytes,
                    tier=tier,
                    model_ver=cache_model_ver,
                    page_no=page_no,
                )
                if cached_result is not None:
                    return cached_result

            element_weight = WEIGHT_VLM_ELEMENT if provider.kind == VisionProviderKind.QWEN_VLM else WEIGHT_TEXT_UNIT
            try:
                result = await self._invoke_provider(
                    provider,
                    image_bytes,
                    page_no=page_no,
                    mime_type=mime_type,
                    prefer_layout=(tier == "layout_formula"),
                    priority=effective_priority,
                    prompt=prompt,
                    max_tokens=max_tokens,
                    element_tier=tier,
                    weight_override=element_weight,
                    batch_backpressure=batch_backpressure,
                )
            except (QoSDeferred, QoSWeightError):
                raise
            except _RECOVERABLE_PROVIDER_ERRORS as exc:
                had_failure = True
                last_error = exc
                logger.warning(f"元素级视觉提供方调用失败，尝试降级链下一节点: provider={provider.kind.value}, tier={tier}, error={exc}")
                continue

            if has_next and not result.has_content():
                if best_result is None or result.confidence > best_result.confidence:
                    best_result = result
                    best_model_ver = cache_model_ver
                continue

            final_result = result.model_copy(update={"degraded": True}) if had_failure and not result.degraded else result
            if use_cache and self.cache is not None:
                await self.cache.put_element(
                    provider.kind,
                    image_bytes,
                    final_result,
                    tier=tier,
                    model_ver=cache_model_ver,
                )
            return final_result

        if best_result is not None:
            final_best = best_result.model_copy(update={"degraded": True}) if had_failure and not best_result.degraded else best_result
            if use_cache and self.cache is not None:
                await self.cache.put_element(
                    final_best.provider_kind,
                    image_bytes,
                    final_best,
                    tier=tier,
                    model_ver=best_model_ver,
                )
            return final_best

        raise CustomException(
            status_code=502,
            detail=f"元素级视觉解析全部提供方均失败: {last_error}",
            custom_code=50201,
        ) from last_error

    async def recognize_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int = 1,
        mime_type: str = "image/png",
        prefer_layout: bool = False,
        use_cache: bool = True,
        model_ver: str = "",
        priority: QoSPriority | str | None = None,
        fade_red_seal: bool = False,
        has_red_seal: bool = False,
        needs_deskew: bool = False,
    ) -> VisionPageResult:
        """按四态路由与页面缓存识别单页图像（``parse_page_with_fallback`` 的语义入口）。"""
        return await self.parse_page_with_fallback(
            image_bytes,
            page_no=page_no,
            mime_type=mime_type,
            prefer_layout=prefer_layout,
            use_cache=use_cache,
            model_ver=model_ver,
            priority=priority,
            fade_red_seal=fade_red_seal,
            has_red_seal=has_red_seal,
            needs_deskew=needs_deskew,
        )

    async def parse_page_with_fallback(
        self,
        image_bytes: bytes,
        *,
        page_no: int = 1,
        mime_type: str = "image/png",
        prefer_layout: bool = False,
        use_cache: bool = True,
        model_ver: str = "",
        priority: QoSPriority | str | None = None,
        fade_red_seal: bool = False,
        has_red_seal: bool = False,
        needs_deskew: bool = False,
    ) -> VisionPageResult:
        """按四态路由链与独立分舱 QoS 依次解析单页图像，支持缓存命中与低置信度/异常降级回退。"""
        if not self.is_available():
            raise CustomException(
                status_code=422,
                detail="ERR_NO_VISION_PROVIDER: 未注册任何可用视觉解析提供方",
                custom_code=42201,
            )

        effective_priority = (
            self.default_qos_priority if priority is None else (priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower()))
        )
        chain = self._resolve_chain(prefer_layout=prefer_layout)
        best_result: VisionPageResult | None = None
        best_model_ver = ""
        last_error: Exception | None = None
        had_failure = False

        for index, provider in enumerate(chain):
            has_next = index < len(chain) - 1
            cache_model_ver = self._provider_cache_model_ver(provider, model_ver)

            if use_cache and self.cache is not None:
                cached_result = await self.cache.get(
                    provider.kind,
                    image_bytes,
                    page_no=page_no,
                    model_ver=cache_model_ver,
                )
                if cached_result is not None:
                    return cached_result

            try:
                result = await self._invoke_provider(
                    provider,
                    image_bytes,
                    page_no=page_no,
                    mime_type=mime_type,
                    prefer_layout=prefer_layout,
                    priority=effective_priority,
                    fade_red_seal=fade_red_seal and provider.kind == VisionProviderKind.PADDLEOCR,
                    has_red_seal=has_red_seal and provider.kind == VisionProviderKind.PADDLEOCR,
                    needs_deskew=needs_deskew and provider.kind == VisionProviderKind.PADDLEOCR,
                )
            except (QoSDeferred, QoSWeightError):
                raise
            except _RECOVERABLE_PROVIDER_ERRORS as exc:
                had_failure = True
                last_error = exc
                logger.warning(f"视觉提供方调用失败，准备尝试降级链下一节点: provider={provider.kind.value}, page_no={page_no}, error={exc}")
                continue

            needs_fallback = has_next and (not result.has_content() or result.confidence < self.low_confidence_threshold)
            if needs_fallback:
                if best_result is None or result.confidence > best_result.confidence:
                    best_result = result
                    best_model_ver = cache_model_ver
                logger.info(
                    f"视觉提供方结果置信度偏低或为空，尝试降级增强: provider={provider.kind.value}, confidence={result.confidence}, page_no={page_no}",
                )
                continue

            final_result = result.model_copy(update={"degraded": True}) if had_failure and not result.degraded else result
            if use_cache and self.cache is not None:
                await self.cache.put(
                    provider.kind,
                    image_bytes,
                    final_result,
                    page_no=page_no,
                    model_ver=cache_model_ver,
                )
            return final_result

        if best_result is not None:
            final_best = best_result.model_copy(update={"degraded": True}) if had_failure and not best_result.degraded else best_result
            if use_cache and self.cache is not None:
                await self.cache.put(
                    final_best.provider_kind,
                    image_bytes,
                    final_best,
                    page_no=page_no,
                    model_ver=best_model_ver,
                )
            return final_best

        raise CustomException(
            status_code=502,
            detail=f"所有视觉解析提供方均调用失败: {last_error}",
            custom_code=50201,
        ) from last_error


__all__ = [
    "DEFAULT_LOW_CONFIDENCE_THRESHOLD",
    "DEFAULT_NGRAM_MAX_REPEATS",
    "DEFAULT_NGRAM_SIZE",
    "DEFAULT_QWEN_MAX_TOKENS",
    "DEFAULT_QWEN_REPETITION_PENALTY",
    "DEFAULT_QWEN_TEMPERATURE",
    "MAX_PADDLEOCR_BATCH_PAGES",
    "MinerUProvider",
    "PaddleOCRProvider",
    "PdfRenderPageFn",
    "PdfSliceFn",
    "QwenVlmFallbackProvider",
    "VisionBlock",
    "VisionBlockKind",
    "VisionPageCache",
    "VisionPageResult",
    "VisionProvider",
    "VisionProviderError",
    "VisionProviderRegistry",
    "VisionProviderUnavailableError",
    "VisionRoutingState",
    "VisionTransport",
    "build_vision_cache_key",
    "build_vision_element_cache_key",
    "compute_image_sha256",
    "detect_and_trim_ngram_loop",
    "escape_markdown_table_cell",
    "provider_compartment",
    "render_vision_table_markdown",
]
