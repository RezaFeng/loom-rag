# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:10:00
# @Author  : yangyuexiong
# @File    : vision_spi.py
"""可插拔内网视觉解析提供方 SPI、四态路由器、Qwen 重复循环熔断器与 SHA-256 页面缓存。"""

import asyncio
import base64
import hashlib
import inspect
import json
import random
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

from loguru import logger
from pydantic import BaseModel, Field, ValidationError

from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, CircuitCompartment, CircuitState, QoSPriority, VisionProviderKind
from app.integrations.model_gateway import ModelGatewayClient, ModelGatewayError
from app.integrations.qos import WEIGHT_TEXT_UNIT, WEIGHT_VLM_ELEMENT, WEIGHT_VLM_PAGE, LeaseToken, QoSGovernor
from app.integrations.storage import RustFSClient

VisionTransport = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]

_MODEL_VER_SANITIZE_PATTERN = re.compile(r"[^a-zA-Z0-9._-]+")

DEFAULT_QWEN_TEMPERATURE = 0.0
DEFAULT_QWEN_REPETITION_PENALTY = 1.02
DEFAULT_QWEN_MAX_TOKENS = 2048
DEFAULT_NGRAM_SIZE = 6
DEFAULT_NGRAM_MAX_REPEATS = 3
DEFAULT_LOW_CONFIDENCE_THRESHOLD = 0.6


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


class VisionPageResult(BaseModel):
    """单页视觉解析输出契约。"""

    page_no: int = Field(
        ge=1,
        description="页码（从 1 开始）",
        examples=[1],
    )
    text: str = Field(
        default="",
        description="识别得到的页面正文文本",
        examples=["示例文档第一页正文"],
    )
    tables: list[dict[str, Any]] = Field(
        default_factory=list,
        description="识别得到的结构化表格列表",
        examples=[[]],
    )
    bbox_precision: BBoxPrecision = Field(
        default=BBoxPrecision.PAGE_ANCHOR,
        description="边界框定位精度等级",
        examples=[BBoxPrecision.PAGE_ANCHOR],
    )
    confidence: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="页面视觉解析置信度（0~1）",
        examples=[0.95],
    )
    degraded: bool = Field(
        default=False,
        description="是否处于视觉降级或重复循环截断状态",
        examples=[False],
    )
    provider_kind: VisionProviderKind = Field(
        description="产出结果的视觉解析提供方类型",
        examples=[VisionProviderKind.PADDLEOCR],
    )
    cached: bool = Field(
        default=False,
        description="是否命中 SHA-256 页面缓存",
        examples=[False],
    )

    def to_markdown(self) -> str:
        """将页面正文与结构化表格渲染为完整 Markdown，保留表格标题并转义单元格管道符。"""
        parts: list[str] = []
        cleaned_text = self.text.strip()
        if cleaned_text:
            parts.append(cleaned_text)
        for table in self.tables:
            rendered = render_vision_table_markdown(table)
            if rendered:
                parts.append(rendered)
        return "\n\n".join(parts)


def escape_markdown_table_cell(value: Any) -> str:
    r"""对 Markdown 表格单元格文本执行换行折叠与管道符转义（``|`` -> ``\|``）。"""
    text = "" if value is None else str(value)
    collapsed = text.replace("\r\n", " ").replace("\r", " ").replace("\n", " ").strip()
    return collapsed.replace("|", r"\|")


def render_vision_table_markdown(table: dict[str, Any]) -> str:
    """将视觉解析产出的表格字典渲染为 Markdown，保留 ``title`` 并转义单元格中的 ``|``。

    Args:
        table: 包含可选 ``title``、``headers`` 及 ``rows`` 字段的视觉表格字典。

    Returns:
        渲染后的 Markdown 字符串；若无标题且无有效行则返回空字符串。
    """
    if not isinstance(table, dict):
        return ""

    raw_title = table.get("title")
    title = str(raw_title).strip() if isinstance(raw_title, str) else ""

    all_rows: list[list[str]] = []
    raw_headers = table.get("headers")
    if isinstance(raw_headers, list) and raw_headers:
        all_rows.append([escape_markdown_table_cell(cell) for cell in raw_headers])

    raw_rows = table.get("rows")
    if isinstance(raw_rows, list):
        all_rows.extend([escape_markdown_table_cell(cell) for cell in row] for row in raw_rows if isinstance(row, (list, tuple)))

    lines: list[str] = []
    if title:
        lines.append(f"### {title}")

    if all_rows:
        col_count = max(len(row) for row in all_rows)
        if col_count > 0:
            padded_rows = [row + [""] * (col_count - len(row)) for row in all_rows]
            header_row = padded_rows[0]
            lines.append("| " + " | ".join(header_row) + " |")
            lines.append("| " + " | ".join("---" for _ in range(col_count)) + " |")
            lines.extend("| " + " | ".join(data_row) + " |" for data_row in padded_rows[1:])

    return "\n".join(lines)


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
        """解析单页图像字节流并返回结构化页面结果。"""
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
    """检测并截断 VLM 失控的 N-gram 重复生成循环。

    同时支持按空白分词的英文短语与连续汉字字符窗口：当任一有效 N-gram 连续重复
    达到 ``max_repeats`` 次，或在局部紧邻窗口内出现次数超过 ``max_repeats`` 次时，
    在第二次重复起始处截断文本并返回 ``(trimmed_text, True)``。

    Args:
        text: 待检测的 VLM 输出文本。
        n: N-gram 窗口大小，默认为 6。
        max_repeats: 允许的最大重复次数阈值，默认为 3。

    Returns:
        二元组 ``(processed_text, loop_detected)``。

    Raises:
        ValueError: 当 ``n < 1`` 或 ``max_repeats < 1`` 时抛出。
    """
    if n < 1:
        raise ValueError("n 必须大于等于 1")
    if max_repeats < 1:
        raise ValueError("max_repeats 必须大于等于 1")
    if not text:
        return ("", False)

    # 1. 英文/空白分词级 N-gram 重复检测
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

            # 判定连续重复或紧邻窗口内超限重复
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

    # 2. 字符级 N-gram 重复检测（覆盖无空格中文与连续重复片段）
    if len(text) < n * 2:
        return (text, False)

    char_window = max(200, n * 32)
    char_occurrences: dict[str, list[int]] = {}
    for pos in range(len(text) - n + 1):
        char_gram = text[pos : pos + n]
        if not _has_meaningful_chars(char_gram):
            continue
        occ = char_occurrences.setdefault(char_gram, [])
        # 跳过重叠匹配，仅记录非重叠的新起始位置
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


def _coerce_bbox_precision(raw_value: Any, default: BBoxPrecision) -> BBoxPrecision:
    """将外部响应中的精度字段规范化为 BBoxPrecision 枚举值。"""
    if isinstance(raw_value, BBoxPrecision):
        return raw_value
    if isinstance(raw_value, str):
        cleaned = raw_value.strip()
        for member in BBoxPrecision:
            if cleaned in {member.value, member.name}:
                return member
    return default


def _coerce_confidence(raw_value: Any, default: float = 0.0) -> float:
    """将响应中的置信度值约束至 [0.0, 1.0] 合法区间。"""
    try:
        numeric = float(raw_value)
    except (TypeError, ValueError):
        return default
    return max(0.0, min(1.0, numeric))


def _coerce_tables(raw_tables: Any) -> list[dict[str, Any]]:
    """将响应中的表格列表安全规范化为字典列表。"""
    if not isinstance(raw_tables, list):
        return []
    return [dict(item) for item in raw_tables if isinstance(item, dict)]


def _extract_response_text(response: dict[str, Any]) -> str:
    """从标准响应或 OpenAI 兼容 choices 结构中提取页面文本。"""
    direct_text = response.get("text")
    if isinstance(direct_text, str):
        return direct_text
    markdown_text = response.get("markdown")
    if isinstance(markdown_text, str):
        return markdown_text
    choices = response.get("choices")
    if isinstance(choices, list) and choices:
        first_choice = choices[0]
        if isinstance(first_choice, dict):
            message = first_choice.get("message")
            if isinstance(message, dict) and isinstance(message.get("content"), str):
                return message["content"]
            choice_text = first_choice.get("text")
            if isinstance(choice_text, str):
                return choice_text
    return ""


class _BaseVisionProvider:
    """封装通用传输调度与响应解析逻辑的视觉提供方基类（兼容自定义视觉网关与 OpenAI Chat Completions 协议）。"""

    kind: VisionProviderKind
    default_bbox_precision: BBoxPrecision = BBoxPrecision.PAGE_ANCHOR
    default_endpoint_path: str = "/v1/vision/parse"
    default_model_name: str = ""
    default_chat_prompt: str = "请精准识别图片中的全部文字与表格内容，按原始顺序输出，禁止编造。"

    def __init__(
        self,
        *,
        gateway: ModelGatewayClient | None = None,
        endpoint_path: str | None = None,
        timeout_seconds: float | None = None,
        transport: VisionTransport | None = None,
        model_ver: str = "",
        model_name: str = "",
        use_openai_chat: bool = False,
        temperature: float = DEFAULT_QWEN_TEMPERATURE,
        repetition_penalty: float | None = None,
        max_tokens: int = DEFAULT_QWEN_MAX_TOKENS,
    ) -> None:
        """初始化视觉提供方的模型网关、接口路径、协议形态、超时预算、模型版本与可注入传输适配器。"""
        self.gateway = gateway
        self.endpoint_path = endpoint_path or ("/v1/chat/completions" if use_openai_chat else self.default_endpoint_path)
        self.timeout_seconds = timeout_seconds
        self._transport = transport
        self.model_name = str(model_name or self.default_model_name).strip()
        self.model_ver = str(model_ver or self.model_name or "").strip()
        self.use_openai_chat = bool(use_openai_chat or self.endpoint_path.rstrip("/").endswith("/chat/completions"))
        self.temperature = float(temperature)
        self.repetition_penalty = float(repetition_penalty) if repetition_penalty is not None else None
        self.max_tokens = max(1, int(max_tokens))

    def _build_payload(
        self,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str,
        prefer_layout: bool = False,
        prompt: str | None = None,
        max_tokens: int | None = None,
    ) -> dict[str, Any]:
        """构造发送至视觉后端的 JSON 请求载荷（支持自定义协议与 GPUStack/OpenAI 多模态协议）。"""
        b64_data = base64.b64encode(image_bytes).decode("ascii")
        if self.use_openai_chat:
            effective_prompt = (prompt or self.default_chat_prompt).strip()
            effective_mime = mime_type if mime_type and mime_type.startswith("image/") else "image/png"
            chat_payload: dict[str, Any] = {
                "model": self.model_name or self.default_model_name or self.kind.value,
                "temperature": self.temperature,
                "max_tokens": max(1, int(max_tokens if max_tokens is not None else self.max_tokens)),
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "image_url",
                                "image_url": {
                                    "url": f"data:{effective_mime};base64,{b64_data}",
                                },
                            },
                            {
                                "type": "text",
                                "text": effective_prompt,
                            },
                        ],
                    },
                ],
            }
            if self.repetition_penalty is not None:
                chat_payload["repetition_penalty"] = self.repetition_penalty
            return chat_payload

        payload: dict[str, Any] = {
            "provider": self.kind.value,
            "page_no": page_no,
            "mime_type": mime_type,
            "image_base64": b64_data,
            "image_sha256": compute_image_sha256(image_bytes),
            "prefer_layout": bool(prefer_layout),
        }
        if self.model_ver:
            payload["model_ver"] = self.model_ver
        if prompt:
            payload["prompt"] = prompt
        if max_tokens is not None:
            payload["max_tokens"] = max(1, int(max_tokens))
        return payload

    async def _invoke(self, payload: dict[str, Any], *, bypass_qos: bool = False) -> dict[str, Any]:
        """优先调用可注入本地传输函数，否则经 ModelGatewayClient 发送异步 HTTP 请求。"""
        if self._transport is not None:
            raw_resp = self._transport(payload)
            if inspect.isawaitable(raw_resp):
                resolved = await raw_resp
            else:
                resolved = raw_resp
            if not isinstance(resolved, dict):
                raise VisionProviderError(f"视觉提供方 {self.kind.value} 返回响应必须为字典对象")
            return resolved

        if self.gateway is None or not self.gateway.base_url:
            raise VisionProviderUnavailableError(
                f"视觉提供方 {self.kind.value} 未配置可用模型网关地址或本地传输适配器",
            )

        return await self.gateway.post_json(
            path=self.endpoint_path,
            payload=payload,
            timeout_seconds=self.timeout_seconds,
            compartment=CircuitCompartment.VISION,
            bypass_qos=bypass_qos,
        )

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
        """解析单页或单元素图像并返回结构化结果。"""
        if page_no < 1:
            raise ValueError("page_no 必须大于等于 1")
        if not image_bytes:
            raise ValueError("image_bytes 不能为空")

        payload = self._build_payload(
            image_bytes,
            page_no=page_no,
            mime_type=mime_type,
            prefer_layout=prefer_layout,
            prompt=prompt,
            max_tokens=max_tokens,
        )
        response = await self._invoke(payload, bypass_qos=bypass_qos)
        text = _extract_response_text(response)
        tables = _coerce_tables(response.get("tables"))
        bbox_precision = _coerce_bbox_precision(
            response.get("bbox_precision"),
            self.default_bbox_precision,
        )
        if bbox_precision == BBoxPrecision.PAGE_ANCHOR and tables:
            tables = [{k: v for k, v in tbl.items() if k not in {"cell_bboxes", "cell_boxes", "bboxes"}} for tbl in tables]
        confidence = _coerce_confidence(
            response.get("confidence"),
            default=0.9 if text.strip() else 0.0,
        )
        degraded = bool(response.get("degraded", False))
        return VisionPageResult(
            page_no=page_no,
            text=text,
            tables=tables,
            bbox_precision=bbox_precision,
            confidence=confidence,
            degraded=degraded,
            provider_kind=self.kind,
            cached=False,
        )


class PaddleOCRProvider(_BaseVisionProvider):
    """PaddleOCR 内网高速版面与文字识别提供方（支持 PaddleOCR-VL OpenAI 多模态接口）。"""

    kind = VisionProviderKind.PADDLEOCR
    default_bbox_precision = BBoxPrecision.EXACT_ELEMENT
    default_endpoint_path = "/v1/vision/paddleocr"
    default_model_name = "paddleocr-vl-1.8"
    default_chat_prompt = "OCR:"


class MinerUProvider(_BaseVisionProvider):
    """MinerU 内网复杂版面、公式与跨页表格解析提供方。"""

    kind = VisionProviderKind.MINERU
    default_bbox_precision = BBoxPrecision.REGION_BAND
    default_endpoint_path = "/v1/vision/mineru"
    default_model_name = "mineru2.5-pro-2605-1.2b"
    default_chat_prompt = "请按版面顺序完整解析图中的公式、表格与正文，以 Markdown 输出。"


class QwenVlmFallbackProvider(_BaseVisionProvider):
    """Qwen 视觉大模型提供方，内置确定性采样参数与 N-gram 重复循环熔断器。"""

    kind = VisionProviderKind.QWEN_VLM
    default_bbox_precision = BBoxPrecision.PAGE_ANCHOR
    default_endpoint_path = "/v1/vision/qwen-vlm"
    default_model_name = "qwen-vl"
    default_chat_prompt = (
        "你是企业工程文档多模态解析专家。请严格依据图片内容输出简洁准确的中文解析，"
        "包含图中的关键标注文字、结构/流程/数据含义；若含表格请输出 Markdown 表格，禁止臆测编造。"
    )

    def __init__(
        self,
        *,
        gateway: ModelGatewayClient | None = None,
        endpoint_path: str | None = None,
        timeout_seconds: float | None = None,
        transport: VisionTransport | None = None,
        model_ver: str = "",
        model_name: str = "qwen-vl",
        use_openai_chat: bool = False,
        temperature: float = DEFAULT_QWEN_TEMPERATURE,
        repetition_penalty: float = DEFAULT_QWEN_REPETITION_PENALTY,
        max_tokens: int = DEFAULT_QWEN_MAX_TOKENS,
        ngram_size: int = DEFAULT_NGRAM_SIZE,
        max_ngram_repeats: int = DEFAULT_NGRAM_MAX_REPEATS,
    ) -> None:
        """初始化 Qwen VLM 提供方，默认锁定 temperature=0.0 与 repetition_penalty=1.02。"""
        super().__init__(
            gateway=gateway,
            endpoint_path=endpoint_path,
            timeout_seconds=timeout_seconds,
            transport=transport,
            model_ver=model_ver,
            model_name=model_name,
            use_openai_chat=use_openai_chat,
            temperature=temperature,
            repetition_penalty=repetition_penalty,
            max_tokens=max_tokens,
        )
        self.ngram_size = max(1, int(ngram_size))
        self.max_ngram_repeats = max(1, int(max_ngram_repeats))

    def _build_payload(
        self,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str,
        prefer_layout: bool = False,
        prompt: str | None = None,
        max_tokens: int | None = None,
    ) -> dict[str, Any]:
        """构造包含防重复循环采样参数的 VLM 请求载荷。"""
        base_payload = super()._build_payload(
            image_bytes,
            page_no=page_no,
            mime_type=mime_type,
            prefer_layout=prefer_layout,
            prompt=prompt,
            max_tokens=max_tokens,
        )
        if not self.use_openai_chat:
            base_payload.update(
                {
                    "model": self.model_name,
                    "temperature": self.temperature,
                    "repetition_penalty": self.repetition_penalty,
                    "max_tokens": max(1, int(max_tokens if max_tokens is not None else self.max_tokens)),
                },
            )
        return base_payload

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
        """执行 VLM 页面/元素解析并应用 N-gram 重复循环熔断与精度降级保护。"""
        raw_result = await super().parse_page(
            image_bytes,
            page_no=page_no,
            mime_type=mime_type,
            prefer_layout=prefer_layout,
            prompt=prompt,
            max_tokens=max_tokens,
            bypass_qos=bypass_qos,
        )
        # 防幻觉铁笼：多模态大模型兜底绝不允许伪造单元格级 EXACT_ELEMENT 坐标
        if raw_result.bbox_precision == BBoxPrecision.EXACT_ELEMENT:
            sanitized_tables = [{k: v for k, v in tbl.items() if k not in {"cell_bboxes", "cell_boxes", "bboxes"}} for tbl in raw_result.tables]
            raw_result = raw_result.model_copy(
                update={
                    "bbox_precision": BBoxPrecision.PAGE_ANCHOR,
                    "tables": sanitized_tables,
                },
            )
        trimmed_text, loop_detected = detect_and_trim_ngram_loop(
            raw_result.text,
            n=self.ngram_size,
            max_repeats=self.max_ngram_repeats,
        )
        if loop_detected:
            logger.warning(
                f"Qwen VLM 触发 N-gram 重复循环熔断: page_no={page_no}, raw_len={len(raw_result.text)}, trimmed_len={len(trimmed_text)}",
            )
            return raw_result.model_copy(
                update={
                    "text": trimmed_text,
                    "degraded": True,
                    "bbox_precision": BBoxPrecision.PAGE_ANCHOR,
                },
            )
        return raw_result


class VisionPageCache:
    """基于 RustFS 的单页视觉解析 ``(provider_kind, model_ver, sha256, page_no)`` 持久化缓存。"""

    def __init__(
        self,
        storage: RustFSClient,
        bucket: str | None = None,
    ) -> None:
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
    ) -> VisionPageResult | None:
        """按 ``(provider_kind, model_ver, sha256, page_no)`` 查询缓存，命中时返回 ``cached=True`` 的页面结果。"""
        digest = compute_image_sha256(image_bytes)
        cache_key = build_vision_cache_key(
            provider_kind,
            digest,
            page_no=page_no,
            model_ver=model_ver,
        )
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
            logger.warning(f"视觉页面缓存反序列化失败（忽略损坏条目）: key={cache_key}, error={exc}")
            return None

        return parsed.model_copy(
            update={
                "page_no": page_no,
                "cached": True,
            },
        )

    async def put(
        self,
        provider_kind: VisionProviderKind,
        image_bytes: bytes,
        result: VisionPageResult,
        *,
        page_no: int | None = None,
        model_ver: str = "",
    ) -> str:
        """将视觉单页解析结果写入 ``vision_cache/{provider_kind}/{model_ver}/{sha256}_p{page_no}.json``。"""
        digest = compute_image_sha256(image_bytes)
        resolved_page_no = result.page_no if page_no is None else int(page_no)
        cache_key = build_vision_cache_key(
            provider_kind,
            digest,
            page_no=resolved_page_no,
            model_ver=model_ver,
        )
        payload = result.model_copy(
            update={
                "page_no": resolved_page_no,
                "cached": False,
            },
        ).model_dump_json()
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
        cache_key = build_vision_element_cache_key(
            provider_kind,
            digest,
            tier=tier,
            model_ver=model_ver,
        )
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
            logger.warning(f"元素级视觉缓存反序列化失败（忽略损坏条目）: key={cache_key}, error={exc}")
            return None

        return parsed.model_copy(
            update={
                "page_no": max(1, int(page_no)),
                "cached": True,
            },
        )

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
        cache_key = build_vision_element_cache_key(
            provider_kind,
            digest,
            tier=tier,
            model_ver=model_ver,
        )
        payload = result.model_copy(
            update={
                "page_no": 1,
                "cached": False,
            },
        ).model_dump_json()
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
    TimeoutError,
    OSError,
    RuntimeError,
    ValueError,
)


class VisionProviderRegistry:
    """视觉解析提供方注册中心，支持四态路由、QoS 治理、优先级降级与页面缓存。"""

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
        """初始化视觉提供方注册表、可选 QoS 治理器与可选页面缓存。"""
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
    ) -> "VisionProviderRegistry":
        """根据配置中的 ``KB_VISION_PROVIDERS`` 与 ``MODEL_*`` 组装视觉提供方注册中心。"""
        raw_names = getattr(settings, "KB_VISION_PROVIDERS", []) or []
        protocol = str(getattr(settings, "MODEL_VISION_PROTOCOL", "custom") or "custom").strip().lower()
        use_openai_chat = protocol in {"openai", "openai_chat", "gpustack"}
        paddle_model = str(getattr(settings, "MODEL_PADDLEOCR_NAME", "") or "").strip()
        mineru_model = str(getattr(settings, "MODEL_MINERU_NAME", "") or "").strip()
        vlm_model = str(
            getattr(settings, "MODEL_VISION_VLM_NAME", "") or getattr(settings, "MODEL_LLM_NAME", "") or "",
        ).strip()

        providers: list[VisionProvider] = []
        for raw_name in raw_names:
            normalized = str(raw_name).strip().lower()
            if normalized == VisionProviderKind.PADDLEOCR.value:
                providers.append(
                    PaddleOCRProvider(
                        gateway=gateway,
                        model_name=paddle_model or PaddleOCRProvider.default_model_name,
                        model_ver=paddle_model,
                        use_openai_chat=use_openai_chat,
                    ),
                )
            elif normalized == VisionProviderKind.MINERU.value:
                providers.append(
                    MinerUProvider(
                        gateway=gateway,
                        model_name=mineru_model or MinerUProvider.default_model_name,
                        model_ver=mineru_model,
                        use_openai_chat=use_openai_chat,
                    ),
                )
            elif normalized == VisionProviderKind.QWEN_VLM.value:
                providers.append(
                    QwenVlmFallbackProvider(
                        gateway=gateway,
                        model_name=vlm_model or QwenVlmFallbackProvider.default_model_name,
                        model_ver=vlm_model,
                        use_openai_chat=use_openai_chat,
                    ),
                )
        return cls(
            providers=providers,
            storage=storage,
            cache_bucket=getattr(settings, "RUSTFS_BUCKET_RAW", None),
            qos_governor=qos_governor,
        )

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
        """按路由优先级生成当前可用的提供方执行链。"""
        order = (
            (
                VisionProviderKind.MINERU,
                VisionProviderKind.PADDLEOCR,
                VisionProviderKind.QWEN_VLM,
            )
            if prefer_layout
            else (
                VisionProviderKind.PADDLEOCR,
                VisionProviderKind.MINERU,
                VisionProviderKind.QWEN_VLM,
            )
        )
        return [self._providers[kind] for kind in order if kind in self._providers]

    @staticmethod
    def _provider_cache_model_ver(provider: VisionProvider, explicit_model_ver: str) -> str:
        """解析缓存键使用的模型版本号，调用方显式指定优先于提供方实例属性。"""
        if explicit_model_ver.strip():
            return explicit_model_ver.strip()
        return str(getattr(provider, "model_ver", "") or "").strip()

    @staticmethod
    def _provider_qos_weight(provider: VisionProvider) -> int:
        """按视觉提供方类型计算 QoS 算力权重（VLM 占 3，OCR 占 1）。"""
        if provider.kind == VisionProviderKind.QWEN_VLM:
            return WEIGHT_VLM_PAGE
        return WEIGHT_TEXT_UNIT

    async def _acquire_qos_lease_with_backoff(
        self,
        *,
        provider: VisionProvider,
        priority: QoSPriority,
        weight: int,
        max_wait_seconds: float = 0.0,
    ) -> tuple[LeaseToken | None, int]:
        """获取视觉 QoS 租约：熔断器 OPEN 时立即拒绝，仅信号量瞬时满载时按退避等待。"""
        governor = self.qos_governor
        if governor is None:
            return (None, 0)

        started = time.perf_counter()
        deadline = started + max(0.0, float(max_wait_seconds))
        attempt = 0
        while True:
            if governor.circuit_breaker.get_state(CircuitCompartment.VISION) == CircuitState.OPEN:
                return (None, int((time.perf_counter() - started) * 1000))
            lease_token = await governor.acquire(
                compartment=CircuitCompartment.VISION,
                priority=priority,
                weight=weight,
            )
            if lease_token is not None:
                return (lease_token, int((time.perf_counter() - started) * 1000))
            now = time.perf_counter()
            if now >= deadline:
                return (None, int((now - started) * 1000))
            sleep_sec = min(0.15 * (1.6**attempt) + random.uniform(0.02, 0.08), max(0.02, deadline - now))  # noqa: S311
            attempt += 1
            await asyncio.sleep(sleep_sec)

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
        weight_override: int | None = None,
        max_lease_wait_seconds: float = 0.0,
    ) -> VisionPageResult:
        """在可选 QoS 租约与熔断保护下调用单个视觉解析提供方。"""
        governor = self.qos_governor
        lease_token: LeaseToken | None = None
        effective_weight = weight_override if weight_override is not None else self._provider_qos_weight(provider)
        if governor is not None:
            lease_token, _wait_ms = await self._acquire_qos_lease_with_backoff(
                provider=provider,
                priority=priority,
                weight=effective_weight,
                max_wait_seconds=max_lease_wait_seconds,
            )
            if lease_token is None:
                raise VisionProviderUnavailableError(
                    f"视觉提供方 {provider.kind.value} 被 QoS 治理拒绝或熔断: priority={priority.value}",
                )

        parse_kwargs: dict[str, Any] = {
            "page_no": page_no,
            "mime_type": mime_type,
        }
        try:
            sig = inspect.signature(provider.parse_page)
            has_var_kw = any(param.kind == inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values())
            if "prefer_layout" in sig.parameters or has_var_kw:
                parse_kwargs["prefer_layout"] = prefer_layout
            if prompt is not None and ("prompt" in sig.parameters or has_var_kw):
                parse_kwargs["prompt"] = prompt
            if max_tokens is not None and ("max_tokens" in sig.parameters or has_var_kw):
                parse_kwargs["max_tokens"] = max_tokens
            if governor is not None and ("bypass_qos" in sig.parameters or has_var_kw):
                parse_kwargs["bypass_qos"] = True
        except (TypeError, ValueError):
            pass

        started = time.perf_counter()
        try:
            result = await provider.parse_page(image_bytes, **parse_kwargs)
            if governor is not None:
                governor.record_success(
                    CircuitCompartment.VISION,
                    rtt_seconds=max(0.0, time.perf_counter() - started),
                )
            return result
        except Exception as exc:
            if governor is not None:
                raw_status = getattr(exc, "status_code", None)
                status_code = int(raw_status) if isinstance(raw_status, int) else None
                await governor.record_failure_async(
                    CircuitCompartment.VISION,
                    status_code=status_code,
                )
            raise
        finally:
            if governor is not None and lease_token is not None:
                await governor.release(lease_token)

    def _resolve_element_chain(self, preferred_provider: str | None) -> list[VisionProvider]:
        """按元素级算力分级偏好构造视觉提供方执行链。"""
        pref = str(preferred_provider or "").strip().lower()
        if pref == VisionProviderKind.QWEN_VLM.value:
            order = (
                VisionProviderKind.QWEN_VLM,
                VisionProviderKind.MINERU,
                VisionProviderKind.PADDLEOCR,
            )
        elif pref == VisionProviderKind.MINERU.value:
            order = (
                VisionProviderKind.MINERU,
                VisionProviderKind.QWEN_VLM,
                VisionProviderKind.PADDLEOCR,
            )
        else:
            order = (
                VisionProviderKind.PADDLEOCR,
                VisionProviderKind.QWEN_VLM,
                VisionProviderKind.MINERU,
            )
        return [self._providers[kind] for kind in order if kind in self._providers]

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
        max_lease_wait_seconds: float = 6.0,
    ) -> VisionPageResult:
        """按元素级算力路由与跨页 SHA-256 缓存解析内嵌图片/图表/公式，支持 QoS 权重与降级回退。"""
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
        context_key = json.dumps([tenant_id, kb_id, prompt, max_tokens, mime_type], ensure_ascii=False)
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
                    weight_override=element_weight,
                    max_lease_wait_seconds=max_lease_wait_seconds,
                )
            except _RECOVERABLE_PROVIDER_ERRORS as exc:
                had_failure = True
                last_error = exc
                logger.warning(
                    f"元素级视觉提供方调用失败，尝试降级链下一节点: provider={provider.kind.value}, tier={tier}, error={exc}",
                )
                continue

            needs_fallback = has_next and not result.text.strip() and not result.tables
            if needs_fallback:
                if best_result is None or result.confidence > best_result.confidence:
                    best_result = result
                    best_model_ver = cache_model_ver
                continue

            degraded_patch = {"degraded": True}
            final_result = result.model_copy(update=degraded_patch) if had_failure and not result.degraded else result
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
    ) -> VisionPageResult:
        """按四态路由与页面缓存识别单页图像（``parse_page_with_fallback`` 的便捷语义入口）。"""
        return await self.parse_page_with_fallback(
            image_bytes,
            page_no=page_no,
            mime_type=mime_type,
            prefer_layout=prefer_layout,
            use_cache=use_cache,
            model_ver=model_ver,
            priority=priority,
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
    ) -> VisionPageResult:
        """按四态路由链依次解析单页图像，支持 QoS 治理、缓存命中与低置信度/异常降级回退。

        Args:
            image_bytes: 单页图像原始字节流。
            page_no: 页码（从 1 开始）。
            mime_type: 图像 MIME 类型，默认 ``image/png``。
            prefer_layout: 是否优先路由至复杂版面解析器（MinerU）并透传至请求载荷。
            use_cache: 是否启用 ``(provider_kind, model_ver, sha256, page_no)`` 页面缓存读写。
            model_ver: 可选显式模型版本标识，用于区分不同版本缓存条目。
            priority: 可选 QoS 调度优先级（默认 ``self.default_qos_priority``）。

        Returns:
            最终采纳的 ``VisionPageResult``。

        Raises:
            CustomException: 当未配置视觉提供方（42201）或所有提供方均失败（50201）时抛出。
        """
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
                )
            except _RECOVERABLE_PROVIDER_ERRORS as exc:
                had_failure = True
                last_error = exc
                logger.warning(f"视觉提供方调用失败，准备尝试降级链下一节点: provider={provider.kind.value}, page_no={page_no}, error={exc}")
                continue

            needs_fallback = has_next and (not result.text.strip() or result.confidence < self.low_confidence_threshold)
            if needs_fallback:
                if best_result is None or result.confidence > best_result.confidence:
                    best_result = result
                    best_model_ver = cache_model_ver
                logger.info(
                    f"视觉提供方结果置信度偏低或为空，尝试降级增强: provider={provider.kind.value}, confidence={result.confidence}, page_no={page_no}",
                )
                continue

            degraded_patch = {
                "degraded": True,
            }
            final_result = result.model_copy(update=degraded_patch) if had_failure and not result.degraded else result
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
            degraded_patch = {
                "degraded": True,
            }
            final_best = best_result.model_copy(update=degraded_patch) if had_failure and not best_result.degraded else best_result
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
    "MinerUProvider",
    "PaddleOCRProvider",
    "QwenVlmFallbackProvider",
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
    "render_vision_table_markdown",
]
