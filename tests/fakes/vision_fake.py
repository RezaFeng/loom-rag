# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 16:00:00
# @Author  : yangyuexiong
# @File    : vision_fake.py
"""PR15 视觉算子测试替身：PaddleOCR /layout-parsing 响应构造器与 mineru-vl-utils 客户端替身。"""

from __future__ import annotations

import base64
import io
from collections.abc import Callable
from typing import Any

import pikepdf
from PIL import Image


def paddle_block(
    label: str,
    content: str,
    bbox: list[int] | None = None,
    *,
    order: int | None = None,
) -> dict[str, Any]:
    """构造单条 PaddleOCR ``prunedResult.parsing_res_list`` 块字典。"""
    box = bbox or [40, 40, 960, 200]
    item: dict[str, Any] = {
        "block_label": label,
        "block_content": content,
        "block_bbox": box,
        "block_polygon_points": [
            [box[0], box[1]],
            [box[2], box[1]],
            [box[2], box[3]],
            [box[0], box[3]],
        ],
    }
    if order is not None:
        item["block_order"] = order
    return item


def paddle_layout_response(
    pages_blocks: list[list[dict[str, Any]]],
    *,
    page_w: int = 1000,
    page_h: int = 1000,
) -> dict[str, Any]:
    """构造符合 PaddleOCR ``POST /layout-parsing`` 官方信封结构的响应。"""
    layout_results: list[dict[str, Any]] = []
    for blocks in pages_blocks:
        ordered = [{**blk, "block_order": blk.get("block_order", idx + 1)} for idx, blk in enumerate(blocks)]
        layout_results.append(
            {
                "prunedResult": {
                    "width": page_w,
                    "height": page_h,
                    "parsing_res_list": ordered,
                },
                "markdown": {"text": ""},
            },
        )
    data_pages = [{"width": page_w, "height": page_h} for _ in pages_blocks]
    return {
        "result": {
            "layoutParsingResults": layout_results,
            "dataInfo": {"pages": data_pages},
        },
    }


def paddle_single_image_layout_response(
    blocks: list[dict[str, Any]],
    *,
    width: int = 1000,
    height: int = 1000,
    include_data_info: bool = True,
) -> dict[str, Any]:
    """构造 PaddleOCR ``fileType=1`` 单图真实信封（无 ``dataInfo.pages`` 且 ``prunedResult`` 不含宽高）。"""
    ordered = [{**blk, "block_order": blk.get("block_order", idx + 1)} for idx, blk in enumerate(blocks)]
    result_body: dict[str, Any] = {
        "layoutParsingResults": [
            {
                "prunedResult": {
                    "parsing_res_list": ordered,
                },
                "markdown": {"text": ""},
            },
        ],
    }
    if include_data_info:
        result_body["dataInfo"] = {"type": "image", "width": width, "height": height}
    return {"result": result_body}


def decode_paddle_payload_page_count(payload: dict[str, Any]) -> int:
    """从 PaddleOCR ``/layout-parsing`` 请求体反解析页数（单图 ``fileType=1`` 为 1 页，PDF 用 pikepdf 统计）。"""
    raw = base64.b64decode(payload["file"])
    if int(payload.get("fileType", 0)) == 1:
        return 1
    with pikepdf.open(io.BytesIO(raw)) as pdf:
        return len(pdf.pages)


def build_scanned_pdf_bytes(page_count: int = 1) -> bytes:
    """构造零可见文本的多页真实扫描 PDF，每页内嵌唯一纯色 4x4 RGB 图像以便按像素区分页码。"""
    if page_count < 1:
        raise ValueError("page_count 必须大于等于 1")
    objects: list[bytes] = []
    page_obj_ids = [3 + idx * 3 for idx in range(page_count)]
    kids_ref = " ".join(f"{pid} 0 R" for pid in page_obj_ids).encode("ascii")
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(b"<< /Type /Pages /Kids [ " + kids_ref + b" ] /Count " + str(page_count).encode("ascii") + b" >>")

    for idx in range(page_count):
        page_id = 3 + idx * 3
        content_id = page_id + 1
        img_id = page_id + 2
        page_dict = (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im{idx + 1} {img_id} 0 R >> >> /Contents {content_id} 0 R >>"
        )
        objects.append(page_dict.encode("ascii"))
        content_stream = f"q 595 0 0 842 0 0 cm /Im{idx + 1} Do Q\n".encode("ascii")
        objects.append(f"<< /Length {len(content_stream)} >>\nstream\n".encode("ascii") + content_stream + b"endstream")
        red = (idx * 60 + 20) % 256
        rgb_pixel = bytes([red, 80, 160])
        img_payload = rgb_pixel * 16
        objects.append(
            f"<< /Type /XObject /Subtype /Image /Width 4 /Height 4 /BitsPerComponent 8 /ColorSpace /DeviceRGB /Length {len(img_payload)} >>\nstream\n".encode(
                "ascii",
            )
            + img_payload
            + b"\nendstream",
        )

    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0]
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out.extend(f"{obj_num} 0 obj\n".encode("ascii"))
        out.extend(body)
        out.extend(b"\nendobj\n")
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii"))
    return bytes(out)


def scanned_page_no_from_image(img: Image.Image) -> int:
    """从 ``build_scanned_pdf_bytes`` 光栅化后的纯色页面图像反解页码（1-based）。"""
    rgb = img.convert("RGB")
    red = rgb.getpixel((rgb.width // 2, rgb.height // 2))[0]
    return ((red - 20) % 256) // 60 + 1


class FakeMineruClient:
    """显式注入的 ``mineru-vl-utils`` ``MinerUClient`` 替身，记录收到图像尺寸并返回标准 ContentBlock 列表。"""

    def __init__(
        self,
        blocks_factory: Callable[[int, Image.Image], list[dict[str, Any]]],
        *,
        content_extract_factory: Callable[[str, Image.Image], str | None] | None = None,
    ) -> None:
        """初始化替身，``blocks_factory(call_index, pil_image)`` 生成每次提取的块字典列表（call_index 从 1 开始）。"""
        self._blocks_factory = blocks_factory
        self._content_extract_factory = content_extract_factory
        self.calls: list[tuple[int, tuple[int, int]]] = []
        self.batch_calls: list[list[tuple[int, int]]] = []
        self.content_extract_calls: list[tuple[str, tuple[int, int]]] = []

    async def aio_two_step_extract(self, pil_image: Image.Image) -> list[dict[str, Any]]:
        """单页两阶段提取替身。"""
        call_index = len(self.calls) + 1
        self.calls.append((call_index, pil_image.size))
        return self._blocks_factory(call_index, pil_image)

    async def aio_batch_two_step_extract(self, pil_images: list[Image.Image]) -> list[list[dict[str, Any]]]:
        """批量两阶段提取替身。"""
        self.batch_calls.append([img.size for img in pil_images])
        results: list[list[dict[str, Any]]] = []
        for img in pil_images:
            call_index = len(self.calls) + 1
            self.calls.append((call_index, img.size))
            results.append(self._blocks_factory(call_index, img))
        return results

    async def aio_content_extract(
        self,
        pil_image: Image.Image,
        type: str = "text",
        **_kwargs: Any,
    ) -> str | None:
        """单步裁切元素识别替身。"""
        self.content_extract_calls.append((type, pil_image.size))
        if self._content_extract_factory is not None:
            return self._content_extract_factory(type, pil_image)
        blocks = self._blocks_factory(len(self.content_extract_calls), pil_image)
        parts = [str(blk.get("content") or "").strip() for blk in blocks if blk.get("content")]
        return "\n".join(parts) or None

    async def aclose(self) -> None:
        """关闭替身客户端。"""
        return None
