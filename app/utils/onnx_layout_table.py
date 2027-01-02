# -*- coding: utf-8 -*-
"""数字 PDF 与扫描 OCR 共享的纯 ONNX Runtime CPU 版面检测与表格结构识别单例层（无 OpenVINO）。"""

from __future__ import annotations

import os
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lynxtsr
import rapid_layout
from lynxtsr import TableReader
from PIL import Image
from rapid_layout import EngineType as LayoutEngineType
from rapid_layout import ModelType as LayoutModelType
from rapid_layout import RapidLayout, RapidLayoutInput

from app.utils.image_ops import clamp_thread_count

_DEFAULT_LAYOUT_MODEL_NAME = "pp_doc_layoutv2.onnx"
_CDLA_LAYOUT_MODEL_NAME = "layout_cdla.onnx"
_LYNXTSR_SPLITTER_FILE = "eyes_splitter.onnx"
_LYNXTSR_HEAD_FILE = "head.onnx"
_LYNXTSR_HF_CACHE_DIRNAME = "models--torvexlabs--lynxtsr"

_SINGLETON_LOCK = threading.Lock()
_LAYOUT_ENGINES: dict[tuple[str, str, int, int], RapidLayout] = {}
_TABLE_ENGINES: dict[tuple[str, int], tuple[TableReader, threading.Lock]] = {}


@dataclass(frozen=True, slots=True)
class LayoutRegion:
    """单页版面检测输出区域（归一化 ``[0, 1000]`` 坐标与置信度）。"""

    label: str
    bbox_norm: list[int]
    score: float


def _default_layout_model_path() -> Path:
    """返回 ``rapid_layout`` 包内默认缓存的 ``pp_doc_layoutv2.onnx`` 路径。"""
    return Path(rapid_layout.__file__).resolve().parent / "models" / _DEFAULT_LAYOUT_MODEL_NAME


def _default_cdla_layout_model_path() -> Path:
    """返回 ``rapid_layout`` 随包内置的 7.1 MB ``layout_cdla.onnx`` 路径。"""
    return Path(rapid_layout.__file__).resolve().parent / "models" / _CDLA_LAYOUT_MODEL_NAME


def resolve_layout_model_path(
    model_path: str = "",
    *,
    offline_strict: bool = True,
    allow_cdla_fallback: bool = False,
) -> Path | None:
    """解析并校验版面检测 ONNX 模型路径。

    - 显式指定 ``model_path`` 且文件缺失或为空时，无论是否允许回退均立即抛出 ``FileNotFoundError``；
    - 未指定 ``model_path`` 时优先使用 ``pp_doc_layoutv2.onnx``；
    - 当 ``allow_cdla_fallback=True`` 且默认 ``pp_doc_layoutv2.onnx`` 缺失时，自动无缝回退随包内置 ``layout_cdla.onnx``。
    """
    cleaned = model_path.strip()
    if cleaned:
        explicit = Path(cleaned).expanduser()
        if not explicit.is_file() or explicit.stat().st_size <= 0:
            raise FileNotFoundError(f"PP_DOC_LAYOUTV2 ONNX 模型文件不存在或为空: {explicit}")
        return explicit

    default_path = _default_layout_model_path()
    if default_path.is_file() and default_path.stat().st_size > 0:
        return default_path

    if allow_cdla_fallback:
        cdla_path = _default_cdla_layout_model_path()
        if cdla_path.is_file() and cdla_path.stat().st_size > 0:
            return cdla_path
        if offline_strict:
            raise FileNotFoundError(
                f"KB_OFFLINE_STRICT=true 且缺少有效的本地版面模型: {default_path} / {cdla_path}。",
            )
        return None

    if offline_strict:
        raise FileNotFoundError(
            f"KB_OFFLINE_STRICT=true 且缺少有效的本地缓存 PP_DOC_LAYOUTV2 模型: {default_path}。请预置缓存或设置 PDF_ONNX_LAYOUT_MODEL_PATH。",
        )
    return None


def _has_valid_lynxtsr_dir(directory: Path) -> bool:
    """校验目录内同时存在非空的 ``eyes_splitter.onnx`` 与 ``head.onnx``。"""
    if not directory.is_dir():
        return False
    for filename in (_LYNXTSR_SPLITTER_FILE, _LYNXTSR_HEAD_FILE):
        file_path = directory / filename
        if not file_path.is_file() or file_path.stat().st_size <= 0:
            return False
    return True


def _default_table_model_dir() -> Path | None:
    """按包内 ``models/``、本地 HuggingFace Hub 缓存顺序查找有效的 LynxTSR FP32 权重目录。"""
    pkg_models = Path(lynxtsr.__file__).resolve().parent / "models"
    if _has_valid_lynxtsr_dir(pkg_models):
        return pkg_models

    cache_roots: list[Path] = []
    hf_hub_cache = os.environ.get("HF_HUB_CACHE", "").strip()
    if hf_hub_cache:
        cache_roots.append(Path(hf_hub_cache))
    hf_home = os.environ.get("HF_HOME", "").strip()
    if hf_home:
        cache_roots.append(Path(hf_home) / "hub")
    cache_roots.append(Path.home() / ".cache" / "huggingface" / "hub")

    seen: set[Path] = set()
    for root in cache_roots:
        resolved_root = root.expanduser()
        if resolved_root in seen:
            continue
        seen.add(resolved_root)
        snapshots_dir = resolved_root / _LYNXTSR_HF_CACHE_DIRNAME / "snapshots"
        if not snapshots_dir.is_dir():
            continue
        candidates = sorted(
            (child for child in snapshots_dir.iterdir() if child.is_dir()),
            key=lambda child: child.stat().st_mtime,
            reverse=True,
        )
        for snap in candidates:
            if _has_valid_lynxtsr_dir(snap):
                return snap
    return None


def resolve_table_model_dir(model_dir: str = "", *, offline_strict: bool = True) -> Path | None:
    """解析并校验 LynxTSR 权重目录（含 ``eyes_splitter.onnx`` 与 ``head.onnx``），缺失或空文件时立即抛出 ``FileNotFoundError``。"""
    cleaned = model_dir.strip()
    if cleaned:
        explicit = Path(cleaned).expanduser()
        if not _has_valid_lynxtsr_dir(explicit):
            raise FileNotFoundError(
                f"LynxTSR 权重目录不存在或缺少有效 {_LYNXTSR_SPLITTER_FILE} / {_LYNXTSR_HEAD_FILE}: {explicit}",
            )
        return explicit
    env_dir = os.environ.get("LYNXTSR_WEIGHTS", "").strip()
    if env_dir:
        explicit_env = Path(env_dir).expanduser()
        if not _has_valid_lynxtsr_dir(explicit_env):
            raise FileNotFoundError(
                f"LYNXTSR_WEIGHTS 指向的 LynxTSR 权重目录不存在或缺少有效 {_LYNXTSR_SPLITTER_FILE} / {_LYNXTSR_HEAD_FILE}: {explicit_env}",
            )
        return explicit_env
    default_dir = _default_table_model_dir()
    if default_dir is not None:
        return default_dir
    if offline_strict:
        raise FileNotFoundError(
            "KB_OFFLINE_STRICT=true 且缺少有效的本地缓存 LynxTSR 权重目录"
            f"（需同时包含非空 {_LYNXTSR_SPLITTER_FILE} 与 {_LYNXTSR_HEAD_FILE}）。"
            "请预置缓存或设置 PDF_ONNX_TABLE_MODEL_DIR / LYNXTSR_WEIGHTS。",
        )
    return None


def _build_ort_engine_cfg(intra_threads: int, inter_threads: int) -> dict[str, Any]:
    """构造纯 CPU ONNX Runtime 线程受限且禁用内存 arena 的配置字典。"""
    return {
        "intra_op_num_threads": intra_threads,
        "inter_op_num_threads": inter_threads,
        "enable_cpu_mem_arena": False,
    }


def _select_layout_model_type(resolved: Path | None, *, allow_cdla_fallback: bool) -> LayoutModelType:
    """根据已解析模型文件名确定 ``RapidLayout`` 模型类型（默认 ``PP_DOC_LAYOUTV2``，内置回退为 ``PP_LAYOUT_CDLA``）。"""
    if resolved is not None and "cdla" in resolved.name.lower():
        return LayoutModelType.PP_LAYOUT_CDLA
    if resolved is None and allow_cdla_fallback:
        return LayoutModelType.PP_LAYOUT_CDLA
    return LayoutModelType.PP_DOC_LAYOUTV2


def get_layout_engine(
    *,
    model_path: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
    allow_cdla_fallback: bool = False,
) -> RapidLayout:
    """按 ``(model_type, resolved_path, intra_threads, inter_threads)`` 懒加载并返回进程共享 ``RapidLayout`` 单例。"""
    resolved = resolve_layout_model_path(
        model_path,
        offline_strict=offline_strict,
        allow_cdla_fallback=allow_cdla_fallback,
    )
    model_type = _select_layout_model_type(resolved, allow_cdla_fallback=allow_cdla_fallback)
    safe_intra = clamp_thread_count(intra_threads)
    safe_inter = clamp_thread_count(inter_threads)
    cache_key = (model_type.value, str(resolved) if resolved is not None else "", safe_intra, safe_inter)
    with _SINGLETON_LOCK:
        engine = _LAYOUT_ENGINES.get(cache_key)
        if engine is not None:
            return engine
        cfg = RapidLayoutInput(
            model_type=model_type,
            model_dir_or_path=str(resolved) if resolved is not None else None,
            engine_type=LayoutEngineType.ONNXRUNTIME,
            engine_cfg=_build_ort_engine_cfg(safe_intra, safe_inter),
            conf_thresh=0.45,
            iou_thresh=0.5,
        )
        engine = RapidLayout(cfg=cfg)
        _LAYOUT_ENGINES[cache_key] = engine
        return engine


def get_table_engine(
    *,
    model_dir: str = "",
    intra_threads: int = 2,
    offline_strict: bool = True,
) -> tuple[TableReader, threading.Lock]:
    """按 ``(model_dir, intra_threads)`` 懒加载并返回线程安全的 ``(TableReader, Lock)`` 单例。

    ``TableReader`` 在单图推理间复用可变 ``488x488x3`` 缓冲区，调用方必须在持有返回锁时执行 ``read()``。
    """
    resolved = resolve_table_model_dir(model_dir, offline_strict=offline_strict)
    safe_intra = clamp_thread_count(intra_threads)
    cache_key = (str(resolved) if resolved is not None else "", safe_intra)
    with _SINGLETON_LOCK:
        cached = _TABLE_ENGINES.get(cache_key)
        if cached is not None:
            return cached
        reader = TableReader(
            weights=str(resolved) if resolved is not None else None,
            device="cpu",
            build="fp32",
            threads=safe_intra,
        )
        entry = (reader, threading.Lock())
        _TABLE_ENGINES[cache_key] = entry
        return entry


def get_optional_table_engine(
    *,
    model_dir: str = "",
    intra_threads: int = 2,
    offline_strict: bool = True,
) -> tuple[TableReader, threading.Lock] | None:
    """为扫描 OCR 提供只读探查式 ``LynxTSR`` 单例获取。

    - 显式指定了 ``model_dir`` 或环境变量 ``LYNXTSR_WEIGHTS`` 时，严格校验并在失效时快抛 ``FileNotFoundError``；
    - 未指定显式目录且本机无预置 ``LynxTSR`` 权重时，安全返回 ``None``（零联网、不触发下载）。
    """
    has_explicit = bool(model_dir.strip() or os.environ.get("LYNXTSR_WEIGHTS", "").strip())
    if not has_explicit and _default_table_model_dir() is None:
        return None
    return get_table_engine(
        model_dir=model_dir,
        intra_threads=intra_threads,
        offline_strict=offline_strict,
    )


def clear_pdf_onnx_engine_cache() -> None:
    """清空进程内版面检测与 ``LynxTSR`` 单例缓存（供测试隔离或内存回收使用）。"""
    with _SINGLETON_LOCK:
        _LAYOUT_ENGINES.clear()
        _TABLE_ENGINES.clear()


def detect_page_layout_regions(
    image: Image.Image,
    *,
    model_path: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
    allow_cdla_fallback: bool = False,
) -> list[LayoutRegion]:
    """对单页图像执行纯 ONNX 版面检测并返回归一化 ``[0, 1000]`` 区域列表。"""
    width, height = image.size
    if width <= 0 or height <= 0:
        return []
    engine = get_layout_engine(
        model_path=model_path,
        intra_threads=intra_threads,
        inter_threads=inter_threads,
        offline_strict=offline_strict,
        allow_cdla_fallback=allow_cdla_fallback,
    )
    output = engine(image)
    raw_boxes = getattr(output, "boxes", None)
    raw_names = getattr(output, "class_names", None)
    raw_scores = getattr(output, "scores", None)
    boxes = list(raw_boxes) if raw_boxes is not None else []
    class_names = list(raw_names) if raw_names is not None else []
    scores = list(raw_scores) if raw_scores is not None else []
    regions: list[LayoutRegion] = []
    for box, label, score in zip(boxes, class_names, scores, strict=False):
        if len(box) < 4:
            continue
        cx0 = max(0.0, min(float(width), float(box[0])))
        cy0 = max(0.0, min(float(height), float(box[1])))
        cx1 = max(0.0, min(float(width), float(box[2])))
        cy1 = max(0.0, min(float(height), float(box[3])))
        if cx1 <= cx0 or cy1 <= cy0:
            continue
        bbox_norm = [
            max(0, min(1000, round(cx0 / width * 1000.0))),
            max(0, min(1000, round(cy0 / height * 1000.0))),
            max(0, min(1000, round(cx1 / width * 1000.0))),
            max(0, min(1000, round(cy1 / height * 1000.0))),
        ]
        regions.append(
            LayoutRegion(
                label=str(label),
                bbox_norm=bbox_norm,
                score=float(score),
            ),
        )
    return regions


def _is_cjk_or_fullwidth(ch: str) -> bool:
    """判断字符是否属于中日韩表意文字、全角标点或全角符号。"""
    code = ord(ch)
    return (0x3000 <= code <= 0x303F) or (0x3400 <= code <= 0x4DBF) or (0x4E00 <= code <= 0x9FFF) or (0xF900 <= code <= 0xFAFF) or (0xFF00 <= code <= 0xFFEF)


def join_tokens_cjk_aware(tokens: Sequence[str]) -> str:
    """合并单元格内词元或行文本：CJK/全角标点邻接不插空格，西文词元间保留单空格。"""
    parts: list[str] = []
    for raw in tokens:
        token = raw.strip()
        if not token:
            continue
        if parts and not (_is_cjk_or_fullwidth(parts[-1][-1]) or _is_cjk_or_fullwidth(token[0])):
            parts.append(" ")
        parts.append(token)
    return "".join(parts)


__all__ = [
    "LayoutRegion",
    "clear_pdf_onnx_engine_cache",
    "detect_page_layout_regions",
    "get_layout_engine",
    "get_optional_table_engine",
    "get_table_engine",
    "join_tokens_cjk_aware",
    "resolve_layout_model_path",
    "resolve_table_model_dir",
]
