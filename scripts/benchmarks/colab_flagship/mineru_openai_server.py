"""OpenAI-compatible /v1/chat/completions server for MinerU2.5-Pro (Qwen2VL) in FP16/BF16 CUDA.

Designed for end-to-end testing of loom-rag's MinerUProvider (mineru-vl-utils
backend="http-client") without requiring vLLM compilation on Colab T4 GPUs.
Preserves MinerU special tokens (skip_special_tokens=False) while removing
BOS/EOS/PAD IDs, and honors max_tokens, temperature, top_p, top_k,
repetition_penalty, and vllm_xargs.no_repeat_ngram_size.
"""

from __future__ import annotations

import base64
import io
import logging
import os
import threading
import time
import uuid
from typing import Any

import torch
from fastapi import FastAPI, HTTPException
from PIL import Image
from pydantic import BaseModel, Field
from transformers import AutoProcessor, Qwen2VLForConditionalGeneration

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("mineru_openai_server")

MODEL_ID = os.getenv("MINERU_MODEL_ID", "opendatalab/MinerU2.5-Pro-2605-1.2B")
SERVED_MODEL_NAME = os.getenv("MINERU_SERVED_NAME", "mineru2.5-pro-2605-1.2b")


def _select_dtype() -> torch.dtype:
    """Use BF16 on Ampere+ and FP16 on Turing (T4) or earlier."""
    if not torch.cuda.is_available():
        return torch.float32
    cc_major = torch.cuda.get_device_capability(0)[0]
    if cc_major >= 8 and torch.cuda.is_bf16_supported():
        return torch.bfloat16
    return torch.float16


def _decode_data_url(url: str) -> Image.Image:
    """Decode a base64 data URI into an RGB PIL image."""
    if not url.startswith("data:"):
        raise ValueError(f"Unsupported image_url scheme (expected data: URI): {url[:40]}")
    _, sep, payload = url.partition(",")
    if not sep:
        raise ValueError("Malformed data URI: missing comma separator")
    raw = base64.b64decode(payload)
    with Image.open(io.BytesIO(raw)) as img:
        return img.convert("RGB")


def _collect_skip_token_ids(model: Any, processor: Any) -> set[int]:
    """Collect BOS/EOS/PAD token IDs to strip while keeping MinerU layout special tokens."""
    text_cfg = model.config.get_text_config(decoder=True) if hasattr(model.config, "get_text_config") else model.config
    skip_ids: set[int] = set()
    for field in ("bos_token_id", "eos_token_id", "pad_token_id"):
        for src in (getattr(model, "generation_config", None), text_cfg, processor.tokenizer):
            val = getattr(src, field, None)
            if isinstance(val, int):
                skip_ids.add(val)
            elif isinstance(val, (list, tuple)):
                skip_ids.update(v for v in val if isinstance(v, int))
    return skip_ids


class _ServerState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.dtype = _select_dtype()
        t0 = time.perf_counter()
        log.info("Loading %s (%s CUDA)...", MODEL_ID, self.dtype)
        self.processor = AutoProcessor.from_pretrained(MODEL_ID)
        self.model = Qwen2VLForConditionalGeneration.from_pretrained(MODEL_ID, dtype=self.dtype).to("cuda").eval()
        self.skip_token_ids = _collect_skip_token_ids(self.model, self.processor)
        vram_mb = round(torch.cuda.memory_allocated() / 1024 / 1024, 1)
        log.info("Loaded %s in %.1fs (alloc=%.1f MiB, skip_ids=%s)", MODEL_ID, time.perf_counter() - t0, vram_mb, sorted(self.skip_token_ids))


class ChatRequest(BaseModel):
    """Subset of OpenAI /v1/chat/completions payload used by mineru-vl-utils."""

    model: str = SERVED_MODEL_NAME
    messages: list[dict[str, Any]] = Field(default_factory=list)
    temperature: float | None = None
    top_p: float | None = None
    top_k: int | None = None
    repetition_penalty: float | None = None
    max_tokens: int | None = None
    max_completion_tokens: int | None = None
    skip_special_tokens: bool = False
    stop: str | list[str] | None = None
    vllm_xargs: dict[str, Any] | None = None


app = FastAPI(title="MinerU2.5-Pro OpenAI /v1 Server")
_STATE: _ServerState | None = None


@app.on_event("startup")
def _startup() -> None:
    global _STATE
    _STATE = _ServerState()


@app.get("/health")
def health() -> dict[str, Any]:
    """Return server readiness and VRAM telemetry."""
    if _STATE is None:
        raise HTTPException(status_code=503, detail="model not loaded")
    return {
        "status": "ok",
        "model_id": MODEL_ID,
        "served_name": SERVED_MODEL_NAME,
        "dtype": str(_STATE.dtype),
        "cuda_alloc_mb": round(torch.cuda.memory_allocated() / 1024 / 1024, 1),
        "cuda_peak_mb": round(torch.cuda.max_memory_allocated() / 1024 / 1024, 1),
    }


@app.get("/v1/models")
def list_models() -> dict[str, Any]:
    """Return OpenAI-compatible model listing."""
    return {
        "object": "list",
        "data": [
            {"id": SERVED_MODEL_NAME, "object": "model", "created": int(time.time()), "owned_by": "opendatalab"},
            {"id": MODEL_ID, "object": "model", "created": int(time.time()), "owned_by": "opendatalab"},
        ],
    }


@app.post("/v1/chat/completions")
def chat_completions(req: ChatRequest) -> dict[str, Any]:
    """Execute one multimodal MinerU completion using Qwen2VL."""
    if _STATE is None:
        raise HTTPException(status_code=503, detail="model not loaded")

    chat_messages: list[dict[str, Any]] = []
    images: list[Image.Image] = []
    for msg in req.messages:
        role = str(msg.get("role") or "user")
        content = msg.get("content")
        if isinstance(content, str):
            chat_messages.append({"role": role, "content": content})
            continue
        if not isinstance(content, list):
            continue
        converted: list[dict[str, Any]] = []
        for part in content:
            if not isinstance(part, dict):
                continue
            ptype = part.get("type")
            if ptype == "text":
                converted.append({"type": "text", "text": str(part.get("text") or "")})
            elif ptype == "image_url":
                url = str((part.get("image_url") or {}).get("url") or "")
                images.append(_decode_data_url(url))
                converted.append({"type": "image"})
            elif ptype == "image" and isinstance(part.get("image"), str):
                images.append(_decode_data_url(part["image"]))
                converted.append({"type": "image"})
        chat_messages.append({"role": role, "content": converted})

    prompt_text = _STATE.processor.apply_chat_template(chat_messages, tokenize=False, add_generation_prompt=True)
    max_new = int(req.max_completion_tokens or req.max_tokens or 2048)
    max_new = max(1, min(max_new, 8192))

    do_sample = (req.temperature is not None and req.temperature > 0.0) and (req.top_k is None or req.top_k > 1)
    gen_kwargs: dict[str, Any] = {
        "max_new_tokens": max_new,
        "do_sample": do_sample,
        "use_cache": True,
    }
    if do_sample:
        gen_kwargs["temperature"] = float(req.temperature)
        if req.top_p is not None:
            gen_kwargs["top_p"] = float(req.top_p)
        if req.top_k is not None:
            gen_kwargs["top_k"] = int(req.top_k)
    if req.repetition_penalty is not None and req.repetition_penalty != 1.0:
        gen_kwargs["repetition_penalty"] = float(req.repetition_penalty)
    ngram = (req.vllm_xargs or {}).get("no_repeat_ngram_size")
    if ngram is not None and int(ngram) > 0:
        gen_kwargs["no_repeat_ngram_size"] = int(ngram)

    with _STATE.lock:
        inputs = _STATE.processor(
            text=[prompt_text],
            images=images if images else None,
            padding=True,
            return_tensors="pt",
        ).to(device=_STATE.model.device, dtype=_STATE.model.dtype)
        prompt_len = int(inputs["input_ids"].shape[1])
        with torch.inference_mode():
            out_ids = _STATE.model.generate(**inputs, **gen_kwargs)
        gen_ids = out_ids[0, prompt_len:].cpu().tolist()

    finish_reason = "length" if len(gen_ids) >= max_new else "stop"
    if not req.skip_special_tokens:
        filtered_ids = [tid for tid in gen_ids if tid not in _STATE.skip_token_ids]
        text = str(
            _STATE.processor.decode(
                filtered_ids,
                skip_special_tokens=False,
                clean_up_tokenization_spaces=False,
            ),
        )
    else:
        text = str(_STATE.processor.decode(gen_ids, skip_special_tokens=True))

    if req.stop:
        stops = [req.stop] if isinstance(req.stop, str) else list(req.stop)
        for s in stops:
            if s and s in text:
                text = text.split(s, 1)[0]
                finish_reason = "stop"

    return {
        "id": f"chatcmpl-{uuid.uuid4().hex[:12]}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": req.model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": text},
                "finish_reason": finish_reason,
            },
        ],
        "usage": {
            "prompt_tokens": prompt_len,
            "completion_tokens": len(gen_ids),
            "total_tokens": prompt_len + len(gen_ids),
        },
    }
