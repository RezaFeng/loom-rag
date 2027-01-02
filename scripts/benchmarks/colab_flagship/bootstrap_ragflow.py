"""Bootstrap RAGFlow v1.1.0 user, provider instance, model UUIDs, and auth JSON."""

from __future__ import annotations

import argparse
import json
import logging
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bootstrap_ragflow")


def _req(base: str, method: str, path: str, body: Any = None, headers: dict[str, str] | None = None, timeout: int = 60) -> tuple[int, Any]:
    """Send an HTTP JSON request to RAGFlow and parse the response body."""
    url = base + path
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, headers=hdrs, method=method)  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:  # noqa: S310
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return int(resp.status), json.loads(raw)
            except json.JSONDecodeError:
                return int(resp.status), raw
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return int(exc.code), json.loads(raw)
        except json.JSONDecodeError:
            return int(exc.code), raw


def _extract_model_uuid(models_payload: Any, model_name: str, model_type: str) -> str:
    """Resolve RAGFlow v1.1.0 internal UUID for a registered model."""
    models_list: list[dict[str, Any]] = []
    if isinstance(models_payload, dict):
        data = models_payload.get("data")
        if isinstance(data, dict) and isinstance(data.get("models"), list):
            models_list = data["models"]
        elif isinstance(data, list):
            models_list = data
    for item in models_list:
        if not isinstance(item, dict):
            continue
        if item.get("model_name") == model_name and item.get("model_type") == model_type:
            mid = str(item.get("model_id") or item.get("id") or "")
            if mid:
                return mid
    return ""


def main() -> None:
    """Register benchmark user and shared GPU BGE-M3 + reranker provider in RAGFlow v1.1.0."""
    parser = argparse.ArgumentParser(description="Bootstrap RAGFlow v1.1.0 for benchmark runs.")
    parser.add_argument("--base-url", default="http://127.0.0.1:9380")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090/v1")
    parser.add_argument("--email", default="bench@ragflow.local")
    parser.add_argument("--password", default="BenchPass123!")
    parser.add_argument("--nickname", default="bench")
    parser.add_argument("--provider-name", default="OpenAI-API-Compatible")
    parser.add_argument("--instance-name", default="colab_gpu_bge")
    parser.add_argument("--embed-model", default="BAAI/bge-m3")
    parser.add_argument("--rerank-model", default="BAAI/bge-reranker-v2-m3")
    parser.add_argument("--api-key", default="sk-colab-local")
    parser.add_argument("--output-json", default="/content/ragflow_auth.json")
    args = parser.parse_args()

    st_h, health = _req(args.base_url, "GET", "/api/v1/system/healthz")
    st_v, version = _req(args.base_url, "GET", "/api/v1/system/version")
    log.info("healthz (%d): %s | version (%d): %s", st_h, health, st_v, version)

    _req(args.base_url, "POST", "/api/v1/users", {"email": args.email, "password": args.password, "nickname": args.nickname})
    st_l, login = _req(args.base_url, "POST", "/api/v1/auth/login", {"email": args.email, "password": args.password})
    token = ""
    if isinstance(login, dict) and isinstance(login.get("data"), dict):
        token = str(login["data"].get("access_token") or login["data"].get("token") or "")
    if not token:
        raise RuntimeError(f"RAGFlow login failed ({st_l}): {login}")

    auth_value = token if token.lower().startswith("bearer ") else f"Bearer {token}"
    auth_hdr = {"Authorization": auth_value}

    _req(args.base_url, "PUT", "/api/v1/providers", {"provider_name": args.provider_name}, headers=auth_hdr)
    inst_payload = {
        "instance_name": args.instance_name,
        "api_key": args.api_key,
        "base_url": args.gpu_url,
        "model_info": [
            {"model_name": args.embed_model, "model_type": ["embedding"], "max_tokens": 8192},
            {"model_name": args.rerank_model, "model_type": ["rerank"], "max_tokens": 2048},
        ],
    }
    _req(args.base_url, "POST", f"/api/v1/providers/{args.provider_name}/instances", inst_payload, headers=auth_hdr)

    for m_name, m_type, m_max in [
        (args.embed_model, ["embedding"], 8192),
        (args.rerank_model, ["rerank"], 2048),
    ]:
        _req(
            args.base_url,
            "POST",
            f"/api/v1/providers/{args.provider_name}/instances/{args.instance_name}/models",
            {"model_name": m_name, "model_type": m_type, "max_tokens": m_max},
            headers=auth_hdr,
        )
        _req(
            args.base_url,
            "PATCH",
            "/api/v1/models/default",
            {
                "model_provider": args.provider_name,
                "model_instance": args.instance_name,
                "model_name": m_name,
                "model_type": m_type[0],
            },
            headers=auth_hdr,
        )

    _, default_models = _req(args.base_url, "GET", "/api/v1/models/default", headers=auth_hdr)
    emb_uuid = _extract_model_uuid(default_models, args.embed_model, "embedding")
    rerank_uuid = _extract_model_uuid(default_models, args.rerank_model, "rerank")
    if not emb_uuid or not rerank_uuid:
        raise RuntimeError(f"Could not resolve model UUIDs from default_models: {default_models}")

    state = {
        "base_url": args.base_url,
        "auth_header": auth_value,
        "provider_name": args.provider_name,
        "instance_name": args.instance_name,
        "emb_model": args.embed_model,
        "rerank_model": args.rerank_model,
        "emb_id": f"{args.embed_model}@{args.instance_name}",
        "rerank_id": f"{args.rerank_model}@{args.instance_name}",
        "emb_uuid": emb_uuid,
        "rerank_uuid": rerank_uuid,
        "default_models": default_models,
    }
    Path(args.output_json).write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("Saved %s (emb_uuid=%s, rerank_uuid=%s)", args.output_json, emb_uuid, rerank_uuid)


if __name__ == "__main__":
    main()
