"""Bootstrap FastGPT v4.18.4 MongoDB model catalog, OpenAPI key, and auth JSON."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bootstrap_fastgpt")


def _req(base: str, method: str, path: str, body: Any = None, headers: dict[str, str] | None = None, timeout: int = 60) -> tuple[int, Any, dict[str, str]]:
    """Send an HTTP JSON request to FastGPT."""
    hdrs = dict(headers or {})
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:  # noqa: S310
            raw = resp.read().decode("utf-8", errors="replace")
            parsed: Any = json.loads(raw) if raw.strip().startswith(("{", "[")) else raw
            return int(resp.status), parsed, dict(resp.headers)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        parsed = json.loads(raw) if raw.strip().startswith(("{", "[")) else raw
        return int(exc.code), parsed, dict(exc.headers)


def _seed_mongo_models(mongo_uri: str, gpu_base_url: str, api_key: str, embed_model: str, rerank_model: str) -> tuple[str, str]:
    """Seed FastGPT v4.18.4 ai_models and ai_default_models collections directly in MongoDB."""
    import pymongo

    client: Any = pymongo.MongoClient(mongo_uri, directConnection=True)
    db = client["fastgpt"]

    emb_doc = {
        "model": embed_model,
        "type": "embedding",
        "provider": "OpenAI",
        "name": embed_model,
        "scope": "system",
        "sortOrder": 1,
        "isActive": True,
        "requestUrl": f"{gpu_base_url.rstrip('/')}/embeddings",
        "requestAuth": api_key,
        "config": {
            "defaultToken": 512,
            "maxToken": 8192,
            "weight": 100,
        },
    }
    rr_doc = {
        "model": rerank_model,
        "type": "rerank",
        "provider": "Jina",
        "name": rerank_model,
        "scope": "system",
        "sortOrder": 1,
        "isActive": True,
        "requestUrl": f"{gpu_base_url.rstrip('/')}/rerank",
        "requestAuth": api_key,
        "config": {
            "maxToken": 2048,
        },
    }
    llm_doc = {
        "model": "bench-dummy-llm",
        "type": "llm",
        "provider": "OpenAI",
        "name": "bench-dummy-llm",
        "scope": "system",
        "sortOrder": 1,
        "isActive": True,
        "requestUrl": f"{gpu_base_url.rstrip('/')}/chat/completions",
        "requestAuth": api_key,
        "config": {
            "maxContext": 8000,
            "maxResponse": 2000,
            "quoteMaxToken": 4000,
            "maxTemperature": 1.0,
            "charsPointsPrice": 0,
            "censor": False,
            "vision": False,
            "datasetProcess": True,
            "usedInClassify": False,
            "usedInExtractFields": False,
            "usedInToolCall": False,
            "usedInQueryExtension": False,
            "toolChoice": False,
            "functionCall": False,
            "customCQPrompt": "",
            "customExtractPrompt": "",
            "defaultSystemChatPrompt": "",
        },
    }

    db["ai_models"].update_one({"model": embed_model, "type": "embedding"}, {"$set": emb_doc}, upsert=True)
    db["ai_models"].update_one({"model": rerank_model, "type": "rerank"}, {"$set": rr_doc}, upsert=True)
    db["ai_models"].update_one({"model": "bench-dummy-llm", "type": "llm"}, {"$set": llm_doc}, upsert=True)

    emb = db["ai_models"].find_one({"model": embed_model, "type": "embedding"})
    rr = db["ai_models"].find_one({"model": rerank_model, "type": "rerank"})
    llm = db["ai_models"].find_one({"model": "bench-dummy-llm", "type": "llm"})
    if emb is None or rr is None or llm is None:
        raise RuntimeError("Failed to verify seeded FastGPT models in MongoDB.")

    db["ai_default_models"].update_one(
        {"scope": "system"},
        {
            "$set": {
                "catalogRevision": 3,
                "defaultModelIds": {
                    "llm": str(llm["_id"]),
                    "datasetTextLLM": str(llm["_id"]),
                    "embedding": str(emb["_id"]),
                    "rerank": str(rr["_id"]),
                },
            },
        },
        upsert=True,
    )
    return str(emb["_id"]), str(rr["_id"])


def _ensure_openapi_key(mongo_uri: str, team_id: str, tmb_id: str, key_value: str) -> None:
    """Upsert a personal-scoped OpenAPI key in MongoDB (required by FastGPT v4.18.4 Zod schema)."""
    import pymongo
    from bson import ObjectId

    client: Any = pymongo.MongoClient(mongo_uri, directConnection=True)
    db = client["fastgpt"]
    db["openapis"].update_one(
        {"apiKey": key_value},
        {
            "$set": {
                "teamId": ObjectId(team_id),
                "tmbId": ObjectId(tmb_id),
                "apiKey": key_value,
                "name": "bench-key",
                "type": "personal",
            },
        },
        upsert=True,
    )


def main() -> None:
    """Log into FastGPT v4.18.4, seed models + OpenAPI key, and save fastgpt_auth.json."""
    parser = argparse.ArgumentParser(description="Bootstrap FastGPT v4.18.4 for benchmark runs.")
    parser.add_argument("--base-url", default="http://127.0.0.1:3000")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090/v1")
    parser.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
    parser.add_argument("--root-password", default="123456")
    parser.add_argument("--model-api-key", default="sk-colab-local")
    parser.add_argument("--openapi-key", default="fastgpt-bench20270101000000000000000000")
    parser.add_argument("--embed-model", default="BAAI/bge-m3")
    parser.add_argument("--rerank-model", default="BAAI/bge-reranker-v2-m3")
    parser.add_argument("--output-json", default="/content/fastgpt_auth.json")
    args = parser.parse_args()

    st_s, status, _ = _req(args.base_url, "GET", "/api/status")
    log.info("FastGPT /api/status (%d): %s", st_s, str(status)[:200])

    pw_sha = hashlib.sha256(args.root_password.encode("utf-8")).hexdigest()
    st_l, login, _ = _req(args.base_url, "POST", "/api/support/user/account/loginByPassword", {"username": "root", "password": pw_sha})
    if st_l != 200 or (isinstance(login, dict) and login.get("code") != 200):
        raise RuntimeError(f"FastGPT login failed ({st_l}): {login}")

    user_team = (((login.get("data") or {}).get("user") or {}).get("team")) or {}
    team_id = str(user_team.get("teamId") or "")
    tmb_id = str(user_team.get("tmbId") or "")
    if not team_id or not tmb_id:
        raise RuntimeError(f"Could not extract teamId/tmbId from login response: {login}")

    emb_id, rr_id = _seed_mongo_models(args.mongo_uri, args.gpu_url, args.model_api_key, args.embed_model, args.rerank_model)
    _ensure_openapi_key(args.mongo_uri, team_id, tmb_id, args.openapi_key)

    state = {
        "base_url": args.base_url,
        "api_key": args.openapi_key,
        "auth_headers": {"Authorization": f"Bearer {args.openapi_key}"},
        "team_id": team_id,
        "tmb_id": tmb_id,
        "emb_model_id": emb_id,
        "rerank_model_id": rr_id,
        "emb_model": args.embed_model,
        "rerank_model": args.rerank_model,
    }
    Path(args.output_json).write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("Saved %s (emb_model_id=%s, rerank_model_id=%s). Restart FastGPT to reload ai_default_models.", args.output_json, emb_id, rr_id)


if __name__ == "__main__":
    main()
