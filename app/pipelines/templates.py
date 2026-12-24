# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : templates.py
"""版本化默认入库、检索流水线模板与企业默认发布定义。"""

from typing import Any

DEFAULT_RELEASE_CODE = "default-enterprise@1"

DEFAULT_TEXT_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "structured-text",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "decoded",
            "op": "text.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "decoded",
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tree",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tree",
                "chunks",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_PDF_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "native-pdf",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "pages",
            "op": "pdf.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "pages",
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "probed",
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tree",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tree",
                "chunks",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_HYBRID_RETRIEVE_PIPELINE: dict[str, Any] = {
    "kind": "retrieve",
    "name": "enterprise-hybrid",
    "version": 1,
    "input": "query/v1",
    "nodes": [
        {
            "id": "plan",
            "op": "query.analyze@1.0.0",
            "from": "input",
        },
        {
            "id": "lexical",
            "op": "recall.bm25@1.0.0",
            "from": "plan",
            "with": {
                "limit": 60,
            },
        },
        {
            "id": "semantic",
            "op": "recall.dense@1.0.0",
            "from": "plan",
            "with": {
                "limit": 60,
            },
            "timeout_ms": 800,
            "on_unavailable": "skip",
        },
        {
            "id": "anchor",
            "op": "recall.anchor@1.0.0",
            "from": "plan",
            "with": {
                "limit": 20,
            },
            "on_unavailable": "skip",
        },
        {
            "id": "fused",
            "op": "fusion.dbsf@1.0.0",
            "from": [
                "lexical",
                "semantic",
                "anchor",
            ],
            "with": {
                "k": 60,
            },
        },
        {
            "id": "ranked",
            "op": "rank.dpp@1.0.0",
            "from": "fused",
            "with": {
                "top_k": 16,
                "relevance_weight": 0.75,
            },
            "timeout_ms": 450,
            "on_unavailable": {
                "use": "fused",
            },
        },
        {
            "id": "evidence",
            "op": "evidence.pack@1.0.0",
            "from": "ranked",
            "with": {
                "top_k": 8,
            },
        },
    ],
    "output": "evidence",
}

DEFAULT_LEXICAL_RETRIEVE_PIPELINE: dict[str, Any] = {
    "kind": "retrieve",
    "name": "lexical-only",
    "version": 1,
    "input": "query/v1",
    "nodes": [
        {
            "id": "plan",
            "op": "query.analyze@1.0.0",
            "from": "input",
        },
        {
            "id": "lexical",
            "op": "recall.bm25@1.0.0",
            "from": "plan",
            "with": {
                "limit": 60,
            },
        },
        {
            "id": "anchor",
            "op": "recall.anchor@1.0.0",
            "from": "plan",
            "with": {
                "limit": 20,
            },
            "on_unavailable": "skip",
        },
        {
            "id": "fused",
            "op": "fusion.rrf@1.0.0",
            "from": [
                "lexical",
                "anchor",
            ],
            "with": {
                "k": 60,
            },
        },
        {
            "id": "evidence",
            "op": "evidence.pack@1.0.0",
            "from": "fused",
            "with": {
                "top_k": 8,
            },
        },
    ],
    "output": "evidence",
}

DEFAULT_RELEASE_DEFINITION: dict[str, Any] = {
    "kind": "release",
    "name": "default-enterprise",
    "version": 1,
    "ingest_routes": {
        "text/markdown": DEFAULT_TEXT_INGEST_PIPELINE,
        "text/plain": DEFAULT_TEXT_INGEST_PIPELINE,
        "text/html": DEFAULT_TEXT_INGEST_PIPELINE,
        "application/pdf": DEFAULT_PDF_INGEST_PIPELINE,
    },
    "retrieve_profiles": {
        "default": DEFAULT_HYBRID_RETRIEVE_PIPELINE,
        "fast": DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    },
    "index_contract": {
        "schema": "chunks/v1",
        "analyzer": "zh_v1",
        "embedding": {
            "model": "sparse_local_v1",
            "revision": "r1",
            "dimensions": 1024,
            "metric": "cosine",
        },
    },
    "policies": [
        "current-version@1",
        "source-required@1",
        "amends-co-recall@1",
    ],
}
