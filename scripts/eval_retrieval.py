# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:08:00
# @Author  : yangyuexiong
# @File    : eval_retrieval.py
"""PR09 可复现检索质量评测 CLI 入口（支持输出 JSON 指标报告）。"""

from __future__ import annotations

import argparse
import json
import sys

from app.services.evidence.evaluation import (
    FROZEN_EVAL_CORPUS,
    FROZEN_EVAL_QUERIES,
    EvalOperatorConfig,
    compute_eval_input_digest,
)


def main() -> int:
    """打印冻结评测语料、问题集与默认算子矩阵的确定性输入摘要。"""
    parser = argparse.ArgumentParser(description="RAG-Pro PR09 reproducible retrieval evaluation manifest tool")
    parser.add_argument("--show-manifest", action="store_true", help="输出冻结语料与算子矩阵摘要 JSON")
    args = parser.parse_args()

    default_configs = (
        EvalOperatorConfig(config_id="lexical-fast", profile="lexical-fast", description="BM25 + Anchor + RRF"),
        EvalOperatorConfig(config_id="enterprise-hybrid", profile="enterprise-hybrid", description="BM25 + Dense + DBSF + Rerank + DPP"),
    )
    digest = compute_eval_input_digest(
        corpus=FROZEN_EVAL_CORPUS,
        queries=FROZEN_EVAL_QUERIES,
        configs=default_configs,
    )
    output = {
        "input_digest": digest,
        "corpus_size": len(FROZEN_EVAL_CORPUS),
        "query_count": len(FROZEN_EVAL_QUERIES),
        "configs": [cfg.config_id for cfg in default_configs],
    }
    del args
    sys.stdout.write(json.dumps(output, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
