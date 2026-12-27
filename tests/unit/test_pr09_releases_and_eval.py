# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:20:00
# @Author  : yangyuexiong
# @File    : test_pr09_releases_and_eval.py
"""PR09 方案预览诊断、五层依赖摘要影响分析与评测指标纯单元测试。"""

from __future__ import annotations

import copy

import pytest

from app.services.evidence.evaluation import (
    FROZEN_EVAL_CORPUS,
    FROZEN_EVAL_QUERIES,
    EvalOperatorConfig,
    compute_eval_input_digest,
    compute_ndcg_at_k,
    compute_percentile,
    compute_recall_at_k,
)


def test_eval_metrics_and_input_digest_determinism() -> None:
    """校验 Recall@20、nDCG@10、百分位时延与冻结输入摘要的确定性计算。"""
    grades = {"doc_a": 2, "doc_b": 1}
    assert compute_recall_at_k(["doc_a", "doc_c", "doc_b"], grades, k=20) == 1.0
    assert compute_recall_at_k(["doc_c", "doc_a"], grades, k=20) == 0.5
    assert compute_ndcg_at_k(["doc_a", "doc_b"], grades, k=10) == 1.0
    assert 0.0 < compute_ndcg_at_k(["doc_b", "doc_a"], grades, k=10) < 1.0

    latencies = [10.0, 20.0, 30.0, 40.0, 100.0]
    assert compute_percentile(latencies, 95.0) == pytest.approx(88.0, abs=0.01)
    assert compute_percentile(latencies, 99.0) == pytest.approx(97.6, abs=0.01)

    cfgs = (
        EvalOperatorConfig(config_id="lexical-fast", profile="lexical-fast", description="BM25"),
        EvalOperatorConfig(config_id="enterprise-hybrid", profile="enterprise-hybrid", description="Hybrid"),
    )
    d1 = compute_eval_input_digest(corpus=FROZEN_EVAL_CORPUS, queries=FROZEN_EVAL_QUERIES, configs=cfgs)
    d2 = compute_eval_input_digest(corpus=copy.deepcopy(FROZEN_EVAL_CORPUS), queries=copy.deepcopy(FROZEN_EVAL_QUERIES), configs=cfgs)
    assert d1 == d2
    assert len(d1) == 64
