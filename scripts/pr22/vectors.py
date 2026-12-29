"""单引擎与分离部署共用的 PR22 向量样本。"""

import numpy as np

DIM, SEED, QUERIES = 1024, 813026, 160


def _normalized(a: np.ndarray) -> np.ndarray:
    return a / np.linalg.norm(a, axis=1, keepdims=True)


def generate_vectors(n: int) -> tuple:
    """生成同簇独立查询、浮点向量和作用域。"""
    rng = np.random.default_rng(SEED)
    centers = _normalized(rng.standard_normal((128, DIM), dtype=np.float32))
    ids = np.arange(n, dtype=np.int64)
    groups = rng.integers(len(centers), size=n)
    bucket = rng.permutation(ids) % 20
    tenant, kb = bucket // 4, bucket % 4
    vec = _normalized(centers[groups] + np.float32(0.035) * rng.standard_normal((n, DIM), dtype=np.float32))
    anchors = rng.choice(ids, QUERIES, replace=False)
    queries = _normalized(centers[groups[anchors]] + np.float32(0.035) * rng.standard_normal((QUERIES, DIM), dtype=np.float32))
    return vec, tenant, kb, anchors, queries, rng.permutation(ids)
