# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:05:00
# @Author  : yangyuexiong
# @File    : evaluation.py
"""PR09 可复现检索质量离线/在线对照评测套件（纯只读，零数据库写操作，PR09-AC07）。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import BaseConfig, get_config
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.vector_store import DEFAULT_DENSE_VECTOR_DIM, HybridVectorStore
from app.services.evidence.search import execute_retrieval, resolve_query_dense_vectors_batch

_EVAL_CONCURRENCY_LIMIT = 16


@dataclass(frozen=True, slots=True)
class EvalCorpusDocument:
    """冻结评测语料单篇标注文档定义。"""

    doc_key: str
    title: str
    language: str
    content: str
    std_code: str | None = None
    doc_year: int | None = None
    tags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class EvalQueryCase:
    """冻结评测单条检索标注用例。"""

    query_id: str
    query: str
    language: str
    relevant_doc_grades: dict[str, int]
    exact_clause_doc_key: str | None = None
    exact_clause_marker: str | None = None


@dataclass(frozen=True, slots=True)
class EvalOperatorConfig:
    """单组评测算子配置（如 lexical-fast、enterprise-hybrid RRF/DBSF 等）。"""

    config_id: str
    profile: str
    description: str
    top_k: int = 20
    synonyms: dict[str, list[str]] = field(default_factory=dict)


FROZEN_EVAL_CORPUS: tuple[EvalCorpusDocument, ...] = (
    EvalCorpusDocument(
        doc_key="zh_grounding_std",
        title="工业设施安全接地设计规范 GB/T 50065-2011",
        language="zh",
        std_code="GB/T 50065-2011",
        doc_year=2011,
        tags=("domain:engineering", "type:standard"),
        content=(
            "# GB/T 50065-2011 工业设施安全接地设计规范\n\n"
            "## 第4.2.1条 保护接地电阻限值\n"
            "有效接地和低电阻接地系统中，工业厂区与机房设施保护接地的接地电阻值应符合 R <= 2000/I 的要求，"
            "当接地网面积较大且土壤电阻率较高时，经技术经济比较后接地电阻最大不得超过 5 欧姆。\n\n"
            "## 第4.3.2条 跨步电位差校验\n"
            "厂区围墙外人行通道处的跨步电位差必须满足安全限值校验公式，防止人身触电事故。\n"
        ),
    ),
    EvalCorpusDocument(
        doc_key="zh_equipment_test",
        title="工业关键设备预防性检测规程 SPEC-596-2021",
        language="zh",
        std_code="SPEC-596-2021",
        doc_year=2021,
        tags=("domain:engineering", "type:testing"),
        content=(
            "# SPEC-596-2021 工业关键设备预防性检测规程\n\n"
            "## 第6.1.3条 绝缘油溶解气体色谱分析\n"
            "关键高压设备投运后应定期开展绝缘油溶解气体色谱分析，乙炔注意值为 1 uL/L，总烃注意值为 150 uL/L。\n\n"
            "## 第6.2.4条 绕组直流电阻测量\n"
            "大容量设备各相绕组直流电阻相互间差别不应大于三相平均值的 2%。\n"
        ),
    ),
    EvalCorpusDocument(
        doc_key="en_retention_policy",
        title="Enterprise Evidence Retention and Audit Policy EN-POL-2025",
        language="en",
        std_code="EN-POL-2025",
        doc_year=2025,
        tags=("domain:compliance", "type:policy"),
        content=(
            "# EN-POL-2025 Enterprise Evidence Retention and Audit Policy\n\n"
            "## Section 3.1 Immutable Release Snapshots\n"
            "Every published retrieval release must remain immutable and bound via optimistic revision CAS. "
            "Dual-generation backfill indexes must achieve full watermark parity before cutover.\n\n"
            "## Section 3.4 Rollback Window Requirements\n"
            "Prior generation indices and replayable change logs must be retained for at least 72 hours after cutover.\n"
        ),
    ),
    EvalCorpusDocument(
        doc_key="en_breaker_maintenance",
        title="Industrial Switchgear Maintenance Guide IND-SW-2024",
        language="en",
        std_code="IND-SW-2024",
        doc_year=2024,
        tags=("domain:engineering", "type:maintenance"),
        content=(
            "# IND-SW-2024 Industrial Switchgear Maintenance Guide\n\n"
            "## Clause 5.2 SF6 Gas Moisture Limit\n"
            "For SF6 switchgear in service, moisture content in the arc-quenching chamber shall not exceed 300 ppmv "
            "during routine preventive inspection.\n"
        ),
    ),
)

FROZEN_EVAL_QUERIES: tuple[EvalQueryCase, ...] = (
    EvalQueryCase(
        query_id="q_zh_exact_grounding",
        query="GB/T 50065-2011 第4.2.1条 保护接地电阻限值 2000/I",
        language="zh",
        relevant_doc_grades={"zh_grounding_std": 2},
        exact_clause_doc_key="zh_grounding_std",
        exact_clause_marker="4.2.1",
    ),
    EvalQueryCase(
        query_id="q_zh_equipment_dga",
        query="SPEC-596-2021 第6.1.3条 绝缘油溶解气体 乙炔注意值",
        language="zh",
        relevant_doc_grades={"zh_equipment_test": 2},
        exact_clause_doc_key="zh_equipment_test",
        exact_clause_marker="6.1.3",
    ),
    EvalQueryCase(
        query_id="q_en_retention_cas",
        query="EN-POL-2025 Section 3.1 immutable release snapshots watermark parity CAS",
        language="en",
        relevant_doc_grades={"en_retention_policy": 2},
        exact_clause_doc_key="en_retention_policy",
        exact_clause_marker="3.1",
    ),
    EvalQueryCase(
        query_id="q_en_sf6_moisture",
        query="IND-SW-2024 Clause 5.2 SF6 switchgear moisture limit 300 ppmv",
        language="en",
        relevant_doc_grades={"en_breaker_maintenance": 2},
        exact_clause_doc_key="en_breaker_maintenance",
        exact_clause_marker="5.2",
    ),
)


def compute_eval_input_digest(
    *,
    corpus: Sequence[EvalCorpusDocument],
    queries: Sequence[EvalQueryCase],
    configs: Sequence[EvalOperatorConfig],
) -> str:
    """计算冻结语料、标注问题与算子矩阵配置的确定性 SHA-256 评测输入摘要。"""
    payload = {
        "corpus": [
            {
                "doc_key": doc.doc_key,
                "title": doc.title,
                "language": doc.language,
                "std_code": doc.std_code,
                "doc_year": doc.doc_year,
                "tags": list(doc.tags),
                "content_sha256": hashlib.sha256(doc.content.encode("utf-8")).hexdigest(),
            }
            for doc in corpus
        ],
        "queries": [
            {
                "query_id": q.query_id,
                "query": q.query,
                "language": q.language,
                "relevant_doc_grades": dict(sorted(q.relevant_doc_grades.items())),
                "exact_clause_doc_key": q.exact_clause_doc_key,
                "exact_clause_marker": q.exact_clause_marker,
            }
            for q in queries
        ],
        "configs": [
            {
                "config_id": cfg.config_id,
                "profile": cfg.profile,
                "top_k": cfg.top_k,
                "synonyms": dict(sorted(cfg.synonyms.items())),
            }
            for cfg in configs
        ],
    }
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_recall_at_k(ranked_doc_keys: Sequence[str], relevant_grades: dict[str, int], *, k: int = 20) -> float:
    """计算单题 Recall@K（按唯一文档去重）。"""
    relevant_set = {doc_key for doc_key, grade in relevant_grades.items() if grade > 0}
    if not relevant_set:
        return 1.0
    seen: list[str] = []
    for key in ranked_doc_keys:
        if key not in seen:
            seen.append(key)
        if len(seen) >= k:
            break
    hit_count = sum(1 for key in seen if key in relevant_set)
    return round(hit_count / len(relevant_set), 6)


def compute_ndcg_at_k(ranked_doc_keys: Sequence[str], relevant_grades: dict[str, int], *, k: int = 10) -> float:
    """计算单题 nDCG@K（采用 (2^rel - 1) / log2(rank + 1) 标准增益公式）。"""
    if not relevant_grades:
        return 1.0
    deduped: list[str] = []
    for key in ranked_doc_keys:
        if key not in deduped:
            deduped.append(key)
        if len(deduped) >= k:
            break

    dcg = 0.0
    for idx, doc_key in enumerate(deduped, start=1):
        rel = int(relevant_grades.get(doc_key, 0))
        if rel > 0:
            dcg += ((2**rel) - 1) / math.log2(idx + 1)

    ideal_rels = sorted((int(g) for g in relevant_grades.values() if int(g) > 0), reverse=True)[:k]
    if not ideal_rels:
        return 1.0
    idcg = sum(((2**rel) - 1) / math.log2(idx + 1) for idx, rel in enumerate(ideal_rels, start=1))
    if idcg <= 0.0:
        return 0.0
    return round(dcg / idcg, 6)


def compute_percentile(values: Sequence[float], percentile: float) -> float:
    """计算有序样本的精确百分位时延（毫秒）。"""
    if not values:
        return 0.0
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    rank = max(0.0, min(1.0, percentile / 100.0)) * (len(ordered) - 1)
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return round(ordered[lower], 3)
    weight = rank - lower
    return round(ordered[lower] + (ordered[upper] - ordered[lower]) * weight, 3)


async def run_retrieval_evaluation(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid_to_key: dict[str, str],
    configs: Sequence[EvalOperatorConfig],
    queries: Sequence[EvalQueryCase] = FROZEN_EVAL_QUERIES,
    corpus: Sequence[EvalCorpusDocument] = FROZEN_EVAL_CORPUS,
    authorized_kb_ids: frozenset[str] | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """在固定标注语料与问题集上以去重查询嵌入与独立只读会话有界并发回放多组算子配置（PR09-AC07）。"""
    input_digest = compute_eval_input_digest(corpus=corpus, queries=queries, configs=configs)
    cfg_settings = settings or get_config()
    owns_gateway = False
    active_gateway: ModelGatewayClient | None = model_gateway
    if active_gateway is None and cfg_settings.MODEL_GATEWAY_BASE_URL:
        active_gateway = ModelGatewayClient.from_settings(cfg_settings)
        owns_gateway = True

    try:
        # 1. 对全部唯一查询去重后一次性并发生成查询稠密向量，避免多组配置重复向量化
        embedding_model = str(getattr(cfg_settings, "MODEL_EMBEDDING_NAME", "") or "").strip() or "embedding-default"
        embedding_dim = max(
            1,
            int(getattr(cfg_settings, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
        )
        query_instruction = str(getattr(cfg_settings, "MODEL_EMBEDDING_QUERY_INSTRUCTION", "") or "")
        precomputed_vectors = await resolve_query_dense_vectors_batch(
            queries=[q.query for q in queries],
            model_gateway=active_gateway,
            embedding_model=embedding_model,
            query_instruction=query_instruction,
            expected_dim=embedding_dim,
            max_concurrency=_EVAL_CONCURRENCY_LIMIT,
        )

        raw_bind = db.bind
        session_factory: async_sessionmaker[AsyncSession] | None = (
            async_sessionmaker(raw_bind, expire_on_commit=False, class_=AsyncSession) if isinstance(raw_bind, AsyncEngine) else None
        )

        def _evaluate_response(
            qcase: EvalQueryCase,
            resp: dict[str, Any],
            elapsed_ms: float,
        ) -> tuple[float, float, bool, bool | None, bool, dict[str, Any]]:
            evidences = list(resp.get("evidences") or [])
            meta = dict(resp.get("_meta") or {})
            citations = list(meta.get("citations") or [])
            degraded = bool(meta.get("degraded", False))
            degradation_reasons = [str(r) for r in (meta.get("degradation_reasons") or [])]

            ranked_keys = [doc_uid_to_key.get(str(ev.get("doc_uid") or ""), str(ev.get("doc_uid") or "")) for ev in evidences]
            recall_20 = compute_recall_at_k(ranked_keys, qcase.relevant_doc_grades, k=20)
            ndcg_10 = compute_ndcg_at_k(ranked_keys, qcase.relevant_doc_grades, k=10)

            relevant_set = {k for k, g in qcase.relevant_doc_grades.items() if g > 0}
            cit_hit = any(
                doc_uid_to_key.get(str(cit.get("doc_uid") or ""), "") in relevant_set
                and bool(cit.get("build_uid") or cit.get("active_build_uid"))
                and cit.get("doc_version") is not None
                and cit.get("page_start") is not None
                for cit in citations
            )

            exact_top1_hit: bool | None = None
            if qcase.exact_clause_doc_key is not None:
                if evidences:
                    top_ev = evidences[0]
                    top_key = doc_uid_to_key.get(str(top_ev.get("doc_uid") or ""), "")
                    top_text = f"{top_ev.get('heading_path') or ''} {top_ev.get('content') or ''}"
                    marker_ok = qcase.exact_clause_marker is None or qcase.exact_clause_marker in top_text
                    exact_top1_hit = top_key == qcase.exact_clause_doc_key and marker_ok
                else:
                    exact_top1_hit = False

            diag = {
                "query_id": qcase.query_id,
                "language": qcase.language,
                "recall_at_20": recall_20,
                "ndcg_at_10": ndcg_10,
                "citation_hit": cit_hit,
                "exact_clause_top1_hit": exact_top1_hit,
                "latency_ms": elapsed_ms,
                "degraded": degraded,
                "degradation_reasons": degradation_reasons,
                "retrieval_backend": str(meta.get("retrieval_backend") or ""),
                "top_doc_keys": ranked_keys[:5],
                "stage_latencies_ms": dict(meta.get("stage_latencies_ms") or {}),
            }
            return (recall_20, ndcg_10, cit_hit, exact_top1_hit, degraded, diag)

        config_reports: list[dict[str, Any]] = []
        sem = asyncio.Semaphore(_EVAL_CONCURRENCY_LIMIT)

        for cfg in configs:
            if session_factory is not None and len(queries) > 1:
                if db.in_transaction():
                    await db.rollback()

                async def _run_single_concurrent(
                    qcase: EvalQueryCase,
                    *,
                    target_cfg: EvalOperatorConfig = cfg,
                ) -> tuple[float, float, bool, bool | None, bool, dict[str, Any], float]:
                    vec_entry = precomputed_vectors.get(qcase.query.strip())
                    pre_vec = vec_entry[0] if vec_entry is not None else None
                    pre_deg = vec_entry[1] if vec_entry is not None else None
                    async with sem, session_factory() as task_session:
                        started = time.perf_counter()
                        try:
                            resp = await execute_retrieval(
                                task_session,
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                query=qcase.query,
                                profile=target_cfg.profile,
                                top_k=target_cfg.top_k,
                                authorized_kb_ids=authorized_kb_ids,
                                synonyms=target_cfg.synonyms or None,
                                debug_trace=True,
                                vector_store=vector_store,
                                model_gateway=active_gateway,
                                settings=cfg_settings,
                                precomputed_query_vector=pre_vec,
                                precomputed_embedding_degradation=pre_deg,
                            )
                        finally:
                            if task_session.in_transaction():
                                await task_session.rollback()
                        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
                    r20, n10, ch, ex, deg, diag = _evaluate_response(qcase, resp, elapsed_ms)
                    return (r20, n10, ch, ex, deg, diag, elapsed_ms)

                outcomes = await asyncio.gather(*(_run_single_concurrent(qcase) for qcase in queries))
            else:
                outcomes = []
                for qcase in queries:
                    vec_entry = precomputed_vectors.get(qcase.query.strip())
                    pre_vec = vec_entry[0] if vec_entry is not None else None
                    pre_deg = vec_entry[1] if vec_entry is not None else None
                    started = time.perf_counter()
                    resp = await execute_retrieval(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        query=qcase.query,
                        profile=cfg.profile,
                        top_k=cfg.top_k,
                        authorized_kb_ids=authorized_kb_ids,
                        synonyms=cfg.synonyms or None,
                        debug_trace=True,
                        vector_store=vector_store,
                        model_gateway=active_gateway,
                        settings=cfg_settings,
                        precomputed_query_vector=pre_vec,
                        precomputed_embedding_degradation=pre_deg,
                    )
                    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
                    r20, n10, ch, ex, deg, diag = _evaluate_response(qcase, resp, elapsed_ms)
                    outcomes.append((r20, n10, ch, ex, deg, diag, elapsed_ms))

            latencies_ms = [item[6] for item in outcomes]
            recalls = [item[0] for item in outcomes]
            ndcgs = [item[1] for item in outcomes]
            citation_hits = [item[2] for item in outcomes]
            exact_clause_hits = [item[3] for item in outcomes if item[3] is not None]
            degraded_cases = [qcase.query_id for qcase, item in zip(queries, outcomes, strict=True) if item[4]]
            per_query = [item[5] for item in outcomes]

            total_q = max(1, len(queries))
            mean_recall = round(sum(recalls) / total_q, 6)
            mean_ndcg = round(sum(ndcgs) / total_q, 6)
            cit_rate = round(sum(1 for hit in citation_hits if hit) / total_q, 6)
            exact_rate = round(sum(1 for hit in exact_clause_hits if hit) / len(exact_clause_hits), 6) if exact_clause_hits else 1.0
            config_reports.append(
                {
                    "config_id": cfg.config_id,
                    "profile": cfg.profile,
                    "description": cfg.description,
                    "query_count": len(queries),
                    "recall_at_20": mean_recall,
                    "ndcg_at_10": mean_ndcg,
                    "citation_hit_rate": cit_rate,
                    "exact_clause_top1_hit_rate": exact_rate,
                    "mean_latency_ms": round(sum(latencies_ms) / total_q, 3),
                    "p95_latency_ms": compute_percentile(latencies_ms, 95.0),
                    "p99_latency_ms": compute_percentile(latencies_ms, 99.0),
                    "degraded_cases": degraded_cases,
                    "per_query_diagnostics": per_query,
                },
            )

        return {
            "input_digest": input_digest,
            "corpus_size": len(corpus),
            "query_count": len(queries),
            "configs": config_reports,
        }
    finally:
        if owns_gateway and active_gateway is not None:
            await active_gateway.close()


__all__ = [
    "FROZEN_EVAL_CORPUS",
    "FROZEN_EVAL_QUERIES",
    "EvalCorpusDocument",
    "EvalOperatorConfig",
    "EvalQueryCase",
    "compute_eval_input_digest",
    "compute_ndcg_at_k",
    "compute_percentile",
    "compute_recall_at_k",
    "run_retrieval_evaluation",
]
