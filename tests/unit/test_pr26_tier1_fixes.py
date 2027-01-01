# -*- coding: utf-8 -*-
"""PR26 第一梯队修复回归测试：精排前缀去重、英文断句与空格保留、废止文档规则去重计数。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import select

from app.core.enums import (
    DocReferenceStatus,
    DocRelationType,
    DocumentLifecycleStatus,
    OntologyReviewStatus,
)
from app.db import session as db_session
from app.documents.chunker import _decompose_unit_to_atoms, _render_atoms, chunk_unified_dom
from app.integrations.model_gateway import ModelGatewayClient
from app.models.access import KbAuditLog
from app.models.document import KbDocument
from app.models.lineage import KbDocReference
from app.models.ontology import KbOntologyRule
from app.pipelines.contracts import ChunkRecord, DOMNode, QueryPlan, RecallHit, UnifiedDOM
from app.retrieval.rerank_multihop import (
    _build_rerank_document_text,
    _compute_local_cross_interaction_score,
    rerank_cross_encoder,
)
from app.services.documents.transitions import delete_or_abolish_document
from app.services.vocabulary.rules import create_ontology_rule
from app.utils.uuid_tools import generate_uuid7


def _make_chunk(
    chunk_uid: str,
    *,
    doc_title: str = "ISO/IEC 27001",
    heading_path: str = "ISO/IEC 27001 > 4.2 Access Control",
    raw_text: str = "All API calls must enforce mutual TLS.",
    chunk_text: str | None = None,
) -> ChunkRecord:
    effective_chunk_text = chunk_text if chunk_text is not None else f"{heading_path}\n{raw_text}"
    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id="tenant-pr26",
        kb_id="kb-pr26",
        doc_uid="doc-pr26",
        doc_version=1,
        build_uid="build-pr26",
        chunk_index=0,
        node_id="n-0",
        parent_node_id=None,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=effective_chunk_text,
        raw_text=raw_text,
        page_start=1,
        std_code=None,
        doc_year=None,
        tag_facets=[],
        prov_boxes=[],
        token_count=max(1, len(effective_chunk_text) // 2),
    )


def test_build_rerank_document_text_deduplicates_title_and_heading() -> None:
    """精排文本应优先使用 raw_text，且 title/heading 仅拼接一次；raw_text 为空时安全去重回退。"""
    chunk_with_raw = _make_chunk("c1")
    text_with_raw = _build_rerank_document_text(chunk_with_raw)
    assert text_with_raw == "ISO/IEC 27001 > 4.2 Access Control\nAll API calls must enforce mutual TLS."
    assert text_with_raw.count("ISO/IEC 27001") == 1
    assert text_with_raw.count("4.2 Access Control") == 1

    chunk_separate_title = _make_chunk(
        "c2",
        doc_title="Security Manual",
        heading_path="Chapter 4 > Access",
        raw_text="Rotate signing keys every 90 days.",
    )
    text_separate = _build_rerank_document_text(chunk_separate_title)
    assert text_separate == "Security Manual Chapter 4 > Access\nRotate signing keys every 90 days."
    assert text_separate.count("Security Manual") == 1
    assert text_separate.count("Chapter 4 > Access") == 1

    chunk_no_raw = _make_chunk(
        "c3",
        doc_title="Security Manual",
        heading_path="Chapter 4 > Access",
        raw_text="",
        chunk_text="Security Manual Chapter 4 > Access\nRotate signing keys every 90 days.",
    )
    text_no_raw = _build_rerank_document_text(chunk_no_raw)
    assert text_no_raw == "Security Manual Chapter 4 > Access\nRotate signing keys every 90 days."
    assert text_no_raw.count("Security Manual") == 1

    chunk_prefix_partial = _make_chunk(
        "c4",
        doc_title="Security Manual",
        heading_path="Chapter 4 > Access",
        raw_text="",
        chunk_text="Chapter 4 > Access\nRotate signing keys every 90 days.",
    )
    text_partial = _build_rerank_document_text(chunk_prefix_partial)
    assert text_partial == "Security Manual\nChapter 4 > Access\nRotate signing keys every 90 days."
    assert text_partial.count("Chapter 4 > Access") == 1

    chunk_empty_meta = _make_chunk("c5", doc_title="", heading_path="", raw_text="Plain body only.")
    assert _build_rerank_document_text(chunk_empty_meta) == "Plain body only."


def test_rerank_cross_encoder_and_local_score_avoid_duplicate_prefix() -> None:
    """远端 /v1/rerank 载荷与本地交叉交互精排均不得重复拼接 doc_title/heading_path。"""
    chunk = _make_chunk(
        "c-dedup",
        doc_title="RAG Evaluation Guide",
        heading_path="RAG Evaluation Guide > 3.1 Rerank",
        raw_text="Use cross encoders on deduplicated evidence passages.",
    )
    hit = RecallHit(chunk=chunk, score=0.5, channel="dbsf")
    observed_docs: list[str] = []

    class _CaptureGateway(ModelGatewayClient):
        def __init__(self) -> None:
            super().__init__(base_url="http://capture-rerank.local")

        async def post_json(self, path: str, *, payload: dict[str, Any], timeout_seconds: float | None = None) -> dict[str, Any]:
            del path, timeout_seconds
            observed_docs.extend(str(doc) for doc in payload["documents"])
            return {"results": [{"index": 0, "relevance_score": 0.91}]}

    asyncio.run(
        rerank_cross_encoder(
            QueryPlan(raw_query="deduplicated evidence passages", expanded_terms=[]),
            [hit],
            limit=5,
            model_gateway=_CaptureGateway(),
        ),
    )
    assert len(observed_docs) == 1
    assert observed_docs[0].count("RAG Evaluation Guide") == 1
    assert observed_docs[0].count("3.1 Rerank") == 1
    assert "Use cross encoders on deduplicated evidence passages." in observed_docs[0]

    # 本地交叉交互打分应基于去重文本：查询跨 heading 与 body 边界仍命中近邻二元组
    local_score = _compute_local_cross_interaction_score(
        QueryPlan(raw_query="Rerank Use cross encoders", expanded_terms=[]),
        hit,
    )
    assert local_score > hit.score + 0.4


def test_chunker_english_sentence_splitting_and_separator_preservation() -> None:
    """英文与中英混排段落应识别句号边界，保护缩写/小数/版本号/编号，并保留空格避免词粘连。"""
    node = DOMNode(node_id="n-en", parent_id=None, kind="paragraph", title="", text="", level=1, page_no=1, bbox=[0, 0, 1000, 1000])

    sample = (
        "Dr. Smith tested v1.21.0 with threshold 4.2 against Fig. 3 (e.g. latency spikes). "
        "Mr. Lee confirmed in 2024. The system stays stable under load! "
        "1. First item explains retries. 2. Second item explains backoff (2025). "
        "最终结果在中文说明中保持完整。Next sentence starts in English."
    )
    atoms = _decompose_unit_to_atoms(node, sample, max_atom_tokens=28)
    texts = [a.text for a in atoms]

    # 缩写、小数、版本号与列表编号不得被误拆
    assert any("Dr. Smith" in t for t in texts)
    assert any("v1.21.0" in t for t in texts)
    assert any("4.2" in t for t in texts)
    assert any("Fig. 3" in t for t in texts)
    assert any("e.g." in t for t in texts)
    assert any("Mr. Lee" in t for t in texts)
    assert any("1. First item" in t for t in texts)
    assert any("2. Second item" in t for t in texts)

    # 真实英文句末与右括号后句末必须正确断句
    assert any(t.endswith("(e.g. latency spikes).") for t in texts)
    assert any(t.endswith("in 2024.") for t in texts)
    assert any(t.startswith("The system stays stable") for t in texts)
    assert any(t.startswith("Next sentence starts in English.") for t in texts)

    rendered, rendered_nodes = _render_atoms(atoms)
    assert rendered_nodes == [node]
    assert "spikes). Mr. Lee" in rendered
    assert "2024. The system" in rendered
    assert "load! 1. First" in rendered
    assert "(2025). 最终结果" in rendered
    assert "保持完整。Next sentence" in rendered
    assert ".Mr." not in rendered
    assert ".The" not in rendered


def test_chunker_english_long_unpunctuated_and_subclause_spaces() -> None:
    """超长无标点英文应在词边界切分并保留空格；英文逗号切分不得粘连词。"""
    node = DOMNode(node_id="n-long", parent_id=None, kind="paragraph", title="", text="", level=1, page_no=1, bbox=[0, 0, 1000, 1000])
    comma_text = (
        "Alpha service validates incoming request headers carefully, "
        "checks tenant authorization scopes against policy records, "
        "applies rate limit policies consistently across regions, "
        "verifies cryptographic signatures on all gateway tokens, "
        "enforces bounded retry budgets during transient outages, "
        "and records structured audit trails for compliance review"
    )
    comma_atoms = _decompose_unit_to_atoms(node, comma_text, max_atom_tokens=24)
    assert len(comma_atoms) > 1
    rendered_comma, _ = _render_atoms(comma_atoms)
    assert ", checks" in rendered_comma
    assert ", applies" in rendered_comma
    assert ",checks" not in rendered_comma

    unpunctuated = " ".join(f"token{i:03d}" for i in range(60))
    long_atoms = _decompose_unit_to_atoms(node, unpunctuated, max_atom_tokens=24)
    assert len(long_atoms) > 1
    assert all(not a.text.startswith(" ") and not a.text.endswith(" ") for a in long_atoms)
    rendered_long, _ = _render_atoms(long_atoms)
    assert rendered_long == unpunctuated

    dom = UnifiedDOM(
        doc_title="English Spec",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(node_id="h-1", parent_id=None, kind="heading", title="1 Overview", text="1 Overview", level=1, page_no=1, bbox=[0, 0, 1000, 100]),
            DOMNode(
                node_id="p-1",
                parent_id="h-1",
                kind="paragraph",
                title="",
                text=(
                    "First sentence describes version v1.21.0 behavior clearly. "
                    "Second sentence describes e.g. retry limits and Fig. 2 layout. "
                    "Third sentence verifies Dr. Chen's benchmark from 2024. "
                    "Fourth sentence ensures clean chunk boundaries without glued words. "
                    "Fifth sentence verifies English punctuation handling across windows. "
                    "Sixth sentence validates graceful handling of Mr. Patel's notes. "
                    "Seventh sentence keeps decimal threshold 3.14 intact inside one atom. "
                    "Eighth sentence checks bilingual recovery rules for enterprise clusters. "
                    "Ninth sentence measures token budgets with deduplicated headings cleanly. "
                    "Tenth sentence concludes the evaluation paragraph with clear spacing."
                ),
                level=1,
                page_no=1,
                bbox=[0, 100, 1000, 400],
            ),
        ],
    )
    chunks = chunk_unified_dom(
        dom,
        tenant_id="tenant-pr26",
        kb_id="kb-pr26",
        doc_uid="doc-en",
        doc_version=1,
        build_uid="build-en",
        target_tokens=55,
    )
    assert len(chunks) >= 2
    joined = " ".join(c.raw_text for c in chunks)
    assert "v1.21.0" in joined
    assert "3.14" in joined
    assert "behavior clearly. Second" in joined or ("behavior clearly." in chunks[0].raw_text and chunks[1].raw_text.startswith("Second"))
    assert ".Second" not in joined
    assert ".Third" not in joined


def test_delete_or_abolish_reports_accurate_deactivated_rule_count_and_audit(isolated_db: Path) -> None:
    """废止主文档并级联修订单时，deactivated_rule_count 与审计日志必须准确统计主文档+级联文档规则总数。"""
    del isolated_db

    async def _run() -> None:
        now = datetime(2026, 12, 31, 12, 0, 0)  # noqa: DTZ001
        now_ts = int(now.timestamp())
        doc_main = generate_uuid7()
        doc_amend = generate_uuid7()

        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocument(
                    doc_uid=doc_main,
                    tenant_id="t-pr26",
                    kb_id="kb-pr26",
                    title="主规范.md",
                    mime_type="text/markdown",
                    doc_sha256="1" * 64,
                    latest_version=1,
                    active_version=1,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    raw_object_key="raw/main.md",
                    revision=1,
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                ),
            )
            db.add(
                KbDocument(
                    doc_uid=doc_amend,
                    tenant_id="t-pr26",
                    kb_id="kb-pr26",
                    title="修订单.md",
                    mime_type="text/markdown",
                    doc_sha256="2" * 64,
                    latest_version=1,
                    active_version=1,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    raw_object_key="raw/amend.md",
                    revision=1,
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                ),
            )
            db.add(
                KbDocReference(
                    tenant_id="t-pr26",
                    kb_id="kb-pr26",
                    src_doc_uid=doc_amend,
                    dst_doc_uid=doc_main,
                    rel_type=DocRelationType.AMENDS.value,
                    ref_status=DocReferenceStatus.ACTIVE.value,
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                ),
            )
            await create_ontology_rule(
                db,
                rule_uid=generate_uuid7(),
                tenant_id="t-pr26",
                kb_id="kb-pr26",
                doc_uid=doc_main,
                doc_version=1,
                build_uid=generate_uuid7(),
                node_id="n-main",
                subject_ref="device:main",
                predicate="requires",
                target_concept_uid="c-main",
                all_of_json=[],
                except_if_json=[],
                evidence_refs_json=["ev-main"],
                review_status=OntologyReviewStatus.ENFORCED.value,
                valid_from=now,
                valid_to=None,
                system_from=now,
                auto_commit=False,
            )
            await create_ontology_rule(
                db,
                rule_uid=generate_uuid7(),
                tenant_id="t-pr26",
                kb_id="kb-pr26",
                doc_uid=doc_amend,
                doc_version=1,
                build_uid=generate_uuid7(),
                node_id="n-amend",
                subject_ref="device:amend",
                predicate="requires",
                target_concept_uid="c-amend",
                all_of_json=[],
                except_if_json=[],
                evidence_refs_json=["ev-amend"],
                review_status=OntologyReviewStatus.ENFORCED.value,
                valid_from=now,
                valid_to=None,
                system_from=now,
                auto_commit=False,
            )
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            res = await delete_or_abolish_document(
                db,
                tenant_id="t-pr26",
                kb_id="kb-pr26",
                doc_uid=doc_main,
                target_status=DocumentLifecycleStatus.ABOLISHED,
                actor="admin-pr26",
                is_admin=True,
                reason="新版正式废止并级联修订单",
                superseded_by_doc_uid=generate_uuid7(),
                clock=lambda: now + timedelta(seconds=10),
            )
            assert res.applied is True
            assert res.data is not None
            assert res.data.cascaded_doc_uids == (doc_amend,)
            assert res.data.deactivated_rule_count == 2

        async with db_session.AsyncSessionLocal() as verify_db:
            rules = list(
                (await verify_db.execute(select(KbOntologyRule).where(KbOntologyRule.tenant_id == "t-pr26"))).scalars().all(),
            )
            assert len(rules) == 2
            assert all(r.review_status == OntologyReviewStatus.SUPERSEDED.value and r.system_to is not None for r in rules)

            audit = (
                await verify_db.execute(
                    select(KbAuditLog).where(
                        KbAuditLog.tenant_id == "t-pr26",
                        KbAuditLog.command == "delete_or_abolish_document",
                        KbAuditLog.resource_uid == doc_main,
                    ),
                )
            ).scalar_one()
            assert audit.after_state_json["deactivated_rule_count"] == 2

    asyncio.run(_run())
