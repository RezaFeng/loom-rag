# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:00:00
# @Author  : yangyuexiong
# @File    : test_pr01_domain_contracts_and_baseline.py
"""PR01 全量十条验收条件（PR01-AC01 至 PR01-AC10）自动化验证测试套件。"""

import base64
import io
import itertools
import json
import math
import re
import sqlite3
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pikepdf
import pypdfium2 as pdfium
import pytest
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.domain_contracts import (
    ALL_STATE_COMMAND_SPECS,
    ALL_TABLE_OWNERSHIP,
    AUXILIARY_STATE_COMMAND_SPECS,
    CANONICAL_DOMAINS,
    CANONICAL_ONTOLOGY_VERIFY_VERDICTS,
    COMMAND_TRANSITION_SPECS,
    CONSOLE_BUSINESS_MODULES,
    CONSOLE_NAV_ROUTE_DOMAIN_MAP,
    CURRENT_TABLE_OWNERSHIP,
    DOMAIN_SPECS,
    MANDATORY_AUDITED_COMMANDS,
    MANDATORY_COMMAND_GUARDS,
    MCP_DISCOVERY_TOOLS,
    MCP_DOCUMENT_TOOLS,
    MCP_FORBIDDEN_TOOLS,
    MCP_PLANNED_VERIFICATION_TOOLS,
    MCP_REGISTERED_TOOLS,
    MCP_TARGET_TOOLS,
    PLANNED_TABLE_OWNERSHIP,
    POISON_CRASH_THRESHOLD,
    RETIRED_IN_PR03_TABLES,
    STATE_MACHINES,
    derive_legacy_document_ingest_status,
    evaluate_due_retry_enqueue_contract,
    evaluate_reclaim_attempt_contract,
    evaluate_state_transition,
    format_isolated_docpack_key,
    format_isolated_parquet_key,
    is_valid_state_transition,
    resolve_table_owner,
    validate_domain_contract_registry,
)
from app.core.enums import (
    AuthMode,
    BuildStatus,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    DomainName,
    IngestOutcome,
    IngestRunStatus,
    OntologyReviewStatus,
    OutboxTargetStatus,
    ReleaseStatus,
    TransitionConflictKind,
    TransitionPermission,
)
from app.models.base import CustomBaseModel
from app.models.document import KbDocBuild
from app.schemas.document import DocumentSubmitOut, IngestRunCancelOut, IngestRunOut
from app.schemas.mcp import (
    JsonRpcRequest,
    McpReadArgs,
    McpSearchArgs,
    McpToolCallParams,
    get_mcp_tool_descriptors,
)
from app.schemas.retrieval import DifyRetrievalIn, DifyRetrievalOut, RetrieveIn, RetrieveOut
from tests.fixtures.pr01_baseline import (
    BASELINE_AUTHORIZED_KB_ID,
    BASELINE_BRAVO_CLIENT_DOC_ID,
    BASELINE_BRAVO_TITLE,
    BASELINE_MD_CLIENT_DOC_ID,
    BASELINE_MD_TITLE,
    BASELINE_PDF_CLIENT_DOC_ID,
    BASELINE_PDF_MEDIABOX,
    BASELINE_PDF_PAGES,
    BASELINE_PDF_TITLE,
    BASELINE_TENANT_ID,
    BASELINE_UNAUTHORIZED_KB_ID,
    build_baseline_native_chinese_pdf_bytes,
    build_broken_tounicode_chinese_pdf_bytes,
    build_right_edge_overflow_chinese_pdf_bytes,
    build_scanned_chinese_pdf_bytes,
    load_baseline_bravo_markdown,
    load_baseline_markdown_v1,
    load_baseline_markdown_v2,
    load_baseline_native_chinese_pdf_bytes,
    load_expected_evidence,
    load_protocol_examples,
)
from tests.ingest_support import create_ingest_app

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_baseline_settings() -> BaseConfig:
    """构造离线可重复的 PR01 基线测试配置（启用服务端 SERVICE_TOKEN 凭据鉴权）。"""
    return BaseConfig(
        ENV="test",
        SECRET_KEY="pr01-baseline-test-secret",
        MCP_CURSOR_SECRET="pr01-baseline-cursor-hmac-secret",
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_SERVICE_CREDENTIALS_JSON=json.dumps(
            {
                "tok-alpha": {
                    "tenant_id": BASELINE_TENANT_ID,
                    "kb_id": BASELINE_AUTHORIZED_KB_ID,
                    "authorized_kb_ids": [BASELINE_AUTHORIZED_KB_ID],
                },
                "tok-bravo": {
                    "tenant_id": BASELINE_TENANT_ID,
                    "kb_id": BASELINE_UNAUTHORIZED_KB_ID,
                    "authorized_kb_ids": [BASELINE_UNAUTHORIZED_KB_ID],
                },
                "tok-dual": {
                    "tenant_id": BASELINE_TENANT_ID,
                    "kb_id": BASELINE_AUTHORIZED_KB_ID,
                    "authorized_kb_ids": [
                        BASELINE_AUTHORIZED_KB_ID,
                        BASELINE_UNAUTHORIZED_KB_ID,
                    ],
                },
            },
        ),
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
        KB_VISION_PROVIDERS=[],
        VISION_LOCAL_OCR_ENABLED=False,
    )


def _scope_headers(
    *,
    bearer_credential: str,
    kb_id: str | None = None,
) -> dict[str, str]:
    """构造基于服务端绑定凭据的鉴权请求头（可选指定目标 X-KB-ID 用于跨库或越权测试）。"""
    headers = {
        "Authorization": f"Bearer {bearer_credential}",
    }
    if kb_id is not None:
        headers["X-KB-ID"] = kb_id
    return headers


def _mcp_rpc(
    client: TestClient,
    *,
    headers: dict[str, str],
    method: str,
    params: dict[str, Any] | None = None,
    req_id: int = 1,
) -> dict[str, Any]:
    """发送标准 MCP Streamable HTTP JSON-RPC 2.0 请求。"""
    payload: dict[str, Any] = {
        "jsonrpc": "2.0",
        "method": method,
        "id": req_id,
    }
    if params is not None:
        payload["params"] = params
    response = client.post("/mcp", headers=headers, json=payload)
    assert response.status_code == 200
    return response.json()


def _index_citations_by_ref_id(citations: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """将 _meta.citations 列表按 ref_id 索引为 ref_id -> citation 映射。"""
    return {str(item["ref_id"]): item for item in citations if isinstance(item, dict) and item.get("ref_id")}


def _assert_upgraded_evidence_citations(
    evidences: list[dict[str, Any]],
    citations_by_ref: dict[str, dict[str, Any]],
    *,
    expected_phrase: str,
    expected_doc_uid: str,
    expected_version: int,
    expected_build_uid: str,
) -> None:
    """严格校验升级后命中目标短语的每条证据都携带完整且精确的 doc_uid、doc_version 与 build_uid。"""
    changed_hits = [hit for hit in evidences if expected_phrase in str(hit.get("content", ""))]
    assert changed_hits, f"未在检索证据中命中预期升级短语: {expected_phrase!r}"
    for hit in changed_hits:
        ref_id = str(hit["ref_id"])
        assert ref_id in citations_by_ref, f"证据 {ref_id} 缺少对应引用条目"
        citation = citations_by_ref[ref_id]
        assert citation["doc_uid"] == expected_doc_uid
        assert citation["doc_version"] == expected_version
        assert citation["build_uid"] == expected_build_uid


def _assert_mcp_tool_registration_contract(registered_names: set[str]) -> None:
    """校验已注册 MCP 工具集与权威契约 MCP_REGISTERED_TOOLS / MCP_TARGET_TOOLS 严格一致且不含禁用工具。"""
    assert registered_names == MCP_REGISTERED_TOOLS, f"MCP 工具注册集合偏离权威契约: actual={sorted(registered_names)}, expected={sorted(MCP_REGISTERED_TOOLS)}"
    assert registered_names.issubset(MCP_TARGET_TOOLS), f"存在未声明在 MCP_TARGET_TOOLS 中的越界工具: {sorted(registered_names - MCP_TARGET_TOOLS)}"
    assert registered_names.isdisjoint(MCP_FORBIDDEN_TOOLS), f"注册了已废止的禁用 MCP 工具: {sorted(registered_names & MCP_FORBIDDEN_TOOLS)}"


def _inspect_pdf_page_bounds_and_phrase_ink(
    pdf_bytes: bytes,
    *,
    page_idx: int,
    target_phrase: str,
    margin_pt: float = 36.0,
    render_scale: float = 2.0,
) -> tuple[list[tuple[int, str, tuple[float, float, float, float]]], list[tuple[str, int]]]:
    """独立使用 pypdfium2 检查指定页全部字符坐标是否落在可见页框内，并逐字核对目标短语实际渲染的墨迹像素。"""
    pdf_doc = pdfium.PdfDocument(pdf_bytes)
    try:
        page = pdf_doc[page_idx]
        width, height = page.get_size()
        tp = page.get_textpage()
        full_text = tp.get_text_range()
        rendered_gray = np.array(page.render(scale=render_scale).to_pil().convert("L"))

        out_of_bounds: list[tuple[int, str, tuple[float, float, float, float]]] = []
        for idx in range(tp.count_chars()):
            ch = tp.get_text_range(idx, 1)
            if ch in {"\r", "\n", " "}:
                continue
            left, bottom, right, top = tp.get_charbox(idx)
            if left < margin_pt or bottom < margin_pt or right > width - margin_pt or top > height - margin_pt:
                out_of_bounds.append((idx, ch, (round(left, 2), round(bottom, 2), round(right, 2), round(top, 2))))

        phrase_start = full_text.find(target_phrase)
        assert phrase_start >= 0, f"第 {page_idx + 1} 页未提取到目标短语 {target_phrase!r} (实际文本: {full_text!r})"

        phrase_char_ink: list[tuple[str, int]] = []
        for char_idx in range(phrase_start, phrase_start + len(target_phrase)):
            ch = tp.get_text_range(char_idx, 1)
            left, bottom, right, top = tp.get_charbox(char_idx)
            if right > width or left < 0 or bottom < 0 or top > height:
                phrase_char_ink.append((ch, 0))
                continue
            px_left = max(0, math.floor(left * render_scale) - 1)
            px_right = min(rendered_gray.shape[1], math.ceil(right * render_scale) + 1)
            px_top = max(0, math.floor((height - top) * render_scale) - 1)
            px_bottom = min(rendered_gray.shape[0], math.ceil((height - bottom) * render_scale) + 1)
            crop = rendered_gray[px_top:px_bottom, px_left:px_right]
            dark_pixels = int((crop < 245).sum()) if crop.size > 0 else 0
            phrase_char_ink.append((ch, dark_pixels))

        return out_of_bounds, phrase_char_ink
    finally:
        pdf_doc.close()


def test_pr01_ac01_console_navigation_domain_mapping_and_chat_removal() -> None:
    """PR01-AC01：验证五大业务模块与前端导航路由/后端业务域归属一致，且内置问答路由与会话表均已移除。"""
    assert len(CONSOLE_BUSINESS_MODULES) == 5
    expected_routes = ("home", "kb", "retrieval", "ontology", "integrations", "monitor")
    assert tuple(CONSOLE_NAV_ROUTE_DOMAIN_MAP.keys()) == expected_routes
    for route, domains in CONSOLE_NAV_ROUTE_DOMAIN_MAP.items():
        assert domains, f"导航路由 {route} 缺少对应后端业务域"
        for domain in domains:
            assert domain in DOMAIN_SPECS

    app_tsx = (REPO_ROOT / "web" / "src" / "App.tsx").read_text(encoding="utf-8")
    nav_match = re.search(r"VALID_NAV_SECTIONS\s*:\s*NavSection\[\]\s*=\s*\[([^\]]+)\]", app_tsx)
    assert nav_match is not None, "未能从 web/src/App.tsx 解析 VALID_NAV_SECTIONS"
    app_routes = tuple(re.findall(r"'([^']+)'", nav_match.group(1)))
    assert app_routes == expected_routes
    assert "chat" not in app_routes

    shell_tsx = (REPO_ROOT / "web" / "src" / "components" / "layout" / "AppShell.tsx").read_text(encoding="utf-8")
    shell_keys = tuple(re.findall(r"key:\s*'([^']+)'", shell_tsx))
    assert shell_keys == expected_routes

    registered_tables = set(CustomBaseModel.metadata.tables.keys())
    assert "kb_chat_sessions" not in registered_tables
    assert "kb_chat_turns" not in registered_tables


def test_pr01_ac02_nine_business_domains_and_exclusive_table_ownership() -> None:
    """PR01-AC02：验证九大规范业务域定义完备、只读域零写表且现存与规划表所有权互斥。"""
    assert len(CANONICAL_DOMAINS) == 9
    assert set(DOMAIN_SPECS.keys()) == set(CANONICAL_DOMAINS)

    evidence_spec = DOMAIN_SPECS[DomainName.EVIDENCE]
    assert evidence_spec.read_only is True
    assert evidence_spec.owned_current_tables == ()
    assert evidence_spec.planned_tables == ()
    assert evidence_spec.exclusive_commands == ()

    overlap = set(CURRENT_TABLE_OWNERSHIP.keys()) & set(PLANNED_TABLE_OWNERSHIP.keys())
    assert not overlap, f"现存表与规划表存在命名重叠: {sorted(overlap)}"
    assert len(CURRENT_TABLE_OWNERSHIP) == 28
    assert CURRENT_TABLE_OWNERSHIP["kb_raw_objects"] == DomainName.DOCUMENTS
    assert len(PLANNED_TABLE_OWNERSHIP) == 0
    assert len(ALL_TABLE_OWNERSHIP) == len(CURRENT_TABLE_OWNERSHIP) + len(PLANNED_TABLE_OWNERSHIP)

    assert resolve_table_owner("kb_documents") == DomainName.DOCUMENTS
    assert resolve_table_owner("kb_bulk_admissions") == DomainName.INGESTION
    assert resolve_table_owner("kb_ingest_runs") == DomainName.INGESTION
    assert resolve_table_owner("kb_doc_builds") == DomainName.PUBLICATION
    assert resolve_table_owner("kb_bindings") == DomainName.RELEASES
    assert resolve_table_owner("kb_credentials") == DomainName.ACCESS
    assert resolve_table_owner("kb_directories") == DomainName.CATALOG
    assert resolve_table_owner("kb_qos_policies") == DomainName.OPERATIONS
    assert resolve_table_owner("kb_ontology_processes") == DomainName.VOCABULARY
    assert resolve_table_owner("kb_ontology_rules") == DomainName.VOCABULARY
    assert resolve_table_owner("kb_ontology_audits") == DomainName.VOCABULARY
    assert resolve_table_owner("kb_ontology_golden_cases") == DomainName.VOCABULARY
    assert resolve_table_owner("kb_nonexistent") is None

    # 确认需于 PR03 清理合并的 3 张旧表均已登记在退场清单中且不再属于现存归属表
    assert set(RETIRED_IN_PR03_TABLES.keys()) == {
        "kb_pending_lineage_tombstones",
        "kb_canonical_tags",
        "kb_assertions",
    }
    assert not (set(RETIRED_IN_PR03_TABLES.keys()) & set(CURRENT_TABLE_OWNERSHIP.keys()))
    assert all(exit_pr == "PR03" for exit_pr in RETIRED_IN_PR03_TABLES.values())


def test_pr01_ac03_six_state_machines_bidirectional_edge_coverage_and_commands() -> None:
    """PR01-AC03：双向核对六类状态图与命令边覆盖、终态不可逆、死信受审计重开与兼容状态派生。"""
    expected_machines = {
        "document_lifecycle",
        "ingest_run",
        "build",
        "release",
        "outbox_target",
        "ontology_review",
    }
    assert set(STATE_MACHINES.keys()) == expected_machines
    assert len(COMMAND_TRANSITION_SPECS) == 12
    assert len(AUXILIARY_STATE_COMMAND_SPECS) == 4
    assert len(ALL_STATE_COMMAND_SPECS) == 16
    assert validate_domain_contract_registry() == []

    # 1. 文档业务生命周期：合法路径与防复活/删除不可逆检查
    assert is_valid_state_transition("document_lifecycle", DocumentLifecycleStatus.DRAFT.value, DocumentLifecycleStatus.ACTIVE.value)
    assert is_valid_state_transition("document_lifecycle", DocumentLifecycleStatus.DRAFT.value, DocumentLifecycleStatus.PENDING_EFFECTIVE.value)
    assert is_valid_state_transition("document_lifecycle", DocumentLifecycleStatus.ACTIVE.value, DocumentLifecycleStatus.SUPERSEDED_CASCADE.value)
    assert is_valid_state_transition("document_lifecycle", DocumentLifecycleStatus.ABOLISHED.value, DocumentLifecycleStatus.DELETED.value)
    assert not is_valid_state_transition("document_lifecycle", DocumentLifecycleStatus.DELETED.value, DocumentLifecycleStatus.ACTIVE.value)
    assert not is_valid_state_transition("document_lifecycle", DocumentLifecycleStatus.ABOLISHED.value, DocumentLifecycleStatus.ACTIVE.value)

    # 2. 入库任务：第四次失联直接由 RUNNING -> POISONED；RETRY_WAIT 不存在无主 -> POISONED 边
    assert is_valid_state_transition("ingest_run", IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value)
    assert is_valid_state_transition("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.RETRY_WAIT.value)
    assert is_valid_state_transition("ingest_run", IngestRunStatus.RETRY_WAIT.value, IngestRunStatus.QUEUED.value)
    assert is_valid_state_transition("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.POISONED.value)
    assert not is_valid_state_transition("ingest_run", IngestRunStatus.RETRY_WAIT.value, IngestRunStatus.POISONED.value)
    assert not is_valid_state_transition("ingest_run", IngestRunStatus.QUEUED.value, IngestRunStatus.SUCCEEDED.value)
    assert not is_valid_state_transition("ingest_run", IngestRunStatus.SUCCEEDED.value, IngestRunStatus.CANCELLED.value)
    assert not is_valid_state_transition("ingest_run", IngestRunStatus.POISONED.value, IngestRunStatus.QUEUED.value)

    # 3. 构建状态机：严禁跳过 VERIFIED 直接发布，终态不可逆
    assert is_valid_state_transition("build", BuildStatus.STAGING.value, BuildStatus.INDEXING.value)
    assert is_valid_state_transition("build", BuildStatus.INDEXING.value, BuildStatus.VERIFIED.value)
    assert is_valid_state_transition("build", BuildStatus.VERIFIED.value, BuildStatus.PUBLISHED.value)
    assert is_valid_state_transition("build", BuildStatus.PUBLISHED.value, BuildStatus.RETIRED.value)
    assert not is_valid_state_transition("build", BuildStatus.STAGING.value, BuildStatus.PUBLISHED.value)
    assert not is_valid_state_transition("build", BuildStatus.INDEXING.value, BuildStatus.PUBLISHED.value)
    assert not is_valid_state_transition("build", BuildStatus.DISCARDED.value, BuildStatus.PUBLISHED.value)

    # 4. 方案发布与 5. 发件箱（死信默认拒绝，仅 allow_audited=True 放行）与 6. 本体审核
    assert is_valid_state_transition("release", ReleaseStatus.DRAFT.value, ReleaseStatus.PUBLISHED.value)
    assert is_valid_state_transition("release", ReleaseStatus.PUBLISHED.value, ReleaseStatus.DEPRECATED.value)
    assert not is_valid_state_transition("release", ReleaseStatus.DEPRECATED.value, ReleaseStatus.PUBLISHED.value)

    assert evaluate_state_transition("outbox_target", OutboxTargetStatus.PENDING.value, OutboxTargetStatus.IN_FLIGHT.value) == TransitionPermission.ALLOWED
    assert (
        evaluate_state_transition("outbox_target", OutboxTargetStatus.DEAD.value, OutboxTargetStatus.PENDING.value)
        == TransitionPermission.REQUIRES_AUDITED_COMMAND
    )
    assert evaluate_state_transition("outbox_target", OutboxTargetStatus.DELIVERED.value, OutboxTargetStatus.PENDING.value) == TransitionPermission.FORBIDDEN
    assert not is_valid_state_transition("outbox_target", OutboxTargetStatus.DEAD.value, OutboxTargetStatus.PENDING.value)
    assert is_valid_state_transition("outbox_target", OutboxTargetStatus.DEAD.value, OutboxTargetStatus.PENDING.value, allow_audited=True)
    assert not is_valid_state_transition("outbox_target", OutboxTargetStatus.DELIVERED.value, OutboxTargetStatus.PENDING.value, allow_audited=True)

    assert is_valid_state_transition("ontology_review", OntologyReviewStatus.ADVISORY.value, OntologyReviewStatus.ENFORCED.value)
    assert is_valid_state_transition("ontology_review", OntologyReviewStatus.ENFORCED.value, OntologyReviewStatus.ADVISORY.value)
    assert is_valid_state_transition("ontology_review", OntologyReviewStatus.ENFORCED.value, OntologyReviewStatus.SUPERSEDED.value)
    assert is_valid_state_transition("ontology_review", OntologyReviewStatus.ADVISORY.value, OntologyReviewStatus.REJECTED.value)
    assert not is_valid_state_transition("ontology_review", OntologyReviewStatus.REJECTED.value, OntologyReviewStatus.ENFORCED.value)
    assert not is_valid_state_transition("ontology_review", OntologyReviewStatus.SUPERSEDED.value, OntologyReviewStatus.ADVISORY.value)

    # 双向反例 1：向 ingest_run 注入无主幽灵边 RETRY_WAIT -> POISONED，校验器必须检出“缺少获授权命令覆盖”
    ingest_sm = STATE_MACHINES["ingest_run"]
    mutated_transitions = dict(ingest_sm.transitions)
    mutated_transitions[IngestRunStatus.RETRY_WAIT.value] = mutated_transitions[IngestRunStatus.RETRY_WAIT.value] | frozenset(
        {IngestRunStatus.POISONED.value},
    )
    orphan_edge_machines = {
        **STATE_MACHINES,
        "ingest_run": replace(ingest_sm, transitions=mutated_transitions),
    }
    orphan_errors = validate_domain_contract_registry(machines=orphan_edge_machines)
    assert any("RETRY_WAIT -> POISONED" in err and "缺少" in err for err in orphan_errors), f"未捕获无主幽灵边: {orphan_errors}"

    # 双向反例 2：删去 enqueue_due_retry 的 RETRY_WAIT -> QUEUED 边，校验器必须检出核心状态机缺口
    command_map = {spec.command: spec for spec in COMMAND_TRANSITION_SPECS}
    stripped_enqueue = replace(
        command_map["enqueue_due_retry"],
        state_transitions=(("outbox_target", "*", OutboxTargetStatus.PENDING.value),),
    )
    missing_cmd_edge_errors = validate_domain_contract_registry(
        commands=[stripped_enqueue if c.command == "enqueue_due_retry" else c for c in COMMAND_TRANSITION_SPECS],
    )
    assert any("RETRY_WAIT -> QUEUED" in err for err in missing_cmd_edge_errors), f"未捕获缺失命令覆盖边: {missing_cmd_edge_errors}"

    # 双向反例 3：缺失参与域、缺少 requires_audit=True 或声明非法状态边均必须报错
    broken_accept = replace(
        command_map["accept_submission"],
        participating_domains=tuple(d for d in command_map["accept_submission"].participating_domains if d != DomainName.PUBLICATION),
    )
    accept_errors = validate_domain_contract_registry(
        commands=[broken_accept if c.command == "accept_submission" else c for c in COMMAND_TRANSITION_SPECS],
    )
    assert any("publication" in err for err in accept_errors)

    broken_replay = replace(command_map["replay_dead_outbox_target"], requires_audit=False)
    replay_errors = validate_domain_contract_registry(
        commands=[broken_replay if c.command == "replay_dead_outbox_target" else c for c in COMMAND_TRANSITION_SPECS],
    )
    assert any("requires_audit=True" in err for err in replay_errors)

    illegal_edge_cmd = replace(
        command_map["verify_build_index"],
        state_transitions=(("build", BuildStatus.STAGING.value, BuildStatus.PUBLISHED.value),),
    )
    edge_errors = validate_domain_contract_registry(
        commands=[illegal_edge_cmd if c.command == "verify_build_index" else c for c in COMMAND_TRANSITION_SPECS],
    )
    assert any("非法状态转换" in err for err in edge_errors)

    # 双向反例 4：终态禁止出现在 audited_reopen_transitions 中（如 SUCCEEDED -> QUEUED）
    terminal_reopen_machines = {
        **STATE_MACHINES,
        "ingest_run": replace(
            ingest_sm,
            audited_reopen_transitions={IngestRunStatus.SUCCEEDED.value: frozenset({IngestRunStatus.QUEUED.value})},
        ),
    }
    terminal_reopen_errors = validate_domain_contract_registry(machines=terminal_reopen_machines)
    assert any("audited_reopen_transitions" in err and IngestRunStatus.SUCCEEDED.value in err for err in terminal_reopen_errors), (
        f"未拦截终态受审计重开边: {terminal_reopen_errors}"
    )

    # 双向反例 5：只读业务域（evidence）严禁拥有写表、写命令、状态机或作为写命令参与域
    mutated_evidence_table = {
        **DOMAIN_SPECS,
        DomainName.EVIDENCE: replace(DOMAIN_SPECS[DomainName.EVIDENCE], owned_current_tables=("kb_documents",)),
    }
    assert any("只读业务域 evidence 不得拥有现存写表" in err for err in validate_domain_contract_registry(domains=mutated_evidence_table))

    mutated_evidence_cmd = replace(
        command_map["claim_run"],
        participating_domains=(*command_map["claim_run"].participating_domains, DomainName.EVIDENCE),
    )
    evidence_part_errors = validate_domain_contract_registry(
        commands=[mutated_evidence_cmd if c.command == "claim_run" else c for c in COMMAND_TRANSITION_SPECS],
    )
    assert any("只读业务域 evidence" in err for err in evidence_part_errors), f"未拦截只读域作为写命令参与域: {evidence_part_errors}"

    # 双向反例 6：高危命令（MANDATORY_AUDITED_COMMANDS）取消 requires_audit=True 必须报错
    assert "delete_or_abolish_document" in MANDATORY_AUDITED_COMMANDS
    un_audited_delete = replace(command_map["delete_or_abolish_document"], requires_audit=False)
    delete_audit_errors = validate_domain_contract_registry(
        commands=[un_audited_delete if c.command == "delete_or_abolish_document" else c for c in COMMAND_TRANSITION_SPECS],
    )
    assert any("delete_or_abolish_document" in err and "requires_audit=True" in err for err in delete_audit_errors), (
        f"未拦截高危命令取消 requires_audit: {delete_audit_errors}"
    )

    # 兼容派生状态校验
    assert (
        derive_legacy_document_ingest_status(
            latest_run_status=IngestRunStatus.SUCCEEDED.value,
            latest_run_outcome=IngestOutcome.DEGRADED.value,
            active_version=1,
        )
        == DocumentIngestStatus.COMPLETED_WITH_DEGRADATION
    )
    assert (
        derive_legacy_document_ingest_status(
            latest_run_status=IngestRunStatus.RETRY_WAIT.value,
            active_version=1,
        )
        == DocumentIngestStatus.QUEUED
    )
    assert (
        derive_legacy_document_ingest_status(
            latest_run_status=IngestRunStatus.POISONED.value,
            active_version=0,
        )
        == DocumentIngestStatus.POISONED
    )


def test_pr01_ac04_reclaim_16_combinations_crash_isolation_and_mandatory_guard_deletion() -> None:
    """PR01-AC04：穷举失联回收四条件全部 16 种真值组合、第四次崩溃隔离、重复回收幂等、退避到期及逐项删守卫检错。"""
    bucket_counts: dict[str, int] = {
        "run_not_running": 0,
        "epoch_mismatch": 0,
        "build_mismatch": 0,
        "lease_not_expired": 0,
        "reclaimed": 0,
    }

    for is_running, epoch_matches, build_matches, lease_verified_expired in itertools.product((False, True), repeat=4):
        run_status = IngestRunStatus.RUNNING.value if is_running else IngestRunStatus.SUCCEEDED.value
        decision = evaluate_reclaim_attempt_contract(
            run_status=run_status,
            current_epoch=2 if epoch_matches else 3,
            expected_epoch=2,
            current_build_uid="build-2" if build_matches else "build-3",
            expected_build_uid="build-2",
            current_build_status=BuildStatus.STAGING.value,
            lease_verified_expired=lease_verified_expired,
            prior_crash_count=1,
        )
        bucket_counts[decision.reason] += 1

        if is_running and epoch_matches and build_matches and lease_verified_expired:
            assert decision.accepted is True
            assert decision.conflict_kind is None
            assert decision.next_crash_count == 2
            assert decision.next_run_status == IngestRunStatus.RETRY_WAIT.value
            assert decision.next_build_status == BuildStatus.DISCARDED.value
        else:
            assert decision.accepted is False
            assert decision.conflict_kind is not None
            assert decision.next_run_status == run_status
            assert decision.next_crash_count == 1
            assert decision.next_build_status == BuildStatus.STAGING.value

    assert bucket_counts == {
        "run_not_running": 8,
        "epoch_mismatch": 4,
        "build_mismatch": 2,
        "lease_not_expired": 1,
        "reclaimed": 1,
    }
    assert sum(bucket_counts.values()) == 16

    # 连续第 1/2/3 次失联进入 RETRY_WAIT，第 4 次连续崩溃直接从 RUNNING 转 POISONED；重放同一回收绝不二次递增计数
    for prior in range(POISON_CRASH_THRESHOLD):
        res = evaluate_reclaim_attempt_contract(
            run_status=IngestRunStatus.RUNNING.value,
            current_epoch=prior + 1,
            expected_epoch=prior + 1,
            current_build_uid=f"b-{prior + 1}",
            expected_build_uid=f"b-{prior + 1}",
            current_build_status=BuildStatus.INDEXING.value,
            lease_verified_expired=True,
            prior_crash_count=prior,
        )
        assert res.accepted is True
        assert res.next_crash_count == prior + 1
        assert res.next_build_status == BuildStatus.DISCARDED.value
        expected_state = IngestRunStatus.POISONED.value if prior + 1 >= POISON_CRASH_THRESHOLD else IngestRunStatus.RETRY_WAIT.value
        assert res.next_run_status == expected_state

        replay = evaluate_reclaim_attempt_contract(
            run_status=res.next_run_status,
            current_epoch=prior + 1,
            expected_epoch=prior + 1,
            current_build_uid=f"b-{prior + 1}",
            expected_build_uid=f"b-{prior + 1}",
            current_build_status=res.next_build_status,
            lease_verified_expired=True,
            prior_crash_count=res.next_crash_count,
        )
        assert replay.accepted is False
        assert replay.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT
        assert replay.next_crash_count == res.next_crash_count

    # 崩溃预算已耗尽（prior_crash_count >= 4 或 < 0）必须拒绝，禁止继续累加至 5
    for invalid_prior in (POISON_CRASH_THRESHOLD, POISON_CRASH_THRESHOLD + 1, -1):
        exhausted = evaluate_reclaim_attempt_contract(
            run_status=IngestRunStatus.RUNNING.value,
            current_epoch=5,
            expected_epoch=5,
            current_build_uid="b-5",
            expected_build_uid="b-5",
            current_build_status=BuildStatus.STAGING.value,
            lease_verified_expired=True,
            prior_crash_count=invalid_prior,
        )
        assert exhausted.accepted is False
        assert exhausted.reason == "crash_budget_already_exhausted"
        assert exhausted.conflict_kind == TransitionConflictKind.STATE_CONFLICT
        assert exhausted.next_crash_count == invalid_prior

    # 普通临时故障（report_transient_failure）与失联回收（reclaim_expired_attempt）严格分离
    cmd_map = {spec.command: spec for spec in COMMAND_TRANSITION_SPECS}
    assert "lease_unexpired" in cmd_map["report_transient_failure"].guards
    assert "owner_matches_current_holder" in cmd_map["report_transient_failure"].guards
    assert ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.POISONED.value) not in cmd_map["report_transient_failure"].state_transitions
    assert "lease_verified_expired" in cmd_map["reclaim_expired_attempt"].guards
    assert "owner_matches_current_holder" not in cmd_map["reclaim_expired_attempt"].guards

    # 退避到期重新入队（enqueue_due_retry）：仅 RETRY_WAIT + 已到期 + 目标有效时放行
    assert evaluate_due_retry_enqueue_contract(run_status=IngestRunStatus.RETRY_WAIT.value, retry_backoff_due=True, target_doc_deleted_or_superseded=False)
    assert not evaluate_due_retry_enqueue_contract(run_status=IngestRunStatus.RETRY_WAIT.value, retry_backoff_due=False, target_doc_deleted_or_superseded=False)
    assert not evaluate_due_retry_enqueue_contract(run_status=IngestRunStatus.RETRY_WAIT.value, retry_backoff_due=True, target_doc_deleted_or_superseded=True)
    assert not evaluate_due_retry_enqueue_contract(run_status=IngestRunStatus.POISONED.value, retry_backoff_due=True, target_doc_deleted_or_superseded=False)

    # 逐条命令（全部 16 条：12 核心 + 4 辅助）逐个删除每一个必要守卫，契约校验器必须 100% 检出并指名缺失守卫
    core_cmd_names = {c.command for c in COMMAND_TRANSITION_SPECS}
    total_guards_checked = 0
    for target_cmd in ALL_STATE_COMMAND_SPECS:
        required_guards = MANDATORY_COMMAND_GUARDS[target_cmd.command]
        assert required_guards, f"{target_cmd.command} 必须配置必要守卫集合"
        for guard_to_drop in sorted(required_guards):
            total_guards_checked += 1
            mutated_cmd = replace(target_cmd, guards=tuple(g for g in target_cmd.guards if g != guard_to_drop))
            if target_cmd.command in core_cmd_names:
                errors = validate_domain_contract_registry(
                    commands=[mutated_cmd if c.command == target_cmd.command else c for c in COMMAND_TRANSITION_SPECS],
                )
            else:
                errors = validate_domain_contract_registry(
                    auxiliary_commands=[mutated_cmd if c.command == target_cmd.command else c for c in AUXILIARY_STATE_COMMAND_SPECS],
                )
            assert any(guard_to_drop in err for err in errors), f"删除 {target_cmd.command} 的必要守卫 {guard_to_drop!r} 后契约校验未报错: {errors}"
    assert total_guards_checked >= 50


def test_pr01_ac05_post_verified_pre_publish_discard_lease_guards_and_late_publish_rejection() -> None:
    """PR01-AC05：验证 VERIFIED 后发布前四类中止路径均覆盖未发布构建废弃、永久失败强制有效租约及迟到发布拒绝。"""
    cmd_map = {spec.command: spec for spec in COMMAND_TRANSITION_SPECS}
    abort_commands = (
        "reclaim_expired_attempt",
        "cancel_or_supersede_run",
        "report_transient_failure",
        "fail_run_permanently",
    )

    for cmd_name in abort_commands:
        spec = cmd_map[cmd_name]
        for unreleased_state in (BuildStatus.STAGING.value, BuildStatus.INDEXING.value, BuildStatus.VERIFIED.value):
            assert ("build", unreleased_state, BuildStatus.DISCARDED.value) in spec.state_transitions, (
                f"命令 {cmd_name} 缺少未发布构建废弃边 {unreleased_state} -> DISCARDED"
            )

        # 反例：从任一中止命令移除 VERIFIED -> DISCARDED 边，契约校验器必须发现缺失
        stripped = replace(
            spec,
            state_transitions=tuple(edge for edge in spec.state_transitions if edge != ("build", BuildStatus.VERIFIED.value, BuildStatus.DISCARDED.value)),
        )
        errors = validate_domain_contract_registry(
            commands=[stripped if c.command == cmd_name else c for c in COMMAND_TRANSITION_SPECS],
        )
        assert any(BuildStatus.VERIFIED.value in err for err in errors), f"移除 {cmd_name} 的 VERIFIED -> DISCARDED 后校验未报错: {errors}"

    # 永久失败与索引核验均强制校验有效租约（过期持有者无权终结任务或伪造 VERIFIED）
    assert "lease_unexpired" in cmd_map["fail_run_permanently"].guards
    assert "lease_unexpired" in cmd_map["verify_build_index"].guards
    assert "preserve_existing_active_pointer" in cmd_map["fail_run_permanently"].atomic_writes

    # VERIFIED 构建在发布前失联：回收将其置为 DISCARDED，随后迟到发布 DISCARDED -> PUBLISHED 被永久拒绝
    verified_reclaim = evaluate_reclaim_attempt_contract(
        run_status=IngestRunStatus.RUNNING.value,
        current_epoch=1,
        expected_epoch=1,
        current_build_uid="b-v2-verified",
        expected_build_uid="b-v2-verified",
        current_build_status=BuildStatus.VERIFIED.value,
        lease_verified_expired=True,
        prior_crash_count=0,
    )
    assert verified_reclaim.accepted is True
    assert verified_reclaim.next_build_status == BuildStatus.DISCARDED.value
    assert evaluate_state_transition("build", BuildStatus.DISCARDED.value, BuildStatus.PUBLISHED.value) == TransitionPermission.FORBIDDEN

    # 已发布构建（PUBLISHED）绝不允许被失联回收误废弃
    published_guard = evaluate_reclaim_attempt_contract(
        run_status=IngestRunStatus.RUNNING.value,
        current_epoch=1,
        expected_epoch=1,
        current_build_uid="b-v1-published",
        expected_build_uid="b-v1-published",
        current_build_status=BuildStatus.PUBLISHED.value,
        lease_verified_expired=True,
        prior_crash_count=0,
    )
    assert published_guard.accepted is False
    assert published_guard.next_build_status == BuildStatus.PUBLISHED.value


def test_pr01_ac06_entity_identifiers_coexisting_builds_and_storage_isolation() -> None:
    """PR01-AC06：验证七类标识语义分离、同源版本多次尝试/多代际构建隔离路径，并锁定现存旧唯一约束冲突待 PR03 移除。"""
    sha = "a1b2c3d4" * 8
    doc_uid = "0194b1a0-0000-7000-8000-000000000101"
    docpack_e1 = format_isolated_docpack_key(raw_sha256=sha, doc_uid=doc_uid, doc_version=1, build_uid="build-gen1-e1")
    docpack_e2 = format_isolated_docpack_key(raw_sha256=sha, doc_uid=doc_uid, doc_version=1, build_uid="build-gen1-e2")
    docpack_g2 = format_isolated_docpack_key(raw_sha256=sha, doc_uid=doc_uid, doc_version=1, build_uid="build-gen2-e1")
    assert len({docpack_e1, docpack_e2, docpack_g2}) == 3
    assert "build-gen1-e1" in docpack_e1
    assert "build-gen1-e2" in docpack_e2

    parquet_e1 = format_isolated_parquet_key(tenant_id=BASELINE_TENANT_ID, kb_id=BASELINE_AUTHORIZED_KB_ID, build_uid="build-gen1-e1", table_uid="tbl-1")
    parquet_e2 = format_isolated_parquet_key(tenant_id=BASELINE_TENANT_ID, kb_id=BASELINE_AUTHORIZED_KB_ID, build_uid="build-gen1-e2", table_uid="tbl-1")
    assert parquet_e1 != parquet_e2
    assert "build-gen1-e1" in parquet_e1
    assert "build-gen1-e2" in parquet_e2

    # 显式确认 kb_active_pointers 归属 publication，且 PR03 已移除旧构建唯一约束并新增 (run_uid, run_epoch) 唯一约束
    assert resolve_table_owner("kb_active_pointers") == DomainName.PUBLICATION
    existing_constraint_names = {c.name for c in KbDocBuild.__table__.constraints if c.name}
    assert "uq_kb_doc_builds_scope_doc_ver_gen" not in existing_constraint_names
    assert "uq_kb_doc_builds_run_epoch" in existing_constraint_names


def test_pr01_ac07_external_protocols_mcp_openapi_and_15_examples(isolated_db: Path) -> None:
    """PR01-AC07：验证 MCP 五工具注册、OpenAPI 逐路径/方法匹配、请求头合法性、15 场景样例及真实入口回放。"""
    del isolated_db
    descriptors = get_mcp_tool_descriptors()
    registered_names = {str(item["name"]) for item in descriptors}

    assert len(MCP_DOCUMENT_TOOLS) == 4
    assert MCP_DISCOVERY_TOOLS == ("kb_list_kbs",)
    assert MCP_PLANNED_VERIFICATION_TOOLS == ("kb_verify_process",)
    _assert_mcp_tool_registration_contract(registered_names)
    assert MCP_TARGET_TOOLS == MCP_REGISTERED_TOOLS | {"kb_verify_process"}
    assert MCP_TARGET_TOOLS.isdisjoint(MCP_FORBIDDEN_TOOLS)

    app = create_ingest_app(_make_baseline_settings())
    schema = app.openapi()
    openapi_paths: dict[str, dict[str, Any]] = schema.get("paths", {})
    paths = set(openapi_paths.keys())
    required_paths = {
        "/v1/documents",
        "/v1/documents/upload",
        "/v1/documents/{doc_uid}",
        "/v1/runs/{run_uid}",
        "/v1/runs/{run_uid}/cancel",
        "/v1/retrieve",
        "/v1/dify/retrieval",
        "/v1/events",
        "/v1/mcp",
        "/mcp",
    }
    assert required_paths.issubset(paths), f"OpenAPI 缺失核心协议路由: {sorted(required_paths - paths)}"

    compiled_openapi_routes: list[tuple[re.Pattern[str], set[str]]] = [
        (
            re.compile("^" + re.sub(r"\{[^/]+\}", "[^/]+", tmpl) + "$"),
            {m.upper() for m in ops},
        )
        for tmpl, ops in openapi_paths.items()
    ]
    recognized_headers = frozenset(
        {
            "authorization",
            "idempotency-key",
            "x-authorized-kb-ids",
            "x-kb-id",
            "x-tenant-id",
        },
    )

    examples = load_protocol_examples()
    scenarios = examples["scenarios"]
    assert len(scenarios) == 16
    for name, item in scenarios.items():
        assert item["phase"] in {"current_and_target", "target_pr04", "target_pr08", "target_pr11"}, f"{name} 缺少有效切换阶段标记"
        if item["phase"] != "current_and_target":
            assert item.get("cutover_pr") in {"PR04", "PR08", "PR11"}, f"{name} 非现行场景必须声明明确 cutover_pr"

        if "request" in item:
            req = item["request"]
            method = str(req["method"]).upper()
            raw_path = str(req["path"]).split("?", 1)[0]
            matched_route = any(pattern.match(raw_path) and method in methods for pattern, methods in compiled_openapi_routes)
            assert matched_route, f"场景 {name} 的路由 {method} {raw_path} 未匹配 OpenAPI 任意已注册端点"
            for header_name in req.get("headers", {}):
                assert header_name.lower() in recognized_headers, f"场景 {name} 包含未识别请求头 {header_name!r}"

    DocumentSubmitOut.model_validate(scenarios["02_upload_short_wait_completed_200"]["response"]["body"]["data"])
    s01 = scenarios["01_upload_accepted_202"]
    s03 = scenarios["03_upload_idempotent_replay_202"]
    assert s01["response"]["http_status"] == 202
    assert s01["response"]["body"]["data"]["build_uid"] is None
    assert s01["request"]["headers"]["Idempotency-Key"] == s03["request"]["headers"]["Idempotency-Key"]
    assert s03["response"]["body"]["data"]["idempotent_hit"] is True

    IngestRunOut.model_validate(scenarios["07_get_ingest_run_running_200"]["response"]["body"]["data"])
    IngestRunCancelOut.model_validate(scenarios["09_cancel_ingest_run_200"]["response"]["body"]["data"])

    s08_data = scenarios["08_get_doc_v1_active_v2_failed_200"]["response"]["body"]["data"]
    assert s08_data["active_version"] == 1
    assert s08_data["latest_version"] == 2
    assert s08_data["lifecycle_status"] == "ACTIVE"
    assert s08_data["latest_run"]["run_status"] == "FAILED"

    s11 = scenarios["11_rest_retrieve_with_citations_200"]
    RetrieveIn.model_validate(s11["request"]["body"])
    ret_out = RetrieveOut.model_validate(s11["response"]["body"]["data"])
    assert isinstance(ret_out.meta["citations"], list)
    citations_by_ref = _index_citations_by_ref_id(ret_out.meta["citations"])
    for ev in ret_out.evidences:
        assert ev["ref_id"] in citations_by_ref
        assert citations_by_ref[ev["ref_id"]]["doc_uid"] == ev["doc_uid"]

    s12 = scenarios["12_mcp_kb_search_and_kb_read_200"]
    search_rpc = JsonRpcRequest.model_validate(s12["kb_search"]["request"])
    McpSearchArgs.model_validate(McpToolCallParams.model_validate(search_rpc.params).arguments)
    read_rpc = JsonRpcRequest.model_validate(s12["kb_read"]["request"])
    McpReadArgs.model_validate(McpToolCallParams.model_validate(read_rpc.params).arguments)

    s13 = scenarios["13_dify_retrieval_200"]
    DifyRetrievalIn.model_validate(s13["request"]["body"])
    DifyRetrievalOut.model_validate(s13["response"]["body"])

    s15 = scenarios["15_deleted_doc_read_not_found_404"]
    assert s15["phase"] == "target_pr08"
    assert s15["cutover_pr"] == "PR08"
    assert s15["current_response"]["http_status"] == 404
    assert s15["current_response"]["body"]["code"] == 40404

    s16 = scenarios["16_mcp_ontology_process_grounding_and_verify_200"]
    assert s16["phase"] == "target_pr11"
    assert s16["cutover_pr"] == "PR11"
    s16_search_rpc = JsonRpcRequest.model_validate(s16["kb_search_grounding"]["request"])
    McpSearchArgs.model_validate(McpToolCallParams.model_validate(s16_search_rpc.params).arguments)
    s16_search_sc = s16["kb_search_grounding"]["response"]["result"]["structuredContent"]
    assert s16_search_sc["certified_terms"]
    assert s16_search_sc["matched_processes"][0]["process_code"] == "arch_change_risk_review"
    s16_verify_rpc = JsonRpcRequest.model_validate(s16["kb_verify_process"]["request"])
    s16_verify_call = McpToolCallParams.model_validate(s16_verify_rpc.params)
    assert s16_verify_call.name == "kb_verify_process"
    assert s16_verify_call.arguments["process_code"] == s16_search_sc["matched_processes"][0]["process_code"]
    s16_verify_sc = s16["kb_verify_process"]["response"]["result"]["structuredContent"]
    assert s16_verify_sc["verdict"] in CANONICAL_ONTOLOGY_VERIFY_VERDICTS
    assert s16_verify_sc["enforcement_mode"] in {OntologyReviewStatus.ADVISORY.value, OntologyReviewStatus.ENFORCED.value}
    assert s16_verify_sc["audit_id"]

    expected_errors = {
        "04_upload_idempotency_conflict_409": (409, 40930),
        "05_upload_payload_too_large_413": (413, 41301),
        "06_upload_scanned_pdf_no_vision_422": (422, 42201),
        "10_cancel_succeeded_run_conflict_409": (409, 40921),
        "14_unauthorized_kb_forbidden_403": (403, 40301),
        "15_deleted_doc_read_not_found_404": (404, 40401),
    }
    for key, (http_code, custom_code) in expected_errors.items():
        resp = scenarios[key]["response"]
        assert resp["http_status"] == http_code
        assert resp["body"]["code"] == custom_code

    # 实测回放场景 14（原样头 X-Authorized-KB-IDs）、场景 13（Dify）与场景 12（MCP kb_search / kb_read structuredContent 结构一致性）
    dev_settings = BaseConfig(
        ENV="test",
        SECRET_KEY="pr01-protocol-replay-secret",
        MCP_CURSOR_SECRET="pr01-protocol-replay-cursor-secret",
        AUTH_MODE=AuthMode.DEV_PASSTHROUGH,
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
        KB_VISION_PROVIDERS=[],
    )
    replay_app = create_ingest_app(dev_settings)
    with TestClient(replay_app) as client:
        # 1. 原样回放场景 14：DEV_PASSTHROUGH 下 X-Authorized-KB-IDs: kb-alpha 请求 X-Kb-Id: kb-bravo 必须返回 403 / 40301
        s14 = scenarios["14_unauthorized_kb_forbidden_403"]
        s14_resp = client.request(
            s14["request"]["method"],
            s14["request"]["path"],
            headers=s14["request"]["headers"],
            json=s14["request"]["body"],
        )
        assert s14_resp.status_code == s14["response"]["http_status"]
        assert s14_resp.json()["code"] == s14["response"]["body"]["code"]

        # 2. 写入基线 Markdown v1 后，原样回放场景 13（Dify）与场景 12（MCP kb_search / kb_read）
        seed_headers = {
            "X-Tenant-Id": BASELINE_TENANT_ID,
            "X-Kb-Id": BASELINE_AUTHORIZED_KB_ID,
            "X-Authorized-KB-IDs": BASELINE_AUTHORIZED_KB_ID,
        }
        seed_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=seed_headers,
            json={
                "title": BASELINE_MD_TITLE,
                "content": load_baseline_markdown_v1(),
                "mime_type": "text/markdown",
                "client_doc_id": BASELINE_MD_CLIENT_DOC_ID,
            },
        )
        assert seed_resp.status_code == 200
        seeded_doc_uid = str(seed_resp.json()["data"]["doc_uid"])

        live_ret = client.post(
            s11["request"]["path"],
            headers=seed_headers,
            json=s11["request"]["body"],
        )
        assert live_ret.status_code == 200
        live_ret_data = live_ret.json()["data"]
        assert isinstance(live_ret_data["_meta"]["citations"], list)
        assert live_ret_data["_meta"]["citations"]

        s13_resp = client.request(
            s13["request"]["method"],
            s13["request"]["path"],
            headers=s13["request"]["headers"],
            json=s13["request"]["body"],
        )
        assert s13_resp.status_code == 200
        DifyRetrievalOut.model_validate(s13_resp.json())
        assert s13_resp.json()["records"]

        live_search = _mcp_rpc(
            client,
            headers=seed_headers,
            method=s12["kb_search"]["request"]["method"],
            params=s12["kb_search"]["request"]["params"],
            req_id=201,
        )
        live_search_sc = live_search["result"]["structuredContent"]
        example_search_sc = s12["kb_search"]["response"]["result"]["structuredContent"]
        assert set(live_search_sc.keys()) == set(example_search_sc.keys())
        assert live_search_sc["hits"]
        assert live_search_sc["citations"]
        assert set(live_search_sc["hits"][0].keys()) == set(example_search_sc["hits"][0].keys())

        live_read_params = {
            "name": "kb_read",
            "arguments": {
                **s12["kb_read"]["request"]["params"]["arguments"],
                "doc_uid": seeded_doc_uid,
            },
        }
        live_read = _mcp_rpc(
            client,
            headers=seed_headers,
            method="tools/call",
            params=live_read_params,
            req_id=202,
        )
        live_read_sc = live_read["result"]["structuredContent"]
        example_read_sc = s12["kb_read"]["response"]["result"]["structuredContent"]
        assert set(live_read_sc.keys()) == set(example_read_sc.keys())
        assert live_read_sc["has_more"] is False
        assert live_read_sc["next_cursor"] is None
        assert live_read_sc["stop_hint"] == "END_OF_DOCUMENT"
        assert example_read_sc["stop_hint"] == live_read_sc["stop_hint"]


def test_pr01_ac08_alembic_stateful_migration_0003_to_0004_and_downgrade(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PR01-AC08：在隔离库写入核心知识库表与会话表数据，状态化实测 0003->0004->0003->0004 行数与字段保留行为。"""
    db_file = tmp_path / "pr01_alembic_stateful.db"
    monkeypatch.setenv("ENV", "test")
    monkeypatch.setenv("DB_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_DATABASE", str(db_file))

    alembic_cfg = AlembicConfig(str(REPO_ROOT / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))

    alembic_command.upgrade(alembic_cfg, "0003")
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            """
            INSERT INTO kb_releases (
                tenant_id, kb_id, release_code, release_version, release_status, compiled_digest,
                dependency_lock_json, definition_json, index_contract_json, creator,
                create_time, update_time, create_timestamp, update_timestamp, is_deleted, status
            ) VALUES (
                'tenant-mig', 'kb-mig', 'default@1', 1, 'PUBLISHED', 'digest-001',
                '{}', '{}', '{}', 'tester',
                '2026-12-26 00:00:00', '2026-12-26 00:00:00', 1766707200, 1766707200, 0, 1
            )
            """,
        )
        conn.execute(
            """
            INSERT INTO kb_bindings (
                tenant_id, kb_id, active_release_code, active_generation, revision,
                create_time, update_time, create_timestamp, update_timestamp, is_deleted, status
            ) VALUES (
                'tenant-mig', 'kb-mig', 'default@1', 1, 3,
                '2026-12-26 00:00:00', '2026-12-26 00:00:00', 1766707200, 1766707200, 0, 1
            )
            """,
        )
        conn.execute(
            """
            INSERT INTO kb_documents (
                doc_uid, tenant_id, kb_id, client_doc_id, title, mime_type, raw_object_key, doc_sha256,
                latest_version, active_version, active_build_uid, lifecycle_status, ingest_status,
                processing_epoch, crash_count,
                create_time, update_time, create_timestamp, update_timestamp, is_deleted, status
            ) VALUES (
                'doc-mig-001', 'tenant-mig', 'kb-mig', 'cid-mig-001', '迁移基准文档', 'text/markdown',
                'ab/cd/hash1', 'hash1', 1, 1, 'build-mig-001', 'ACTIVE', 'COMPLETED', 1, 0,
                '2026-12-26 00:00:00', '2026-12-26 00:00:00', 1766707200, 1766707200, 0, 1
            )
            """,
        )
        conn.execute(
            """
            INSERT INTO kb_chat_sessions (
                session_uid, tenant_id, kb_id, title,
                create_time, update_time, create_timestamp, update_timestamp, is_deleted, status
            ) VALUES (
                'sess-001', 'tenant-mig', 'kb-mig', '历史对话',
                '2026-12-26 00:00:00', '2026-12-26 00:00:00', 1766707200, 1766707200, 0, 1
            )
            """,
        )
        conn.execute(
            """
            INSERT INTO kb_chat_turns (
                turn_uid, session_uid, tenant_id, kb_id, turn_index, question,
                create_time, update_time, create_timestamp, update_timestamp, is_deleted, status
            ) VALUES (
                'turn-001', 'sess-001', 'tenant-mig', 'kb-mig', 1, '历史问题',
                '2026-12-26 00:00:00', '2026-12-26 00:00:00', 1766707200, 1766707200, 0, 1
            )
            """,
        )
        conn.commit()

    # 升级 0003 -> 0004：核心三表行数与字段精确保留，两张聊天表删除
    alembic_command.upgrade(alembic_cfg, "0004")
    with sqlite3.connect(db_file) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("0004",)
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "kb_chat_sessions" not in tables
        assert "kb_chat_turns" not in tables
        assert conn.execute("SELECT release_code, compiled_digest FROM kb_releases WHERE tenant_id='tenant-mig'").fetchone() == (
            "default@1",
            "digest-001",
        )
        assert conn.execute("SELECT active_release_code, revision FROM kb_bindings WHERE tenant_id='tenant-mig'").fetchone() == ("default@1", 3)
        assert conn.execute("SELECT doc_uid, active_version, lifecycle_status FROM kb_documents WHERE tenant_id='tenant-mig'").fetchone() == (
            "doc-mig-001",
            1,
            "ACTIVE",
        )

    # 回滚 0004 -> 0003：核心数据继续保留，聊天表仅重建空表（0 行）且现存 0004.downgrade() 未重建 6 个二级索引
    alembic_command.downgrade(alembic_cfg, "0003")
    with sqlite3.connect(db_file) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("0003",)
        assert conn.execute("SELECT COUNT(*) FROM kb_releases WHERE tenant_id='tenant-mig'").fetchone() == (1,)
        assert conn.execute("SELECT COUNT(*) FROM kb_bindings WHERE tenant_id='tenant-mig'").fetchone() == (1,)
        assert conn.execute("SELECT COUNT(*) FROM kb_documents WHERE tenant_id='tenant-mig'").fetchone() == (1,)
        assert conn.execute("SELECT COUNT(*) FROM kb_chat_sessions").fetchone() == (0,)
        assert conn.execute("SELECT COUNT(*) FROM kb_chat_turns").fetchone() == (0,)
        rebuilt_chat_indexes = [
            row[0]
            for row in conn.execute(
                """
                SELECT name FROM sqlite_master
                WHERE type='index'
                  AND tbl_name IN ('kb_chat_sessions', 'kb_chat_turns')
                  AND name NOT LIKE 'sqlite_autoindex_%'
                """,
            ).fetchall()
        ]
        assert rebuilt_chat_indexes == []

    # 再次升级 0003 -> head
    alembic_command.upgrade(alembic_cfg, "head")
    with sqlite3.connect(db_file) as conn:
        assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("0015_dedup_evidence_raw_text",)
        assert conn.execute("SELECT COUNT(*) FROM kb_documents WHERE tenant_id='tenant-mig'").fetchone() == (1,)


def test_pr01_ac09_markdown_diff_pdf_visible_bounds_per_char_render_and_diagnostics(isolated_db: Path) -> None:
    """PR01-AC09：独立校验 Markdown 两版条款变化、原生 PDF 字符边界与逐字渲染墨迹、右侧越界反例、坏字形及扫描件拒收。"""
    del isolated_db
    expected = load_expected_evidence()

    # 1. Markdown 两版条款差异校验
    md_v1 = load_baseline_markdown_v1()
    md_v2 = load_baseline_markdown_v2()
    assert expected["markdown_sample"]["v1_expected_heading_fragment"] in md_v1
    assert expected["markdown_sample"]["v1_expected_phrase"] in md_v1
    assert expected["markdown_sample"]["v2_expected_phrase"] in md_v2
    assert expected["markdown_sample"]["v2_expected_additional_phrase"] in md_v2
    assert expected["markdown_sample"]["v1_expected_phrase"] not in md_v2

    # 2. 静态 native_chinese.pdf 与确定性生成器字节一致，且 pikepdf 核验 MediaBox + Type0/UniGB-UCS2-H/ToUnicode
    static_pdf = load_baseline_native_chinese_pdf_bytes()
    generated_pdf = build_baseline_native_chinese_pdf_bytes()
    assert static_pdf == generated_pdf, "静态 native_chinese.pdf 与确定性生成器输出不一致"

    with pikepdf.open(io.BytesIO(static_pdf)) as pike:
        assert len(pike.pages) == 2
        for page in pike.pages:
            mediabox = tuple(float(v) for v in page.MediaBox)
            assert mediabox == BASELINE_PDF_MEDIABOX
            font_f1 = page.Resources.Font["/F1"]
            assert str(font_f1["/Subtype"]) == "/Type0"
            assert str(font_f1["/Encoding"]) == "/UniGB-UCS2-H"
            assert "/ToUnicode" in font_f1

    # 3. pypdfium2 独立提取、全页字符边界（严禁越界）及目标短语逐字墨迹像素渲染验证
    page_target_phrases = (
        expected["pdf_sample"]["page_1_expected_phrase"],
        expected["pdf_sample"]["page_2_expected_phrase"],
    )
    pdf_doc = pdfium.PdfDocument(static_pdf)
    try:
        assert len(pdf_doc) == 2
        for page_idx, expected_lines in enumerate(BASELINE_PDF_PAGES):
            extracted = pdf_doc[page_idx].get_textpage().get_text_range()
            assert "þÿ" not in extracted
            assert "\n" in extracted
            for line in expected_lines:
                assert line in extracted, f"第 {page_idx + 1} 页未提取预期行: {line!r}"
    finally:
        pdf_doc.close()

    for page_idx, phrase in enumerate(page_target_phrases):
        oob_chars, phrase_ink = _inspect_pdf_page_bounds_and_phrase_ink(
            static_pdf,
            page_idx=page_idx,
            target_phrase=phrase,
        )
        assert not oob_chars, f"第 {page_idx + 1} 页存在越出可见安全页框的字符: {oob_chars}"
        assert len(phrase_ink) == len(phrase)
        assert all(ink > 0 for _, ink in phrase_ink), f"第 {page_idx + 1} 页目标短语存在未渲染出墨迹像素的字符: {phrase_ink}"

    # 4. 页面右侧越界反例：文字层仍可提取“无需征得个人授权同意”，但字符坐标与逐字渲染检查必须拦截越界截断
    overflow_pdf = build_right_edge_overflow_chinese_pdf_bytes()
    p2_phrase = expected["pdf_sample"]["page_2_expected_phrase"]
    ov_oob, ov_ink = _inspect_pdf_page_bounds_and_phrase_ink(
        overflow_pdf,
        page_idx=0,
        target_phrase=p2_phrase,
    )
    assert ov_oob, "右侧越界反例必须检出越界字符坐标"
    assert all(ink == 0 for _, ink in ov_ink), f"右侧越界反例中尾部短语应超出可见页框且无法渲染: {ov_ink}"

    # 5. 损坏 /ToUnicode 诊断样本：真实挂载 Type0 + Identity-H + 损坏 /ToUnicode CMap，pypdfium2 提取为 U+FFFD 乱码而非可读中文
    broken_pdf = build_broken_tounicode_chinese_pdf_bytes()
    with pikepdf.open(io.BytesIO(broken_pdf)) as broken_pike:
        assert len(broken_pike.pages) == 1
        broken_font = broken_pike.pages[0].Resources.Font["/F1"]
        assert str(broken_font["/Subtype"]) == "/Type0"
        assert str(broken_font["/Encoding"]) == "/Identity-H"
        assert "/ToUnicode" in broken_font

    broken_doc = pdfium.PdfDocument(broken_pdf)
    try:
        broken_text = broken_doc[0].get_textpage().get_text_range()
        assert "个人信息安全规范" not in broken_text
        assert "\ufffd" in broken_text
    finally:
        broken_doc.close()

    # 6. 纯扫描 PDF 在无视觉提供方（strict 策略）时经正常 HTTP 入口返回 422 / 42201
    app = create_ingest_app(_make_baseline_settings())
    alpha_headers = _scope_headers(bearer_credential="tok-alpha", kb_id=BASELINE_AUTHORIZED_KB_ID)
    scanned_bytes = build_scanned_chinese_pdf_bytes()
    with TestClient(app) as client:
        scan_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=alpha_headers,
            json={
                "title": "纯扫描 PDF 样本",
                "content_base64": base64.b64encode(scanned_bytes).decode("ascii"),
                "mime_type": "application/pdf",
                "vision_policy": "strict",
            },
        )
        assert scan_resp.status_code == 422
        assert scan_resp.json()["code"] == 42201


def test_pr01_ac10_dual_principal_isolation_retrieve_read_upgrade_and_delete(isolated_db: Path) -> None:
    """PR01-AC10：先以 B 授权主体写入并检出哨兵句，再以仅 A 主体验证发现/检索/Dify/MCP 隔离、越权拒收、换版及删除。"""
    del isolated_db
    expected = load_expected_evidence()
    md_v1 = load_baseline_markdown_v1()
    md_v2 = load_baseline_markdown_v2()
    bravo_md = load_baseline_bravo_markdown()
    pdf_bytes = load_baseline_native_chinese_pdf_bytes()
    bravo_sentinel = expected["bravo_sample"]["exclusive_sentinel"]
    overlap_query = expected["bravo_sample"]["overlap_query"]

    app = create_ingest_app(_make_baseline_settings())
    bravo_headers = _scope_headers(bearer_credential="tok-bravo", kb_id=BASELINE_UNAUTHORIZED_KB_ID)
    alpha_headers = _scope_headers(bearer_credential="tok-alpha", kb_id=BASELINE_AUTHORIZED_KB_ID)
    dual_bravo_headers = _scope_headers(bearer_credential="tok-dual", kb_id=BASELINE_UNAUTHORIZED_KB_ID)

    with TestClient(app) as client:
        # 0. 先以 B 授权主体写入隔离样本并立即检出哨兵句，证明目标内容在 kb-bravo 真实存在且可检索
        bravo_seed_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=bravo_headers,
            json={
                "title": BASELINE_BRAVO_TITLE,
                "content": bravo_md,
                "mime_type": "text/markdown",
                "client_doc_id": BASELINE_BRAVO_CLIENT_DOC_ID,
            },
        )
        assert bravo_seed_resp.status_code == 200
        bravo_doc_uid = str(bravo_seed_resp.json()["data"]["doc_uid"])

        bravo_self_retrieve = client.post(
            "/v1/retrieve",
            headers=bravo_headers,
            json={"query": overlap_query, "top_k": 5},
        )
        assert bravo_self_retrieve.status_code == 200
        assert any(bravo_sentinel in item["content"] for item in bravo_self_retrieve.json()["data"]["evidences"])

        # 1. 以 A 授权主体上传固定 Markdown v1 与修复排版后的原生中文 PDF 至 kb-alpha
        md_v1_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=alpha_headers,
            json={
                "title": BASELINE_MD_TITLE,
                "content": md_v1,
                "mime_type": "text/markdown",
                "client_doc_id": BASELINE_MD_CLIENT_DOC_ID,
            },
        )
        assert md_v1_resp.status_code == 200
        md_v1_data = md_v1_resp.json()["data"]
        md_doc_uid = str(md_v1_data["doc_uid"])
        assert md_v1_data["run_uid"]
        assert md_v1_data["release_code"]
        assert md_v1_data["doc_version"] == expected["markdown_sample"]["v1_expected_version"]
        assert md_v1_data["active_version"] == 1

        pdf_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=alpha_headers,
            json={
                "title": BASELINE_PDF_TITLE,
                "content_base64": base64.b64encode(pdf_bytes).decode("ascii"),
                "mime_type": "application/pdf",
                "client_doc_id": BASELINE_PDF_CLIENT_DOC_ID,
            },
        )
        assert pdf_resp.status_code == 200
        pdf_data = pdf_resp.json()["data"]
        pdf_doc_uid = str(pdf_data["doc_uid"])
        assert pdf_data["doc_version"] == expected["pdf_sample"]["expected_version"]
        assert pdf_data["active_version"] == 1

        # 2. 核验 Markdown v1 与 PDF 第 1/2 页按 ref_id 精确配对证据正文与 _meta.citations
        md_retrieve = client.post(
            "/v1/retrieve",
            headers=alpha_headers,
            json={"query": expected["markdown_sample"]["v1_query"], "top_k": 5},
        )
        assert md_retrieve.status_code == 200
        md_ret_data = md_retrieve.json()["data"]
        md_cites = _index_citations_by_ref_id(md_ret_data["_meta"]["citations"])
        matched_md = [
            ev
            for ev in md_ret_data["evidences"]
            if expected["markdown_sample"]["v1_expected_phrase"] in ev["content"]
            and ev["ref_id"] in md_cites
            and md_cites[ev["ref_id"]]["doc_uid"] == md_doc_uid
        ]
        assert matched_md
        assert any(
            expected["markdown_sample"]["v1_expected_heading_fragment"] in (ev.get("heading_path") or "")
            or expected["markdown_sample"]["v1_expected_heading_fragment"] in ev["content"]
            for ev in matched_md
        )

        for page_key in ("page_1", "page_2"):
            pdf_retrieve = client.post(
                "/v1/retrieve",
                headers=alpha_headers,
                json={"query": expected["pdf_sample"][f"{page_key}_query"], "top_k": 5},
            )
            assert pdf_retrieve.status_code == 200
            pdf_ret_data = pdf_retrieve.json()["data"]
            pdf_cites = _index_citations_by_ref_id(pdf_ret_data["_meta"]["citations"])
            matched_pdf = [
                ev
                for ev in pdf_ret_data["evidences"]
                if expected["pdf_sample"][f"{page_key}_expected_phrase"] in ev["content"]
                and ev["ref_id"] in pdf_cites
                and pdf_cites[ev["ref_id"]]["doc_uid"] == pdf_doc_uid
                and pdf_cites[ev["ref_id"]]["page_start"] == expected["pdf_sample"][f"{page_key}_expected_page"]
            ]
            assert matched_pdf, f"PDF {page_key} 未按 ref_id 匹配到目标短语与页码: {pdf_ret_data}"

        # 3. A 主体发现/检索隔离：kb_list_kbs 不返回 kb-bravo，REST/Dify/MCP 零泄露哨兵句
        mcp_kbs = _mcp_rpc(client, headers=alpha_headers, method="tools/call", params={"name": "kb_list_kbs", "arguments": {}}, req_id=10)
        listed_kb_ids = {item["kb_id"] for item in mcp_kbs["result"]["structuredContent"]["knowledge_bases"]}
        assert BASELINE_AUTHORIZED_KB_ID in listed_kb_ids
        assert BASELINE_UNAUTHORIZED_KB_ID not in listed_kb_ids

        alpha_overlap_rest = client.post("/v1/retrieve", headers=alpha_headers, json={"query": overlap_query, "top_k": 8})
        assert alpha_overlap_rest.status_code == 200
        assert bravo_sentinel not in "\n".join(item["content"] for item in alpha_overlap_rest.json()["data"]["evidences"])
        assert all(item["doc_uid"] != bravo_doc_uid for item in alpha_overlap_rest.json()["data"]["_meta"]["citations"])

        alpha_overlap_mcp = _mcp_rpc(
            client,
            headers=alpha_headers,
            method="tools/call",
            params={"name": "kb_search", "arguments": {"query": overlap_query, "top_k": 8}},
            req_id=11,
        )
        assert bravo_sentinel not in "\n".join(part.get("text", "") for part in alpha_overlap_mcp["result"]["content"])

        dify_alpha = client.post(
            "/v1/dify/retrieval",
            headers=alpha_headers,
            json={"knowledge_id": BASELINE_AUTHORIZED_KB_ID, "query": expected["markdown_sample"]["v1_query"], "retrieval_setting": {"top_k": 5}},
        )
        assert dify_alpha.status_code == 200
        assert any(expected["markdown_sample"]["v1_expected_phrase"] in rec["content"] for rec in dify_alpha.json()["records"])

        # 4. A 主体显式越权请求 kb-bravo（REST、Dify、MCP kb_search）全部拒绝
        unauth_bravo_headers = _scope_headers(bearer_credential="tok-alpha", kb_id=BASELINE_UNAUTHORIZED_KB_ID)
        unauth_rest = client.post("/v1/retrieve", headers=unauth_bravo_headers, json={"query": overlap_query, "top_k": 5})
        assert unauth_rest.status_code == expected["access_control"]["unauthorized_http_status"]
        assert unauth_rest.json()["code"] == expected["access_control"]["unauthorized_custom_code"]

        unauth_dify = client.post(
            "/v1/dify/retrieval",
            headers=alpha_headers,
            json={"knowledge_id": BASELINE_UNAUTHORIZED_KB_ID, "query": overlap_query, "retrieval_setting": {"top_k": 5}},
        )
        assert unauth_dify.status_code == expected["access_control"]["unauthorized_http_status"]
        assert unauth_dify.json()["code"] == expected["access_control"]["unauthorized_custom_code"]

        unauth_mcp = _mcp_rpc(
            client,
            headers=alpha_headers,
            method="tools/call",
            params={"name": "kb_search", "arguments": {"query": overlap_query, "kb_ids": [BASELINE_UNAUTHORIZED_KB_ID]}},
            req_id=12,
        )
        assert unauth_mcp.get("error") is not None or unauth_mcp.get("result", {}).get("isError") is True

        # 5. MCP kb_inspect_doc 与 kb_read 精读 PDF 第 1/2 页，并验证双库凭据可发现两库
        mcp_inspect_pdf = _mcp_rpc(
            client,
            headers=alpha_headers,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_uid": pdf_doc_uid}},
            req_id=13,
        )
        assert mcp_inspect_pdf["result"]["isError"] is False
        assert mcp_inspect_pdf["result"]["structuredContent"]["doc_uid"] == pdf_doc_uid

        mcp_read_p1 = _mcp_rpc(
            client,
            headers=alpha_headers,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": pdf_doc_uid, "page_range": [1, 1]}},
            req_id=14,
        )
        assert expected["pdf_sample"]["page_1_expected_phrase"] in mcp_read_p1["result"]["structuredContent"]["content"]

        mcp_read_p2 = _mcp_rpc(
            client,
            headers=alpha_headers,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": pdf_doc_uid, "page_range": [2, 2]}},
            req_id=15,
        )
        assert expected["pdf_sample"]["page_2_expected_phrase"] in mcp_read_p2["result"]["structuredContent"]["content"]

        dual_kbs = _mcp_rpc(client, headers=dual_bravo_headers, method="tools/call", params={"name": "kb_list_kbs", "arguments": {}}, req_id=16)
        dual_listed = {item["kb_id"] for item in dual_kbs["result"]["structuredContent"]["knowledge_bases"]}
        assert {BASELINE_AUTHORIZED_KB_ID, BASELINE_UNAUTHORIZED_KB_ID}.issubset(dual_listed)

        # 6. 同 client_doc_id 换版 Markdown v2，验证引用与最新原文一致且旧条款不混入
        md_v2_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=alpha_headers,
            json={
                "title": BASELINE_MD_TITLE,
                "content": md_v2,
                "mime_type": "text/markdown",
                "client_doc_id": BASELINE_MD_CLIENT_DOC_ID,
            },
        )
        assert md_v2_resp.status_code == 200
        md_v2_data = md_v2_resp.json()["data"]
        assert md_v2_data["doc_uid"] == md_doc_uid
        assert md_v2_data["active_version"] == expected["markdown_sample"]["v2_expected_version"]

        raw_v2_resp = client.get(f"/v1/documents/{md_doc_uid}/raw", headers=alpha_headers)
        assert raw_v2_resp.status_code == 200
        raw_v2_text = raw_v2_resp.content.decode("utf-8")
        assert expected["markdown_sample"]["v2_expected_phrase"] in raw_v2_text
        assert expected["markdown_sample"]["v2_expected_additional_phrase"] in raw_v2_text

        md_v2_retrieve = client.post(
            "/v1/retrieve",
            headers=alpha_headers,
            json={"query": expected["markdown_sample"]["v1_query"], "top_k": 5},
        )
        assert md_v2_retrieve.status_code == 200
        v2_ret_data = md_v2_retrieve.json()["data"]
        v2_texts = "\n".join(item["content"] for item in v2_ret_data["evidences"])
        assert expected["markdown_sample"]["v2_expected_phrase"] in v2_texts
        assert expected["markdown_sample"]["v2_expected_additional_phrase"] in v2_texts
        assert expected["markdown_sample"]["v1_expected_phrase"] not in v2_texts
        v2_cites = _index_citations_by_ref_id(v2_ret_data["_meta"]["citations"])
        _assert_upgraded_evidence_citations(
            v2_ret_data["evidences"],
            v2_cites,
            expected_phrase=expected["markdown_sample"]["v2_expected_phrase"],
            expected_doc_uid=md_doc_uid,
            expected_version=expected["markdown_sample"]["v2_expected_version"],
            expected_build_uid=md_v2_data["build_uid"],
        )

        # 7. 删除 A 样本后全入口检索命中清零且读取拒绝
        del_resp = client.delete(f"/v1/documents/{md_doc_uid}", headers=alpha_headers)
        assert del_resp.status_code == 200
        assert del_resp.json()["data"]["lifecycle_status"] == expected["deletion"]["expected_lifecycle_status"]

        after_delete_retrieve = client.post(
            "/v1/retrieve",
            headers=alpha_headers,
            json={"query": expected["markdown_sample"]["v2_expected_phrase"], "top_k": 5},
        )
        assert after_delete_retrieve.status_code == 200
        remaining_hits = [item for item in after_delete_retrieve.json()["data"]["_meta"]["citations"] if item["doc_uid"] == md_doc_uid]
        assert len(remaining_hits) == expected["deletion"]["expected_retrieve_hits_after_delete"]

        assert (
            client.get(f"/v1/documents/{md_doc_uid}/raw", headers=alpha_headers).status_code == expected["deletion"]["expected_read_http_status_after_delete"]
        )
        assert (
            client.get(f"/v1/documents/{md_doc_uid}/dom", headers=alpha_headers).status_code == expected["deletion"]["expected_read_http_status_after_delete"]
        )
        assert (
            client.get(f"/v1/documents/{md_doc_uid}/docpack", headers=alpha_headers).status_code
            == expected["deletion"]["expected_read_http_status_after_delete"]
        )
        assert (
            client.get(f"/v1/documents/{md_doc_uid}/pages/1/preview", headers=alpha_headers).status_code
            == expected["deletion"]["expected_read_http_status_after_delete"]
        )
        chunks_after_del = client.get(f"/v1/documents/{md_doc_uid}/chunks", headers=alpha_headers)
        assert chunks_after_del.status_code == expected["deletion"]["expected_read_http_status_after_delete"]

        mcp_read_after_del = _mcp_rpc(
            client,
            headers=alpha_headers,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": md_doc_uid}},
            req_id=17,
        )
        assert mcp_read_after_del.get("error") is not None or mcp_read_after_del.get("result", {}).get("isError") is True


def test_pr01_ac11_missing_citation_fields_and_unregistered_mcp_tool_rejected() -> None:
    """PR01-AC11：验证缺失 doc_version/build_uid 的引用与未声明 MCP 越界工具均会被契约门禁显式拒绝。"""
    sample_evidences = [
        {
            "ref_id": "c1",
            "content": "[ref:c1] 每六个月执行一次全面风险评估",
        },
    ]
    valid_citations = {
        "c1": {
            "ref_id": "c1",
            "doc_uid": "doc-iso-27001",
            "doc_version": 2,
            "build_uid": "build-v2-001",
        },
    }
    _assert_upgraded_evidence_citations(
        sample_evidences,
        valid_citations,
        expected_phrase="每六个月执行一次全面风险评估",
        expected_doc_uid="doc-iso-27001",
        expected_version=2,
        expected_build_uid="build-v2-001",
    )

    missing_version_citations = {
        "c1": {
            "ref_id": "c1",
            "doc_uid": "doc-iso-27001",
            "build_uid": "build-v2-001",
        },
    }
    with pytest.raises(KeyError):
        _assert_upgraded_evidence_citations(
            sample_evidences,
            missing_version_citations,
            expected_phrase="每六个月执行一次全面风险评估",
            expected_doc_uid="doc-iso-27001",
            expected_version=2,
            expected_build_uid="build-v2-001",
        )

    missing_build_citations = {
        "c1": {
            "ref_id": "c1",
            "doc_uid": "doc-iso-27001",
            "doc_version": 2,
        },
    }
    with pytest.raises(KeyError):
        _assert_upgraded_evidence_citations(
            sample_evidences,
            missing_build_citations,
            expected_phrase="每六个月执行一次全面风险评估",
            expected_doc_uid="doc-iso-27001",
            expected_version=2,
            expected_build_uid="build-v2-001",
        )

    wrong_version_citations = {
        "c1": {
            "ref_id": "c1",
            "doc_uid": "doc-iso-27001",
            "doc_version": 1,
            "build_uid": "build-v2-001",
        },
    }
    with pytest.raises(AssertionError):
        _assert_upgraded_evidence_citations(
            sample_evidences,
            wrong_version_citations,
            expected_phrase="每六个月执行一次全面风险评估",
            expected_doc_uid="doc-iso-27001",
            expected_version=2,
            expected_build_uid="build-v2-001",
        )

    registered_names = {str(item["name"]) for item in get_mcp_tool_descriptors()}
    _assert_mcp_tool_registration_contract(registered_names)
    with pytest.raises(AssertionError):
        _assert_mcp_tool_registration_contract(registered_names | {"kb_unregistered_rogue_tool"})
