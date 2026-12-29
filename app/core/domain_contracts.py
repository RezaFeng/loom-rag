# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:50:00
# @Author  : yangyuexiong
# @File    : domain_contracts.py
"""PR01 权威业务域边界、数据所有权、六类状态机转换矩阵与对外协议契约注册表。

本模块仅保存跨领域共享的声明式目录、表所有权、状态机定义与命令协作契约；
具体数据库条件更新（CAS）、租约校验与领域异常在 PR04 按单写者原则落入各自
``app/services/<domain>/transitions.py``，避免将领域运行逻辑集中到 ``app/core``。
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from app.core.enums import (
    BuildStatus,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    DomainName,
    IngestOutcome,
    IngestRunStatus,
    OntologyReviewStatus,
    OntologyVerifyVerdict,
    OutboxTargetStatus,
    ReleaseStatus,
    TransitionConflictKind,
    TransitionPermission,
)


@dataclass(frozen=True, slots=True)
class DomainBoundarySpec:
    """单个规范业务域的边界定义、独占数据所有权与对外公开能力契约。"""

    domain: DomainName
    title: str
    owned_current_tables: tuple[str, ...]
    planned_tables: tuple[str, ...]
    exclusive_commands: tuple[str, ...]
    public_capabilities: tuple[str, ...]
    read_only: bool = False


@dataclass(frozen=True, slots=True)
class StateMachineSpec:
    """单个业务对象的规范状态机定义与分级转换矩阵。"""

    key: str
    title: str
    owner_domain: DomainName
    states: frozenset[str]
    initial_states: frozenset[str]
    terminal_states: frozenset[str]
    transitions: dict[str, frozenset[str]]
    audited_reopen_transitions: dict[str, frozenset[str]]

    def evaluate_transition(self, source: str, target: str) -> TransitionPermission:
        """评估从来源状态到目标状态的转换授权级别（常规允许、需受审计命令、禁止）。"""
        if source not in self.states or target not in self.states:
            return TransitionPermission.FORBIDDEN
        if target in self.transitions.get(source, frozenset()):
            return TransitionPermission.ALLOWED
        if target in self.audited_reopen_transitions.get(source, frozenset()):
            return TransitionPermission.REQUIRES_AUDITED_COMMAND
        return TransitionPermission.FORBIDDEN

    def is_valid_transition(self, source: str, target: str, *, allow_audited: bool = False) -> bool:
        """判断状态转换是否被允许；默认仅放行常规转换，受审计重开转换须显式指定 allow_audited=True。"""
        permission = self.evaluate_transition(source, target)
        if permission == TransitionPermission.ALLOWED:
            return True
        return allow_audited and permission == TransitionPermission.REQUIRES_AUDITED_COMMAND


@dataclass(frozen=True, slots=True)
class CommandTransitionSpec:
    """核心业务命令的归属域、参与域、目标状态机、显式转换边、守卫条件与冲突分类契约。"""

    command: str
    title: str
    owner_domain: DomainName
    participating_domains: tuple[DomainName, ...]
    target_machines: tuple[str, ...]
    state_transitions: tuple[tuple[str, str, str], ...]
    guards: tuple[str, ...]
    atomic_writes: tuple[str, ...]
    conflict_kinds: tuple[TransitionConflictKind, ...]
    requires_audit: bool = False


CANONICAL_DOMAINS: tuple[DomainName, ...] = (
    DomainName.ACCESS,
    DomainName.CATALOG,
    DomainName.RELEASES,
    DomainName.DOCUMENTS,
    DomainName.INGESTION,
    DomainName.PUBLICATION,
    DomainName.EVIDENCE,
    DomainName.VOCABULARY,
    DomainName.OPERATIONS,
)

CANONICAL_DOMAIN_NAMES: frozenset[str] = frozenset(domain.value for domain in CANONICAL_DOMAINS)

DOMAIN_SPECS: dict[DomainName, DomainBoundarySpec] = {
    DomainName.ACCESS: DomainBoundarySpec(
        domain=DomainName.ACCESS,
        title="接入与授权",
        owned_current_tables=(
            "kb_credentials",
            "kb_audit_logs",
        ),
        planned_tables=(),
        exclusive_commands=(
            "create_credential",
            "revoke_credential",
            "record_audit_log",
        ),
        public_capabilities=(
            "resolve_caller_principal",
            "authorize_target_kbs",
            "authorize_operation",
        ),
    ),
    DomainName.CATALOG: DomainBoundarySpec(
        domain=DomainName.CATALOG,
        title="知识库目录",
        owned_current_tables=(
            "kb_catalogs",
            "kb_directories",
        ),
        planned_tables=(),
        exclusive_commands=(
            "create_knowledge_base",
            "update_knowledge_base",
            "mutate_directory_tree_cas",
            "assign_document_directory",
        ),
        public_capabilities=(
            "list_accessible_kbs",
            "get_directory_tree",
            "snapshot_directory_for_submission",
        ),
    ),
    DomainName.RELEASES: DomainBoundarySpec(
        domain=DomainName.RELEASES,
        title="方案与绑定",
        owned_current_tables=(
            "kb_releases",
            "kb_bindings",
        ),
        planned_tables=(),
        exclusive_commands=(
            "register_immutable_release",
            "deprecate_release",
            "switch_binding_cas",
            "advance_generation_binding",
        ),
        public_capabilities=(
            "get_active_binding_and_release",
            "preview_release_impact",
            "resolve_execution_plan",
        ),
    ),
    DomainName.DOCUMENTS: DomainBoundarySpec(
        domain=DomainName.DOCUMENTS,
        title="文档与版本",
        owned_current_tables=(
            "kb_documents",
            "kb_doc_versions",
            "kb_raw_objects",
            "kb_doc_references",
        ),
        planned_tables=(),
        exclusive_commands=(
            "register_source_version",
            "register_raw_write",
            "reclaim_raw_object",
            "apply_lifecycle_transition",
            "register_or_revoke_lineage_relation",
            "replace_doc_references",
            "delete_or_abolish_document",
        ),
        public_capabilities=(
            "get_document_authority",
            "evaluate_supersession_and_lineage",
            "resolve_visible_versions",
        ),
    ),
    DomainName.INGESTION: DomainBoundarySpec(
        domain=DomainName.INGESTION,
        title="入库任务",
        owned_current_tables=(
            "kb_ingest_runs",
            "kb_ingest_submissions",
            "kb_bulk_admissions",
        ),
        planned_tables=(),
        exclusive_commands=(
            "accept_submission",
            "claim_run",
            "renew_lease_and_progress",
            "fail_run_permanently",
            "report_transient_failure",
            "reclaim_expired_attempt",
            "enqueue_due_retry",
            "complete_run",
            "cancel_or_supersede_run",
        ),
        public_capabilities=(
            "get_run_status_view",
            "get_latest_run_for_document",
            "reconcile_expired_runs",
        ),
    ),
    DomainName.PUBLICATION: DomainBoundarySpec(
        domain=DomainName.PUBLICATION,
        title="构建与发布",
        owned_current_tables=(
            "kb_doc_builds",
            "kb_active_pointers",
            "kb_doc_trees",
            "kb_chunk_evidences",
            "kb_tables_meta",
            "kb_outbox_events",
        ),
        planned_tables=(),
        exclusive_commands=(
            "stage_build_artifacts",
            "mark_build_indexing",
            "verify_build_index",
            "publish_verified_build",
            "discard_unreleased_build",
            "enqueue_outbox_event_in_tx",
            "advance_outbox_target_delivery",
        ),
        public_capabilities=(
            "resolve_active_build_for_generation",
            "get_build_manifest",
            "enqueue_outbox_event_in_tx",
            "reconcile_orphan_artifacts",
        ),
    ),
    DomainName.EVIDENCE: DomainBoundarySpec(
        domain=DomainName.EVIDENCE,
        title="检索与证据",
        owned_current_tables=(),
        planned_tables=(),
        exclusive_commands=(),
        public_capabilities=(
            "execute_controlled_retrieval",
            "inspect_document_outline",
            "read_document_evidence_slice",
            "query_structured_table_sandbox",
            "load_authorized_raw_and_preview",
        ),
        read_only=True,
    ),
    DomainName.VOCABULARY: DomainBoundarySpec(
        domain=DomainName.VOCABULARY,
        title="语义与可执行本体",
        owned_current_tables=(
            "kb_concepts",
            "kb_entities",
            "kb_ontology_modules",
            "kb_ontology_links",
            "kb_ontology_processes",
            "kb_ontology_rules",
            "kb_ontology_audits",
            "kb_ontology_golden_cases",
        ),
        planned_tables=(),
        exclusive_commands=(
            "bootstrap_ontology_advisory_draft",
            "govern_ontology_rule_lifecycle",
            "record_ontology_verification_audit",
            "submit_ontology_audit_dispute",
        ),
        public_capabilities=(
            "resolve_scoped_ontology_subgraph",
            "verify_process_and_rules_deterministically",
            "load_certified_terms_and_matched_processes",
            "validate_table_query_ontology_contract",
        ),
    ),
    DomainName.OPERATIONS: DomainBoundarySpec(
        domain=DomainName.OPERATIONS,
        title="运行治理",
        owned_current_tables=("kb_qos_policies",),
        planned_tables=(),
        exclusive_commands=(
            "update_qos_policy_version",
            "dispatch_audited_retry_command",
            "replay_dead_outbox_target",
        ),
        public_capabilities=(
            "get_effective_qos_policy",
            "get_system_health_and_backlog",
        ),
    ),
}

CURRENT_TABLE_OWNERSHIP: dict[str, DomainName] = {table_name: spec.domain for spec in DOMAIN_SPECS.values() for table_name in spec.owned_current_tables}

PLANNED_TABLE_OWNERSHIP: dict[str, DomainName] = {table_name: spec.domain for spec in DOMAIN_SPECS.values() for table_name in spec.planned_tables}

ALL_TABLE_OWNERSHIP: dict[str, DomainName] = {
    **CURRENT_TABLE_OWNERSHIP,
    **PLANNED_TABLE_OWNERSHIP,
}

# 存量表在 PR03（0005+ 增量迁移）中的退场登记：保留 0001..0004 迁移历史，并在 PR03 干净切换。
RETIRED_IN_PR03_TABLES: dict[str, str] = {
    "kb_pending_lineage_tombstones": "PR03",
    "kb_canonical_tags": "PR03",
    "kb_assertions": "PR03",
}

RETIRED_IN_PR14_TABLES: dict[str, str] = {
    "kb_doc_chunks": "PR14",
}


def resolve_table_owner(table_name: str) -> DomainName | None:
    """根据表名返回其唯一拥有写入权的业务域，未登记时返回 None。"""
    return ALL_TABLE_OWNERSHIP.get(table_name)


CANONICAL_DOCUMENT_LIFECYCLE_STATES: frozenset[str] = frozenset(
    {
        DocumentLifecycleStatus.DRAFT.value,
        DocumentLifecycleStatus.PENDING_EFFECTIVE.value,
        DocumentLifecycleStatus.ACTIVE.value,
        DocumentLifecycleStatus.ABOLISHED.value,
        DocumentLifecycleStatus.SUPERSEDED_CASCADE.value,
        DocumentLifecycleStatus.DELETED.value,
    },
)

CANONICAL_INGEST_RUN_STATES: frozenset[str] = frozenset(
    {
        IngestRunStatus.QUEUED.value,
        IngestRunStatus.RUNNING.value,
        IngestRunStatus.RETRY_WAIT.value,
        IngestRunStatus.SUCCEEDED.value,
        IngestRunStatus.FAILED.value,
        IngestRunStatus.CANCELLED.value,
        IngestRunStatus.SUPERSEDED.value,
        IngestRunStatus.POISONED.value,
    },
)

CANONICAL_BUILD_STATES: frozenset[str] = frozenset(state.value for state in BuildStatus)
CANONICAL_RELEASE_STATES: frozenset[str] = frozenset(state.value for state in ReleaseStatus)
CANONICAL_OUTBOX_TARGET_STATES: frozenset[str] = frozenset(state.value for state in OutboxTargetStatus)
CANONICAL_ONTOLOGY_REVIEW_STATES: frozenset[str] = frozenset(
    {
        OntologyReviewStatus.ADVISORY.value,
        OntologyReviewStatus.ENFORCED.value,
        OntologyReviewStatus.REJECTED.value,
        OntologyReviewStatus.SUPERSEDED.value,
    },
)
CANONICAL_ONTOLOGY_VERIFY_VERDICTS: frozenset[str] = frozenset(verdict.value for verdict in OntologyVerifyVerdict)

STATE_MACHINES: dict[str, StateMachineSpec] = {
    "document_lifecycle": StateMachineSpec(
        key="document_lifecycle",
        title="文档业务生命周期状态机",
        owner_domain=DomainName.DOCUMENTS,
        states=CANONICAL_DOCUMENT_LIFECYCLE_STATES,
        initial_states=frozenset({DocumentLifecycleStatus.DRAFT.value}),
        terminal_states=frozenset({DocumentLifecycleStatus.DELETED.value}),
        transitions={
            DocumentLifecycleStatus.DRAFT.value: frozenset(
                {
                    DocumentLifecycleStatus.PENDING_EFFECTIVE.value,
                    DocumentLifecycleStatus.ACTIVE.value,
                    DocumentLifecycleStatus.ABOLISHED.value,
                    DocumentLifecycleStatus.DELETED.value,
                },
            ),
            DocumentLifecycleStatus.PENDING_EFFECTIVE.value: frozenset(
                {
                    DocumentLifecycleStatus.ACTIVE.value,
                    DocumentLifecycleStatus.ABOLISHED.value,
                    DocumentLifecycleStatus.DELETED.value,
                },
            ),
            DocumentLifecycleStatus.ACTIVE.value: frozenset(
                {
                    DocumentLifecycleStatus.ABOLISHED.value,
                    DocumentLifecycleStatus.SUPERSEDED_CASCADE.value,
                    DocumentLifecycleStatus.DELETED.value,
                },
            ),
            DocumentLifecycleStatus.ABOLISHED.value: frozenset({DocumentLifecycleStatus.DELETED.value}),
            DocumentLifecycleStatus.SUPERSEDED_CASCADE.value: frozenset({DocumentLifecycleStatus.DELETED.value}),
            DocumentLifecycleStatus.DELETED.value: frozenset(),
        },
        audited_reopen_transitions={},
    ),
    "ingest_run": StateMachineSpec(
        key="ingest_run",
        title="入库任务状态机",
        owner_domain=DomainName.INGESTION,
        states=CANONICAL_INGEST_RUN_STATES,
        initial_states=frozenset({IngestRunStatus.QUEUED.value}),
        terminal_states=frozenset(
            {
                IngestRunStatus.SUCCEEDED.value,
                IngestRunStatus.FAILED.value,
                IngestRunStatus.CANCELLED.value,
                IngestRunStatus.SUPERSEDED.value,
                IngestRunStatus.POISONED.value,
            },
        ),
        transitions={
            IngestRunStatus.QUEUED.value: frozenset(
                {
                    IngestRunStatus.RUNNING.value,
                    IngestRunStatus.CANCELLED.value,
                    IngestRunStatus.SUPERSEDED.value,
                },
            ),
            IngestRunStatus.RUNNING.value: frozenset(
                {
                    IngestRunStatus.SUCCEEDED.value,
                    IngestRunStatus.FAILED.value,
                    IngestRunStatus.RETRY_WAIT.value,
                    IngestRunStatus.CANCELLED.value,
                    IngestRunStatus.SUPERSEDED.value,
                    IngestRunStatus.POISONED.value,
                },
            ),
            IngestRunStatus.RETRY_WAIT.value: frozenset(
                {
                    IngestRunStatus.QUEUED.value,
                    IngestRunStatus.CANCELLED.value,
                    IngestRunStatus.SUPERSEDED.value,
                },
            ),
            IngestRunStatus.SUCCEEDED.value: frozenset(),
            IngestRunStatus.FAILED.value: frozenset(),
            IngestRunStatus.CANCELLED.value: frozenset(),
            IngestRunStatus.SUPERSEDED.value: frozenset(),
            IngestRunStatus.POISONED.value: frozenset(),
        },
        audited_reopen_transitions={},
    ),
    "build": StateMachineSpec(
        key="build",
        title="构建状态机",
        owner_domain=DomainName.PUBLICATION,
        states=CANONICAL_BUILD_STATES,
        initial_states=frozenset({BuildStatus.STAGING.value}),
        terminal_states=frozenset(
            {
                BuildStatus.RETIRED.value,
                BuildStatus.DISCARDED.value,
            },
        ),
        transitions={
            BuildStatus.STAGING.value: frozenset(
                {
                    BuildStatus.INDEXING.value,
                    BuildStatus.DISCARDED.value,
                },
            ),
            BuildStatus.INDEXING.value: frozenset(
                {
                    BuildStatus.VERIFIED.value,
                    BuildStatus.DISCARDED.value,
                },
            ),
            BuildStatus.VERIFIED.value: frozenset(
                {
                    BuildStatus.PUBLISHED.value,
                    BuildStatus.DISCARDED.value,
                },
            ),
            BuildStatus.PUBLISHED.value: frozenset({BuildStatus.RETIRED.value}),
            BuildStatus.RETIRED.value: frozenset(),
            BuildStatus.DISCARDED.value: frozenset(),
        },
        audited_reopen_transitions={},
    ),
    "release": StateMachineSpec(
        key="release",
        title="方案发布状态机",
        owner_domain=DomainName.RELEASES,
        states=CANONICAL_RELEASE_STATES,
        initial_states=frozenset({ReleaseStatus.DRAFT.value}),
        terminal_states=frozenset({ReleaseStatus.DEPRECATED.value}),
        transitions={
            ReleaseStatus.DRAFT.value: frozenset({ReleaseStatus.PUBLISHED.value}),
            ReleaseStatus.PUBLISHED.value: frozenset({ReleaseStatus.DEPRECATED.value}),
            ReleaseStatus.DEPRECATED.value: frozenset(),
        },
        audited_reopen_transitions={},
    ),
    "outbox_target": StateMachineSpec(
        key="outbox_target",
        title="发件箱目标投递状态机",
        owner_domain=DomainName.PUBLICATION,
        states=CANONICAL_OUTBOX_TARGET_STATES,
        initial_states=frozenset({OutboxTargetStatus.PENDING.value}),
        terminal_states=frozenset({OutboxTargetStatus.DELIVERED.value}),
        transitions={
            OutboxTargetStatus.PENDING.value: frozenset({OutboxTargetStatus.IN_FLIGHT.value}),
            OutboxTargetStatus.IN_FLIGHT.value: frozenset(
                {
                    OutboxTargetStatus.DELIVERED.value,
                    OutboxTargetStatus.RETRY_WAIT.value,
                    OutboxTargetStatus.DEAD.value,
                },
            ),
            OutboxTargetStatus.RETRY_WAIT.value: frozenset(
                {
                    OutboxTargetStatus.IN_FLIGHT.value,
                    OutboxTargetStatus.DEAD.value,
                },
            ),
            OutboxTargetStatus.DELIVERED.value: frozenset(),
            OutboxTargetStatus.DEAD.value: frozenset(),
        },
        audited_reopen_transitions={
            OutboxTargetStatus.DEAD.value: frozenset({OutboxTargetStatus.PENDING.value}),
        },
    ),
    "ontology_review": StateMachineSpec(
        key="ontology_review",
        title="可执行本体生效档位与演化状态机",
        owner_domain=DomainName.VOCABULARY,
        states=CANONICAL_ONTOLOGY_REVIEW_STATES,
        initial_states=frozenset({OntologyReviewStatus.ADVISORY.value}),
        terminal_states=frozenset(
            {
                OntologyReviewStatus.REJECTED.value,
                OntologyReviewStatus.SUPERSEDED.value,
            },
        ),
        transitions={
            OntologyReviewStatus.ADVISORY.value: frozenset(
                {
                    OntologyReviewStatus.ENFORCED.value,
                    OntologyReviewStatus.REJECTED.value,
                    OntologyReviewStatus.SUPERSEDED.value,
                },
            ),
            OntologyReviewStatus.ENFORCED.value: frozenset(
                {
                    OntologyReviewStatus.ADVISORY.value,
                    OntologyReviewStatus.REJECTED.value,
                    OntologyReviewStatus.SUPERSEDED.value,
                },
            ),
            OntologyReviewStatus.REJECTED.value: frozenset(),
            OntologyReviewStatus.SUPERSEDED.value: frozenset(),
        },
        audited_reopen_transitions={},
    ),
}


def evaluate_state_transition(machine_key: str, source: str, target: str) -> TransitionPermission:
    """评估指定状态机内 source -> target 转换的授权级别。"""
    spec = STATE_MACHINES.get(machine_key)
    if spec is None:
        return TransitionPermission.FORBIDDEN
    return spec.evaluate_transition(source, target)


def is_valid_state_transition(
    machine_key: str,
    source: str,
    target: str,
    *,
    allow_audited: bool = False,
) -> bool:
    """校验指定状态机内 source -> target 转换是否被基线契约允许。"""
    spec = STATE_MACHINES.get(machine_key)
    if spec is None:
        return False
    return spec.is_valid_transition(source, target, allow_audited=allow_audited)


COMMAND_TRANSITION_SPECS: tuple[CommandTransitionSpec, ...] = (
    CommandTransitionSpec(
        command="accept_submission",
        title="受理入库提交",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.CATALOG,
            DomainName.RELEASES,
            DomainName.DOCUMENTS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "document_lifecycle",
            "ingest_run",
            "outbox_target",
        ),
        state_transitions=(
            ("document_lifecycle", "*", DocumentLifecycleStatus.DRAFT.value),
            ("ingest_run", "*", IngestRunStatus.QUEUED.value),
            ("outbox_target", "*", OutboxTargetStatus.PENDING.value),
        ),
        guards=(
            "caller_authorized_for_target_kb",
            "raw_source_verified_within_budget",
            "directory_and_active_release_valid",
            "submission_idempotency_checked",
        ),
        atomic_writes=(
            "register_immutable_source_version",
            "record_submission_idempotency_key",
            "create_queued_ingest_run",
            "enqueue_dispatch_outbox_event_via_publication",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="claim_run",
        title="Worker 认领任务",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "ingest_run",
            "build",
        ),
        state_transitions=(
            ("ingest_run", IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value),
            ("build", "*", BuildStatus.STAGING.value),
        ),
        guards=(
            "run_status_is_queued",
            "target_doc_not_deleted_or_superseded",
            "no_active_unexpired_lease_holder",
        ),
        atomic_writes=(
            "cas_run_to_running_and_increment_epoch",
            "bind_worker_owner_and_lease_expiry",
            "allocate_new_staging_build_uid",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="renew_lease_and_progress",
        title="续租与阶段进度更新",
        owner_domain=DomainName.INGESTION,
        participating_domains=(DomainName.INGESTION,),
        target_machines=("ingest_run",),
        state_transitions=(),
        guards=(
            "run_status_is_running",
            "owner_matches_current_holder",
            "expected_epoch_matches",
            "lease_unexpired",
        ),
        atomic_writes=(
            "extend_heartbeat_and_lease_expiry",
            "update_stage_and_checkpoint_ref",
        ),
        conflict_kinds=(
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="fail_run_permanently",
        title="确定失败终结任务",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "ingest_run",
            "build",
        ),
        state_transitions=(
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.FAILED.value),
            ("build", BuildStatus.STAGING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.INDEXING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.VERIFIED.value, BuildStatus.DISCARDED.value),
        ),
        guards=(
            "run_status_is_running",
            "owner_matches_current_holder",
            "expected_epoch_matches",
            "lease_unexpired",
            "expected_build_matches",
            "unrecoverable_error_or_retry_budget_exhausted",
        ),
        atomic_writes=(
            "cas_run_to_failed_with_stage_and_error",
            "mark_unreleased_build_discarded",
            "preserve_existing_active_pointer",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="report_transient_failure",
        title="在途 Worker 上报临时故障进入退避重试",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "ingest_run",
            "build",
        ),
        state_transitions=(
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.RETRY_WAIT.value),
            ("build", BuildStatus.STAGING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.INDEXING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.VERIFIED.value, BuildStatus.DISCARDED.value),
        ),
        guards=(
            "run_status_is_running",
            "owner_matches_current_holder",
            "expected_epoch_matches",
            "lease_unexpired",
            "expected_build_matches",
        ),
        atomic_writes=(
            "discard_unreleased_staging_build",
            "cas_run_to_retry_wait_with_next_retry_time",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="reclaim_expired_attempt",
        title="对账器回收已过期租约（并按阈值触发毒文档隔离）",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "ingest_run",
            "build",
        ),
        state_transitions=(
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.RETRY_WAIT.value),
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.POISONED.value),
            ("build", BuildStatus.STAGING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.INDEXING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.VERIFIED.value, BuildStatus.DISCARDED.value),
        ),
        guards=(
            "run_status_is_running",
            "expected_epoch_matches",
            "lease_verified_expired",
            "expected_build_matches",
        ),
        atomic_writes=(
            "discard_unreleased_staging_build",
            "increment_crash_counter_and_clear_expired_lease",
            "cas_run_to_retry_wait_or_poisoned_at_threshold_4",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="enqueue_due_retry",
        title="退避到期任务重新入队并补投派发事件",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "ingest_run",
            "outbox_target",
        ),
        state_transitions=(
            ("ingest_run", IngestRunStatus.RETRY_WAIT.value, IngestRunStatus.QUEUED.value),
            ("outbox_target", "*", OutboxTargetStatus.PENDING.value),
        ),
        guards=(
            "run_status_is_retry_wait",
            "retry_backoff_due",
            "target_doc_not_deleted_or_superseded",
        ),
        atomic_writes=(
            "cas_run_from_retry_wait_to_queued",
            "enqueue_dispatch_outbox_event_via_publication",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="verify_build_index",
        title="目标索引逐项核验",
        owner_domain=DomainName.PUBLICATION,
        participating_domains=(
            DomainName.PUBLICATION,
            DomainName.INGESTION,
        ),
        target_machines=("build",),
        state_transitions=(
            ("build", BuildStatus.STAGING.value, BuildStatus.INDEXING.value),
            ("build", BuildStatus.INDEXING.value, BuildStatus.VERIFIED.value),
        ),
        guards=(
            "owner_matches_current_holder",
            "build_belongs_to_active_run_and_epoch",
            "lease_unexpired",
            "all_target_index_items_succeeded_and_refreshed",
            "manifest_chunk_count_and_dimensions_verified",
        ),
        atomic_writes=(
            "cas_build_from_indexing_to_verified",
            "persist_verification_manifest",
        ),
        conflict_kinds=(
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="publish_verified_build",
        title="原子发布切换生效构建",
        owner_domain=DomainName.PUBLICATION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.PUBLICATION,
            DomainName.DOCUMENTS,
            DomainName.INGESTION,
            DomainName.RELEASES,
        ),
        target_machines=(
            "build",
            "document_lifecycle",
            "ingest_run",
            "outbox_target",
        ),
        state_transitions=(
            ("build", BuildStatus.VERIFIED.value, BuildStatus.PUBLISHED.value),
            ("build", BuildStatus.PUBLISHED.value, BuildStatus.RETIRED.value),
            ("document_lifecycle", DocumentLifecycleStatus.DRAFT.value, DocumentLifecycleStatus.ACTIVE.value),
            ("document_lifecycle", DocumentLifecycleStatus.DRAFT.value, DocumentLifecycleStatus.PENDING_EFFECTIVE.value),
            ("document_lifecycle", DocumentLifecycleStatus.DRAFT.value, DocumentLifecycleStatus.ABOLISHED.value),
            ("document_lifecycle", DocumentLifecycleStatus.PENDING_EFFECTIVE.value, DocumentLifecycleStatus.ACTIVE.value),
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.SUCCEEDED.value),
            ("outbox_target", "*", OutboxTargetStatus.PENDING.value),
        ),
        guards=(
            "lock_binding_pointer_and_run_in_single_tx",
            "verify_version_generation_epoch_expected_build_and_lease",
            "verify_not_cancelled_and_not_deleted",
            "evaluate_effective_date_and_supersession_lineage",
        ),
        atomic_writes=(
            "switch_generation_active_build_pointer_to_published",
            "retire_previous_published_build",
            "apply_document_lifecycle_and_relations",
            "cas_run_to_succeeded_with_outcome",
            "enqueue_cleanup_and_webhook_outbox_events",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STALE_EPOCH_FENCED,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="cancel_or_supersede_run",
        title="取消或被新目标取代",
        owner_domain=DomainName.INGESTION,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.INGESTION,
            DomainName.PUBLICATION,
        ),
        target_machines=(
            "ingest_run",
            "build",
        ),
        state_transitions=(
            ("ingest_run", IngestRunStatus.QUEUED.value, IngestRunStatus.CANCELLED.value),
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.CANCELLED.value),
            ("ingest_run", IngestRunStatus.RETRY_WAIT.value, IngestRunStatus.CANCELLED.value),
            ("ingest_run", IngestRunStatus.QUEUED.value, IngestRunStatus.SUPERSEDED.value),
            ("ingest_run", IngestRunStatus.RUNNING.value, IngestRunStatus.SUPERSEDED.value),
            ("ingest_run", IngestRunStatus.RETRY_WAIT.value, IngestRunStatus.SUPERSEDED.value),
            ("build", BuildStatus.STAGING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.INDEXING.value, BuildStatus.DISCARDED.value),
            ("build", BuildStatus.VERIFIED.value, BuildStatus.DISCARDED.value),
        ),
        guards=(
            "target_run_in_non_terminal_state",
            "command_targets_exact_run_uid",
        ),
        atomic_writes=(
            "cas_run_to_cancelled_or_superseded",
            "invalidate_active_lease_and_discard_unreleased_build",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="delete_or_abolish_document",
        title="删除或废止文档与级联修订单",
        owner_domain=DomainName.DOCUMENTS,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.DOCUMENTS,
            DomainName.PUBLICATION,
            DomainName.VOCABULARY,
        ),
        target_machines=(
            "document_lifecycle",
            "outbox_target",
        ),
        state_transitions=(
            ("document_lifecycle", DocumentLifecycleStatus.DRAFT.value, DocumentLifecycleStatus.DELETED.value),
            ("document_lifecycle", DocumentLifecycleStatus.PENDING_EFFECTIVE.value, DocumentLifecycleStatus.DELETED.value),
            ("document_lifecycle", DocumentLifecycleStatus.ACTIVE.value, DocumentLifecycleStatus.DELETED.value),
            ("document_lifecycle", DocumentLifecycleStatus.ABOLISHED.value, DocumentLifecycleStatus.DELETED.value),
            ("document_lifecycle", DocumentLifecycleStatus.SUPERSEDED_CASCADE.value, DocumentLifecycleStatus.DELETED.value),
            ("document_lifecycle", DocumentLifecycleStatus.ACTIVE.value, DocumentLifecycleStatus.ABOLISHED.value),
            ("document_lifecycle", DocumentLifecycleStatus.PENDING_EFFECTIVE.value, DocumentLifecycleStatus.ABOLISHED.value),
            ("document_lifecycle", DocumentLifecycleStatus.ACTIVE.value, DocumentLifecycleStatus.SUPERSEDED_CASCADE.value),
            ("outbox_target", "*", OutboxTargetStatus.PENDING.value),
        ),
        guards=(
            "admin_permission_verified",
            "expected_document_revision_matches",
        ),
        atomic_writes=(
            "transition_document_to_deleted_or_abolished_and_record_supersession",
            "cascade_active_amends_to_superseded_cascade",
            "deactivate_dependent_ontology_rules_in_tx",
            "revoke_read_visibility_immediately_in_pg",
            "enqueue_async_index_and_artifact_cleanup_outbox",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
        requires_audit=True,
    ),
    CommandTransitionSpec(
        command="replay_dead_outbox_target",
        title="受审计的发件箱死信目标人工重放",
        owner_domain=DomainName.OPERATIONS,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.OPERATIONS,
            DomainName.PUBLICATION,
        ),
        target_machines=("outbox_target",),
        state_transitions=(("outbox_target", OutboxTargetStatus.DEAD.value, OutboxTargetStatus.PENDING.value),),
        guards=(
            "operator_admin_authorized",
            "target_status_is_dead",
            "audit_reason_and_idempotency_key_provided",
        ),
        atomic_writes=(
            "cas_outbox_target_from_dead_to_pending",
            "reset_outbox_retry_window_and_record_replay_idempotency_key",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
        requires_audit=True,
    ),
)


AUXILIARY_STATE_COMMAND_SPECS: tuple[CommandTransitionSpec, ...] = (
    CommandTransitionSpec(
        command="register_immutable_release",
        title="编译并发布不可变方案版本",
        owner_domain=DomainName.RELEASES,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.RELEASES,
        ),
        target_machines=("release",),
        state_transitions=(
            ("release", "*", ReleaseStatus.DRAFT.value),
            ("release", ReleaseStatus.DRAFT.value, ReleaseStatus.PUBLISHED.value),
        ),
        guards=(
            "admin_permission_verified",
            "release_plan_compiled_and_valid",
            "release_code_unique_in_scope",
        ),
        atomic_writes=(
            "insert_immutable_release_snapshot_and_digest",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="deprecate_release",
        title="弃用已发布方案版本",
        owner_domain=DomainName.RELEASES,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.RELEASES,
        ),
        target_machines=("release",),
        state_transitions=(("release", ReleaseStatus.PUBLISHED.value, ReleaseStatus.DEPRECATED.value),),
        guards=(
            "admin_permission_verified",
            "release_not_referenced_by_active_binding",
        ),
        atomic_writes=(
            "cas_release_from_published_to_deprecated",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
        requires_audit=True,
    ),
    CommandTransitionSpec(
        command="advance_outbox_target_delivery",
        title="推进发件箱单目标投递状态",
        owner_domain=DomainName.PUBLICATION,
        participating_domains=(DomainName.PUBLICATION,),
        target_machines=("outbox_target",),
        state_transitions=(
            ("outbox_target", OutboxTargetStatus.PENDING.value, OutboxTargetStatus.IN_FLIGHT.value),
            ("outbox_target", OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.DELIVERED.value),
            ("outbox_target", OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.RETRY_WAIT.value),
            ("outbox_target", OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.DEAD.value),
            ("outbox_target", OutboxTargetStatus.RETRY_WAIT.value, OutboxTargetStatus.IN_FLIGHT.value),
            ("outbox_target", OutboxTargetStatus.RETRY_WAIT.value, OutboxTargetStatus.DEAD.value),
        ),
        guards=(
            "outbox_target_dedup_key_matches",
            "outbox_delivery_lease_valid_or_retry_due",
        ),
        atomic_writes=(
            "cas_outbox_target_delivery_state_and_mask",
            "update_next_delivery_time_or_dead_reason",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
    ),
    CommandTransitionSpec(
        command="govern_ontology_rule_lifecycle",
        title="可执行本体生效档位流转、换版降级与审计纠偏发布",
        owner_domain=DomainName.VOCABULARY,
        participating_domains=(
            DomainName.ACCESS,
            DomainName.VOCABULARY,
        ),
        target_machines=("ontology_review",),
        state_transitions=(
            ("ontology_review", "*", OntologyReviewStatus.ADVISORY.value),
            ("ontology_review", OntologyReviewStatus.ADVISORY.value, OntologyReviewStatus.ENFORCED.value),
            ("ontology_review", OntologyReviewStatus.ADVISORY.value, OntologyReviewStatus.REJECTED.value),
            ("ontology_review", OntologyReviewStatus.ADVISORY.value, OntologyReviewStatus.SUPERSEDED.value),
            ("ontology_review", OntologyReviewStatus.ENFORCED.value, OntologyReviewStatus.ADVISORY.value),
            ("ontology_review", OntologyReviewStatus.ENFORCED.value, OntologyReviewStatus.REJECTED.value),
            ("ontology_review", OntologyReviewStatus.ENFORCED.value, OntologyReviewStatus.SUPERSEDED.value),
        ),
        guards=(
            "ontology_quality_gate_and_source_provenance_verified",
            "golden_regression_suite_passed_and_admin_certified_for_enforced",
        ),
        atomic_writes=(
            "cas_ontology_enforcement_status_and_release_snapshot",
            "record_negative_fingerprint_or_golden_regression_case",
            "append_audit_log",
        ),
        conflict_kinds=(
            TransitionConflictKind.REPLAY_IDEMPOTENT,
            TransitionConflictKind.STATE_CONFLICT,
        ),
        requires_audit=True,
    ),
)

ALL_STATE_COMMAND_SPECS: tuple[CommandTransitionSpec, ...] = (
    *COMMAND_TRANSITION_SPECS,
    *AUXILIARY_STATE_COMMAND_SPECS,
)

CORE_PIPELINE_STATE_MACHINES: tuple[str, ...] = (
    "document_lifecycle",
    "ingest_run",
    "build",
)

MANDATORY_COMMAND_GUARDS: dict[str, frozenset[str]] = {
    "accept_submission": frozenset(
        {
            "caller_authorized_for_target_kb",
            "raw_source_verified_within_budget",
            "directory_and_active_release_valid",
            "submission_idempotency_checked",
        },
    ),
    "claim_run": frozenset(
        {
            "run_status_is_queued",
            "target_doc_not_deleted_or_superseded",
            "no_active_unexpired_lease_holder",
        },
    ),
    "renew_lease_and_progress": frozenset(
        {
            "run_status_is_running",
            "owner_matches_current_holder",
            "expected_epoch_matches",
            "lease_unexpired",
        },
    ),
    "fail_run_permanently": frozenset(
        {
            "run_status_is_running",
            "owner_matches_current_holder",
            "expected_epoch_matches",
            "lease_unexpired",
            "expected_build_matches",
            "unrecoverable_error_or_retry_budget_exhausted",
        },
    ),
    "report_transient_failure": frozenset(
        {
            "run_status_is_running",
            "owner_matches_current_holder",
            "expected_epoch_matches",
            "lease_unexpired",
            "expected_build_matches",
        },
    ),
    "reclaim_expired_attempt": frozenset(
        {
            "run_status_is_running",
            "expected_epoch_matches",
            "expected_build_matches",
            "lease_verified_expired",
        },
    ),
    "enqueue_due_retry": frozenset(
        {
            "run_status_is_retry_wait",
            "retry_backoff_due",
            "target_doc_not_deleted_or_superseded",
        },
    ),
    "verify_build_index": frozenset(
        {
            "owner_matches_current_holder",
            "build_belongs_to_active_run_and_epoch",
            "lease_unexpired",
            "all_target_index_items_succeeded_and_refreshed",
            "manifest_chunk_count_and_dimensions_verified",
        },
    ),
    "publish_verified_build": frozenset(
        {
            "lock_binding_pointer_and_run_in_single_tx",
            "verify_version_generation_epoch_expected_build_and_lease",
            "verify_not_cancelled_and_not_deleted",
            "evaluate_effective_date_and_supersession_lineage",
        },
    ),
    "cancel_or_supersede_run": frozenset(
        {
            "target_run_in_non_terminal_state",
            "command_targets_exact_run_uid",
        },
    ),
    "delete_or_abolish_document": frozenset(
        {
            "admin_permission_verified",
            "expected_document_revision_matches",
        },
    ),
    "replay_dead_outbox_target": frozenset(
        {
            "operator_admin_authorized",
            "target_status_is_dead",
            "audit_reason_and_idempotency_key_provided",
        },
    ),
    "register_immutable_release": frozenset(
        {
            "admin_permission_verified",
            "release_plan_compiled_and_valid",
            "release_code_unique_in_scope",
        },
    ),
    "deprecate_release": frozenset(
        {
            "admin_permission_verified",
            "release_not_referenced_by_active_binding",
        },
    ),
    "advance_outbox_target_delivery": frozenset(
        {
            "outbox_target_dedup_key_matches",
            "outbox_delivery_lease_valid_or_retry_due",
        },
    ),
    "govern_ontology_rule_lifecycle": frozenset(
        {
            "ontology_quality_gate_and_source_provenance_verified",
            "golden_regression_suite_passed_and_admin_certified_for_enforced",
        },
    ),
}

UNRELEASED_BUILD_STATES: frozenset[str] = frozenset(
    {
        BuildStatus.STAGING.value,
        BuildStatus.INDEXING.value,
        BuildStatus.VERIFIED.value,
    },
)

MANDATORY_AUDITED_COMMANDS: frozenset[str] = frozenset(
    {
        "delete_or_abolish_document",
        "replay_dead_outbox_target",
        "deprecate_release",
        "govern_ontology_rule_lifecycle",
    },
)

POISON_CRASH_THRESHOLD = 4


@dataclass(frozen=True, slots=True)
class ReclaimContractDecision:
    """失联租约回收（reclaim_expired_attempt）契约判定结果。"""

    accepted: bool
    reason: str
    conflict_kind: TransitionConflictKind | None
    next_run_status: str
    next_crash_count: int
    next_build_status: str | None


def evaluate_reclaim_attempt_contract(
    *,
    run_status: str,
    current_epoch: int,
    expected_epoch: int,
    current_build_uid: str | None,
    expected_build_uid: str,
    current_build_status: str | None,
    lease_verified_expired: bool,
    prior_crash_count: int,
) -> ReclaimContractDecision:
    """按严格四条件 AND 守卫评估失联回收契约（覆盖 16 种真值组合与连续 4 次崩溃隔离）。"""
    if run_status != IngestRunStatus.RUNNING.value:
        conflict_kind = (
            TransitionConflictKind.REPLAY_IDEMPOTENT
            if run_status in {IngestRunStatus.RETRY_WAIT.value, IngestRunStatus.POISONED.value}
            else TransitionConflictKind.STATE_CONFLICT
        )
        return ReclaimContractDecision(
            accepted=False,
            reason="run_not_running",
            conflict_kind=conflict_kind,
            next_run_status=run_status,
            next_crash_count=prior_crash_count,
            next_build_status=current_build_status,
        )

    if current_epoch != expected_epoch:
        return ReclaimContractDecision(
            accepted=False,
            reason="epoch_mismatch",
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            next_run_status=run_status,
            next_crash_count=prior_crash_count,
            next_build_status=current_build_status,
        )

    if not current_build_uid or current_build_uid != expected_build_uid:
        return ReclaimContractDecision(
            accepted=False,
            reason="build_mismatch",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            next_run_status=run_status,
            next_crash_count=prior_crash_count,
            next_build_status=current_build_status,
        )

    if not lease_verified_expired:
        return ReclaimContractDecision(
            accepted=False,
            reason="lease_not_expired",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            next_run_status=run_status,
            next_crash_count=prior_crash_count,
            next_build_status=current_build_status,
        )

    if current_build_status not in UNRELEASED_BUILD_STATES:
        return ReclaimContractDecision(
            accepted=False,
            reason="build_not_unreleased",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            next_run_status=run_status,
            next_crash_count=prior_crash_count,
            next_build_status=current_build_status,
        )

    if prior_crash_count < 0 or prior_crash_count >= POISON_CRASH_THRESHOLD:
        return ReclaimContractDecision(
            accepted=False,
            reason="crash_budget_already_exhausted",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            next_run_status=run_status,
            next_crash_count=prior_crash_count,
            next_build_status=current_build_status,
        )

    next_crash_count = prior_crash_count + 1
    next_run_status = IngestRunStatus.POISONED.value if next_crash_count >= POISON_CRASH_THRESHOLD else IngestRunStatus.RETRY_WAIT.value
    return ReclaimContractDecision(
        accepted=True,
        reason="reclaimed",
        conflict_kind=None,
        next_run_status=next_run_status,
        next_crash_count=next_crash_count,
        next_build_status=BuildStatus.DISCARDED.value,
    )


def evaluate_due_retry_enqueue_contract(
    *,
    run_status: str,
    retry_backoff_due: bool,
    target_doc_deleted_or_superseded: bool,
) -> bool:
    """评估退避到期任务重新入队（enqueue_due_retry）契约：仅 RETRY_WAIT、已到期且目标仍有效时放行。"""
    return run_status == IngestRunStatus.RETRY_WAIT.value and retry_backoff_due and not target_doc_deleted_or_superseded


def validate_domain_contract_registry(
    *,
    domains: dict[DomainName, DomainBoundarySpec] = DOMAIN_SPECS,
    machines: dict[str, StateMachineSpec] = STATE_MACHINES,
    commands: Sequence[CommandTransitionSpec] = COMMAND_TRANSITION_SPECS,
    auxiliary_commands: Sequence[CommandTransitionSpec] = AUXILIARY_STATE_COMMAND_SPECS,
    mandatory_guards: Mapping[str, frozenset[str]] = MANDATORY_COMMAND_GUARDS,
    mandatory_audited_commands: frozenset[str] = MANDATORY_AUDITED_COMMANDS,
) -> list[str]:
    """双向静态交叉校验领域目录、六类状态机、核心/辅助命令边覆盖与必要守卫一致性，返回全部违规项列表。"""
    errors: list[str] = []

    for domain_key, spec in domains.items():
        if not spec.read_only:
            continue
        if spec.owned_current_tables:
            errors.append(f"只读业务域 {domain_key.value} 不得拥有现存写表: {list(spec.owned_current_tables)}")
        if spec.planned_tables:
            errors.append(f"只读业务域 {domain_key.value} 不得拥有规划写表: {list(spec.planned_tables)}")
        if spec.exclusive_commands:
            errors.append(f"只读业务域 {domain_key.value} 不得拥有写命令: {list(spec.exclusive_commands)}")

    for key, machine in machines.items():
        owner_spec = domains.get(machine.owner_domain)
        if owner_spec is None:
            errors.append(f"状态机 {key} 的所有者 {machine.owner_domain.value} 未在领域目录中注册")
        elif owner_spec.read_only:
            errors.append(f"只读业务域 {machine.owner_domain.value} 不得拥有状态机 {key}")
        if not machine.initial_states.issubset(machine.states):
            errors.append(f"状态机 {key} 初始状态越界: {sorted(machine.initial_states - machine.states)}")
        if not machine.terminal_states.issubset(machine.states):
            errors.append(f"状态机 {key} 终态越界: {sorted(machine.terminal_states - machine.states)}")
        if set(machine.transitions.keys()) != machine.states:
            errors.append(f"状态机 {key} 常规转换表键集合与状态集不一致")
        for src, targets in machine.transitions.items():
            if not targets.issubset(machine.states):
                errors.append(f"状态机 {key}.{src} 存在未声明目标状态: {sorted(targets - machine.states)}")
        errors.extend(f"状态机 {key} 终态 {terminal} 不允许定义常规出边" for terminal in machine.terminal_states if machine.transitions.get(terminal))
        for src, targets in machine.audited_reopen_transitions.items():
            if src not in machine.states or not targets.issubset(machine.states):
                errors.append(f"状态机 {key} 受审计重开转换 {src} -> {sorted(targets)} 含未声明状态")
            if src in machine.terminal_states and targets:
                errors.append(f"状态机 {key} 终态 {src} 不允许在 audited_reopen_transitions 中定义重开出边: {sorted(targets)}")

    all_commands = (*commands, *auxiliary_commands)
    core_command_names = {cmd.command for cmd in commands}
    seen_commands: set[str] = set()
    covered_core_edges: set[tuple[str, str, str]] = set()
    covered_all_edges: set[tuple[str, str, str]] = set()
    covered_audited_edges: set[tuple[str, str, str]] = set()

    for cmd in all_commands:
        if cmd.command in seen_commands:
            errors.append(f"命令名称重复: {cmd.command}")
        seen_commands.add(cmd.command)

        owner_spec = domains.get(cmd.owner_domain)
        if owner_spec is None:
            errors.append(f"命令 {cmd.command} 的所有者 {cmd.owner_domain.value} 未在领域目录中注册")
        else:
            if owner_spec.read_only:
                errors.append(f"只读业务域 {cmd.owner_domain.value} 不得拥有写命令 {cmd.command}")
            if cmd.command not in owner_spec.exclusive_commands:
                errors.append(f"命令 {cmd.command} 未登记在所有者 {cmd.owner_domain.value}.exclusive_commands 中")

        if cmd.owner_domain not in cmd.participating_domains:
            errors.append(f"命令 {cmd.command} 的 participating_domains 必须包含所有者 {cmd.owner_domain.value}")
        for domain in cmd.participating_domains:
            part_spec = domains.get(domain)
            if part_spec is None:
                errors.append(f"命令 {cmd.command} 引用了未注册参与域 {domain.value}")
            elif part_spec.read_only:
                errors.append(f"写命令 {cmd.command} 不得将只读业务域 {domain.value} 列入 participating_domains")

        if cmd.command in mandatory_audited_commands:
            if not cmd.requires_audit:
                errors.append(f"高危命令 {cmd.command} 必须设置 requires_audit=True")
            if DomainName.ACCESS not in cmd.participating_domains:
                errors.append(f"高危命令 {cmd.command} 的 participating_domains 必须包含 access")

        if "append_audit_log" in cmd.atomic_writes and DomainName.ACCESS not in cmd.participating_domains:
            errors.append(f"命令 {cmd.command} 在 atomic_writes 中声明了 append_audit_log，但 participating_domains 未包含 access")

        for machine_key in cmd.target_machines:
            target_machine = machines.get(machine_key)
            if target_machine is None:
                errors.append(f"命令 {cmd.command} 引用了未注册状态机 {machine_key}")
                continue
            if target_machine.owner_domain not in cmd.participating_domains:
                errors.append(
                    f"命令 {cmd.command} 操作状态机 {machine_key}（所有者 {target_machine.owner_domain.value}），但 participating_domains 未声明该领域",
                )

        if not cmd.guards:
            errors.append(f"命令 {cmd.command} 缺少守卫条件声明")
        if not cmd.atomic_writes:
            errors.append(f"命令 {cmd.command} 缺少原子写入声明")
        if not cmd.conflict_kinds:
            errors.append(f"命令 {cmd.command} 缺少冲突分类声明")

        guard_set = frozenset(cmd.guards)
        if "lease_unexpired" in guard_set and "lease_verified_expired" in guard_set:
            errors.append(f"命令 {cmd.command} 不得同时声明互斥租约守卫 lease_unexpired 与 lease_verified_expired")

        required_guards = mandatory_guards.get(cmd.command, frozenset())
        missing_guards = sorted(required_guards - guard_set)
        if missing_guards:
            errors.append(f"命令 {cmd.command} 缺少必要守卫条件: {missing_guards}")

        # 结构性安全不变量校验：在途持有者操作必须同时校验 RUNNING、epoch 与有效租约；失联回收必须具备四条件；丢弃未发布构建必须覆盖全部未发布状态。
        run_edges_from_running = [dst for m_key, src, dst in cmd.state_transitions if m_key == "ingest_run" and src == IngestRunStatus.RUNNING.value]
        if run_edges_from_running and "owner_matches_current_holder" in guard_set:
            errors.extend(
                f"在途持有者命令 {cmd.command} 缺少结构性守卫 {req}"
                for req in ("run_status_is_running", "expected_epoch_matches", "lease_unexpired")
                if req not in guard_set
            )
        if IngestRunStatus.POISONED.value in run_edges_from_running:
            errors.extend(
                f"失联隔离命令 {cmd.command} 缺少四条件必要守卫 {req}"
                for req in ("run_status_is_running", "expected_epoch_matches", "expected_build_matches", "lease_verified_expired")
                if req not in guard_set
            )
        if "build" in cmd.target_machines and any(m_key == "build" and dst == BuildStatus.DISCARDED.value for m_key, _, dst in cmd.state_transitions):
            discard_sources = {src for m_key, src, dst in cmd.state_transitions if m_key == "build" and dst == BuildStatus.DISCARDED.value}
            missing_discard_sources = sorted(UNRELEASED_BUILD_STATES - discard_sources)
            if missing_discard_sources:
                errors.append(f"命令 {cmd.command} 丢弃未发布构建时未覆盖全部未发布状态，缺少: {missing_discard_sources}")

        for machine_key, src, dst in cmd.state_transitions:
            if machine_key not in cmd.target_machines:
                errors.append(f"命令 {cmd.command} 的转换 ({machine_key}, {src} -> {dst}) 未声明在 target_machines 中")
                continue
            edge_machine = machines.get(machine_key)
            if edge_machine is None:
                continue
            edge = (machine_key, src, dst)
            if src == "*":
                if dst not in edge_machine.initial_states:
                    errors.append(f"命令 {cmd.command} 创建 {machine_key} 目标状态 {dst} 不属于初始状态 {sorted(edge_machine.initial_states)}")
                else:
                    covered_all_edges.add(edge)
                    if cmd.command in core_command_names:
                        covered_core_edges.add(edge)
                continue
            permission = edge_machine.evaluate_transition(src, dst)
            if permission == TransitionPermission.FORBIDDEN:
                errors.append(f"命令 {cmd.command} 声明了非法状态转换: {machine_key} {src} -> {dst}")
            elif permission == TransitionPermission.ALLOWED:
                covered_all_edges.add(edge)
                if cmd.command in core_command_names:
                    covered_core_edges.add(edge)
            elif permission == TransitionPermission.REQUIRES_AUDITED_COMMAND:
                if not cmd.requires_audit:
                    errors.append(f"命令 {cmd.command} 执行受审计特殊转换 {machine_key} {src} -> {dst}，必须设置 requires_audit=True")
                if DomainName.ACCESS not in cmd.participating_domains:
                    errors.append(f"命令 {cmd.command} 执行受审计特殊转换 {machine_key} {src} -> {dst}，participating_domains 必须包含 access")
                covered_audited_edges.add(edge)
                covered_all_edges.add(edge)
                if cmd.command in core_command_names:
                    covered_core_edges.add(edge)

    # 反向核对：每个状态机的初始状态、每条允许边与受审计重开边都必须有获授权命令覆盖，杜绝无主幽灵边。
    for machine_key, machine in machines.items():
        for init_state in sorted(machine.initial_states):
            init_edge = (machine_key, "*", init_state)
            if init_edge not in covered_all_edges:
                errors.append(f"状态机 {machine_key} 初始创建边 * -> {init_state} 缺少获授权命令覆盖")
            if machine_key in CORE_PIPELINE_STATE_MACHINES and init_edge not in covered_core_edges:
                errors.append(f"核心流水线状态机 {machine_key} 初始创建边 * -> {init_state} 缺少 12 条核心命令覆盖")

        for src, targets in machine.transitions.items():
            for dst in sorted(targets):
                edge = (machine_key, src, dst)
                if edge not in covered_all_edges:
                    errors.append(f"状态机 {machine_key} 允许转换边 {src} -> {dst} 缺少获授权命令覆盖")
                if machine_key in CORE_PIPELINE_STATE_MACHINES and edge not in covered_core_edges:
                    errors.append(f"核心流水线状态机 {machine_key} 允许转换边 {src} -> {dst} 缺少 12 条核心命令覆盖")

        for src, targets in machine.audited_reopen_transitions.items():
            for dst in sorted(targets):
                edge = (machine_key, src, dst)
                if edge not in covered_audited_edges:
                    errors.append(f"受审计特殊转换 {machine_key} {src} -> {dst} 未绑定任何 requires_audit=True 授权命令")

    return errors


MCP_DOCUMENT_TOOLS: tuple[str, ...] = (
    "kb_search",
    "kb_inspect_doc",
    "kb_read",
    "kb_query_table",
)

MCP_DISCOVERY_TOOLS: tuple[str, ...] = ("kb_list_kbs",)

MCP_PLANNED_VERIFICATION_TOOLS: tuple[str, ...] = ("kb_verify_process",)

MCP_REGISTERED_TOOLS: frozenset[str] = frozenset(
    {
        *MCP_DOCUMENT_TOOLS,
        *MCP_DISCOVERY_TOOLS,
        *MCP_PLANNED_VERIFICATION_TOOLS,
    },
)

MCP_TARGET_TOOLS: frozenset[str] = frozenset(
    {
        *MCP_REGISTERED_TOOLS,
    },
)

MCP_FORBIDDEN_TOOLS: frozenset[str] = frozenset({"kb_list_docs"})

CONSOLE_BUSINESS_MODULES: tuple[str, ...] = (
    "knowledge_base",
    "retrieval_test",
    "vocabulary_tags",
    "open_integration",
    "system_monitor",
)

CONSOLE_NAV_ROUTE_DOMAIN_MAP: dict[str, tuple[DomainName, ...]] = {
    "home": (
        DomainName.CATALOG,
        DomainName.OPERATIONS,
    ),
    "kb": (
        DomainName.CATALOG,
        DomainName.DOCUMENTS,
        DomainName.INGESTION,
        DomainName.PUBLICATION,
        DomainName.RELEASES,
    ),
    "retrieval": (
        DomainName.EVIDENCE,
        DomainName.RELEASES,
    ),
    "ontology": (
        DomainName.VOCABULARY,
        DomainName.DOCUMENTS,
    ),
    "integrations": (
        DomainName.ACCESS,
        DomainName.EVIDENCE,
    ),
    "monitor": (DomainName.OPERATIONS,),
}


def format_isolated_docpack_key(*, raw_sha256: str, doc_uid: str, doc_version: int, build_uid: str) -> str:
    """生成按 build_uid 隔离的目标归档包对象路径（PR 03/06 统一切换）。"""
    digest = raw_sha256.lower()
    return f"{digest[0:2]}/{digest[2:4]}/{doc_uid}_v{doc_version}_{build_uid}.zip"


def format_isolated_parquet_key(*, tenant_id: str, kb_id: str, build_uid: str, table_uid: str) -> str:
    """生成按 build_uid 隔离的目标结构化表格 Parquet 对象路径。"""
    return f"{tenant_id}/{kb_id}/{build_uid}/{table_uid}.parquet"


def derive_legacy_document_ingest_status(
    *,
    latest_run_status: str | None,
    latest_run_outcome: str | None = None,
    active_version: int = 0,
) -> DocumentIngestStatus:
    """从分离后的规范任务状态、完成质量与当前生效版本派生兼容读视图 DocumentIngestStatus（PR08 迁入 evidence）。"""
    if latest_run_status in {
        IngestRunStatus.QUEUED.value,
        IngestRunStatus.RETRY_WAIT.value,
    }:
        return DocumentIngestStatus.QUEUED
    if latest_run_status == IngestRunStatus.RUNNING.value:
        return DocumentIngestStatus.PROCESSING
    if latest_run_status == IngestRunStatus.POISONED.value:
        return DocumentIngestStatus.POISONED
    if latest_run_status == IngestRunStatus.SUCCEEDED.value:
        if latest_run_outcome == IngestOutcome.DEGRADED.value:
            return DocumentIngestStatus.COMPLETED_WITH_DEGRADATION
        return DocumentIngestStatus.COMPLETED
    if latest_run_status in {
        IngestRunStatus.FAILED.value,
        IngestRunStatus.CANCELLED.value,
        IngestRunStatus.SUPERSEDED.value,
    }:
        return DocumentIngestStatus.FAILED
    if active_version > 0:
        return DocumentIngestStatus.COMPLETED
    return DocumentIngestStatus.QUEUED


__all__ = [
    "ALL_STATE_COMMAND_SPECS",
    "ALL_TABLE_OWNERSHIP",
    "AUXILIARY_STATE_COMMAND_SPECS",
    "CANONICAL_BUILD_STATES",
    "CANONICAL_DOCUMENT_LIFECYCLE_STATES",
    "CANONICAL_DOMAINS",
    "CANONICAL_DOMAIN_NAMES",
    "CANONICAL_INGEST_RUN_STATES",
    "CANONICAL_ONTOLOGY_REVIEW_STATES",
    "CANONICAL_ONTOLOGY_VERIFY_VERDICTS",
    "CANONICAL_OUTBOX_TARGET_STATES",
    "CANONICAL_RELEASE_STATES",
    "COMMAND_TRANSITION_SPECS",
    "CONSOLE_BUSINESS_MODULES",
    "CONSOLE_NAV_ROUTE_DOMAIN_MAP",
    "CORE_PIPELINE_STATE_MACHINES",
    "CURRENT_TABLE_OWNERSHIP",
    "DOMAIN_SPECS",
    "MANDATORY_AUDITED_COMMANDS",
    "MANDATORY_COMMAND_GUARDS",
    "MCP_DISCOVERY_TOOLS",
    "MCP_DOCUMENT_TOOLS",
    "MCP_FORBIDDEN_TOOLS",
    "MCP_PLANNED_VERIFICATION_TOOLS",
    "MCP_REGISTERED_TOOLS",
    "MCP_TARGET_TOOLS",
    "PLANNED_TABLE_OWNERSHIP",
    "POISON_CRASH_THRESHOLD",
    "RETIRED_IN_PR03_TABLES",
    "RETIRED_IN_PR14_TABLES",
    "STATE_MACHINES",
    "UNRELEASED_BUILD_STATES",
    "CommandTransitionSpec",
    "DomainBoundarySpec",
    "ReclaimContractDecision",
    "StateMachineSpec",
    "derive_legacy_document_ingest_status",
    "evaluate_due_retry_enqueue_contract",
    "evaluate_reclaim_attempt_contract",
    "evaluate_state_transition",
    "format_isolated_docpack_key",
    "format_isolated_parquet_key",
    "is_valid_state_transition",
    "resolve_table_owner",
    "validate_domain_contract_registry",
]
