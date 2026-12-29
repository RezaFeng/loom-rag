# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:30:00
# @Author  : yangyuexiong
# @File    : test_stage8_ontology_core.py
"""PR #8 Slice 1 单元测试：纯本体引擎、6 个版本化本体算子与 ontology-assisted.yaml 编译执行闭环。"""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
import yaml

from app.components.builtin import (
    ONTOLOGY_OPERATOR_SPECS,
    build_ingest_handlers,
    build_retrieve_handlers,
    ensure_builtin_operators_registered,
)
from app.components.ontology import build_ontology_handlers
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, DocumentLifecycleStatus
from app.ontology import (
    ApplicabilityOutcome,
    ClauseApplicabilityRule,
    ConceptNode,
    compute_supersession_window,
    evaluate_clause_applicability,
    evaluate_clauses_with_isolation,
    get_ancestor_uids,
    get_descendant_uids,
    is_bitemporal_visible,
    resolve_concept_closure,
    validate_assertion_payload,
    validate_concept_hierarchy_acyclic,
)
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DocVisibilitySnapshot,
    EvidenceSet,
    QueryPlan,
    RecallHit,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry
from app.pipelines.templates import (
    DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE,
    RETRIEVE_PIPELINE_TEMPLATES,
    resolve_pipeline_reference,
)
from app.services.publication.indexer import build_chunk_doc_id
from tests.fakes import InMemoryHybridVectorStore
from tests.fakes.docpack_helper import index_test_chunks

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"
_SHANGHAI_TZ = timezone(timedelta(hours=8))

_EXPECTED_ONTOLOGY_OP_IDS: tuple[str, ...] = (
    "ontology.link@1.0.0",
    "ontology.extract@1.0.0",
    "ontology.validate@1.0.0",
    "ontology.resolve@1.0.0",
    "recall.concept@1.0.0",
    "evidence.applicability@1.0.0",
)


def _make_chunk(
    chunk_uid: str,
    *,
    doc_uid: str = "doc-alpha",
    node_id: str = "clause-1",
    doc_title: str = "工业容器安全操作规范",
    heading_path: str = "第3章 运行检查 > 第3.1条",
    chunk_text: str = "tier=gold status=active except_if: mode=trial",
    concept_uids: list[str] | None = None,
    entity_uids: list[str] | None = None,
    assertions: list[dict[str, Any]] | None = None,
) -> ChunkRecord:
    """构造用于本体算子测试的通用领域 ChunkRecord。"""
    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id="tenant-ont",
        kb_id="kb-ont",
        doc_uid=doc_uid,
        doc_version=1,
        build_uid="build-ont-1",
        chunk_index=0,
        node_id=node_id,
        parent_node_id=None,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=chunk_text,
        page_start=1,
        std_code="SPEC-9001",
        doc_year=2026,
        tag_facets=["org_domain:质量管理"],
        prov_boxes=[
            {
                "page_no": 1,
                "bbox": [10, 20, 900, 140],
                "precision": BBoxPrecision.EXACT_ELEMENT.value,
            },
        ],
        token_count=32,
        concept_uids=list(concept_uids or []),
        entity_uids=list(entity_uids or []),
        assertions=list(assertions or []),
    )


def _make_hit(chunk: ChunkRecord, *, score: float = 0.85, channel: str = "bm25", rank: int = 1) -> RecallHit:
    """构造测试用 RecallHit 实例。"""
    return RecallHit(
        chunk=chunk,
        score=score,
        channel=channel,
        rank=rank,
        channel_scores={channel: score},
    )


# ---------------------------------------------------------------------------
# 1. Hierarchy: Acyclic Validation & Transitive Closure
# ---------------------------------------------------------------------------


def test_concept_hierarchy_acyclic_and_cycle_rejection() -> None:
    """验证 is_a / part_of 层级无环校验、自环拦截及多跳有向环拦截（40051）。"""
    nodes = [
        ConceptNode("c-root", "工业资产"),
        ConceptNode("c-valve", "阀门", parent_concept_uid="c-root", relation_kind="is_a"),
        ConceptNode("c-ball-valve", "球阀", parent_concept_uid="c-valve", relation_kind="is_a"),
        ConceptNode("c-seal", "密封圈", parent_concept_uid="c-ball-valve", relation_kind="part_of"),
    ]

    # 合法层级与合法新增子节点通过校验
    validate_concept_hierarchy_acyclic(nodes)
    validate_concept_hierarchy_acyclic(nodes, candidate_uid="c-spring", candidate_parent_uid="c-seal")

    # 自环被拒绝（40051）
    with pytest.raises(CustomException) as self_loop_exc:
        validate_concept_hierarchy_acyclic(nodes, candidate_uid="c-valve", candidate_parent_uid="c-valve")
    assert self_loop_exc.value.status_code == 400
    assert self_loop_exc.value.custom_code == 40051

    # 候选修改父节点形成 3 跳环（c-root -> c-seal -> c-ball-valve -> c-valve -> c-root）被拒绝
    with pytest.raises(CustomException) as reparent_cycle_exc:
        validate_concept_hierarchy_acyclic(nodes, candidate_uid="c-root", candidate_parent_uid="c-seal")
    assert reparent_cycle_exc.value.status_code == 400
    assert reparent_cycle_exc.value.custom_code == 40051

    # 节点集本身已存在 2 跳环时亦被拒绝
    cyclic_nodes = [
        ConceptNode("c-a", "概念A", parent_concept_uid="c-b", relation_kind="is_a"),
        ConceptNode("c-b", "概念B", parent_concept_uid="c-a", relation_kind="part_of"),
    ]
    with pytest.raises(CustomException) as existing_cycle_exc:
        validate_concept_hierarchy_acyclic(cyclic_nodes)
    assert existing_cycle_exc.value.custom_code == 40051


def test_concept_ancestors_descendants_and_closure() -> None:
    """验证祖先链、后代子树及多方向传递闭包求解。"""
    nodes = [
        ConceptNode("c-root", "工业资产"),
        ConceptNode("c-valve", "阀门", parent_concept_uid="c-root", relation_kind="is_a"),
        ConceptNode("c-pump", "泵体", parent_concept_uid="c-root", relation_kind="is_a"),
        ConceptNode("c-ball-valve", "球阀", parent_concept_uid="c-valve", relation_kind="is_a"),
        ConceptNode("c-seal", "密封圈", parent_concept_uid="c-ball-valve", relation_kind="part_of"),
    ]

    assert get_ancestor_uids(nodes, "c-seal", include_self=True) == ["c-seal", "c-ball-valve", "c-valve", "c-root"]
    assert get_ancestor_uids(nodes, "c-seal", include_self=False) == ["c-ball-valve", "c-valve", "c-root"]
    assert get_descendant_uids(nodes, "c-valve", include_self=True) == ["c-valve", "c-ball-valve", "c-seal"]
    assert get_descendant_uids(nodes, "c-valve", include_self=False) == ["c-ball-valve", "c-seal"]

    assert resolve_concept_closure(nodes, ["c-valve"], direction="ancestors") == ["c-valve", "c-root"]
    assert resolve_concept_closure(nodes, ["c-valve"], direction="descendants") == ["c-valve", "c-ball-valve", "c-seal"]
    assert resolve_concept_closure(nodes, ["c-valve"], direction="both") == ["c-valve", "c-root", "c-ball-valve", "c-seal"]
    assert resolve_concept_closure(nodes, ["c-valve", "c-pump"], direction="self") == ["c-valve", "c-pump"]

    with pytest.raises(CustomException) as bad_dir_exc:
        resolve_concept_closure(nodes, ["c-valve"], direction="sideways")
    assert bad_dir_exc.value.custom_code == 40051


# ---------------------------------------------------------------------------
# 2. Assertion Payload Validator
# ---------------------------------------------------------------------------


def test_validate_assertion_payload_types_ranges_units_and_domain_inheritance() -> None:
    """验证定义域祖先继承校验、7 种值类型、枚举、数值边界、单位兼容性与必填字段校验。"""
    nodes = [
        ConceptNode("c-asset", "工业资产"),
        ConceptNode("c-valve", "阀门", parent_concept_uid="c-asset"),
        ConceptNode("c-sensor", "传感器", parent_concept_uid="c-asset"),
    ]

    # 定义域继承：c-valve 是 c-asset 子类，允许挂在定义域为 c-asset 的谓词上
    ok_inherited = validate_assertion_payload(
        predicate="MAX_PRESSURE",
        value_json={"value": 12.5, "unit": "MPa"},
        property_schema={"type": "number", "min": 0, "max": 25, "allowed_units": ["MPa", "bar"], "unit_required": True},
        subject_concept_uid="c-valve",
        allowed_domain_uids=["c-asset"],
        concept_nodes=nodes,
    )
    assert ok_inherited.valid is True
    assert ok_inherited.issues == []

    # 定义域不匹配
    bad_domain = validate_assertion_payload(
        predicate="VALVE_TORQUE",
        value_json=15,
        property_schema={"type": "integer", "min": 1},
        subject_concept_uid="c-sensor",
        allowed_domain_uids=["c-valve"],
        concept_nodes=nodes,
    )
    assert bad_domain.valid is False
    assert any(issue.code == "DOMAIN_MISMATCH" for issue in bad_domain.issues)

    # 缺少主语概念且存在定义域约束
    missing_domain = validate_assertion_payload(
        predicate="VALVE_TORQUE",
        value_json=15,
        allowed_domain_uids=["c-valve"],
    )
    assert missing_domain.valid is False
    assert any(issue.code == "DOMAIN_REQUIRED" for issue in missing_domain.issues)

    # 空谓词 + 类型错误（bool 不能冒充 integer）+ 单位不兼容 + 超出上限
    multi_err = validate_assertion_payload(
        predicate="   ",
        value_json={"value": 150, "unit": "psi"},
        property_schema={"type": "number", "min": 1, "max": 100, "allowed_units": ["MPa", "kPa"]},
    )
    assert multi_err.valid is False
    err_codes = {issue.code for issue in multi_err.issues}
    assert {"REQUIRED_FIELD", "RANGE_MAX", "UNIT_MISMATCH"}.issubset(err_codes)

    # integer 拒绝 bool 与 float；enum 拒绝 True == 1 误判
    bool_as_int = validate_assertion_payload(
        predicate="CYCLE_COUNT",
        value_json=True,
        property_schema={"type": "integer"},
    )
    assert bool_as_int.valid is False
    assert bool_as_int.issues[0].code == "TYPE_MISMATCH"

    bool_in_int_enum = validate_assertion_payload(
        predicate="LEVEL",
        value_json=True,
        property_schema={"type": "enum", "enum": [1, 2, 3]},
    )
    assert bool_in_int_enum.valid is False
    assert bool_in_int_enum.issues[0].code == "ENUM_MISMATCH"

    # entity_ref 与 object 嵌套必填字段校验
    ok_ref = validate_assertion_payload(
        predicate="CONNECTED_TO",
        value_json={"entity_uid": "ent-001"},
        property_schema={"type": "entity_ref"},
    )
    assert ok_ref.valid is True

    bad_obj = validate_assertion_payload(
        predicate="CHECKLIST_SPEC",
        value_json={"owner": "   ", "enabled": "yes"},
        property_schema={
            "type": "object",
            "required_fields": ["owner", "checklist_code"],
            "properties": {
                "enabled": {"type": "boolean"},
            },
        },
    )
    assert bad_obj.valid is False
    obj_codes = {(issue.field, issue.code) for issue in bad_obj.issues}
    assert ("owner", "REQUIRED_FIELD") in obj_codes
    assert ("checklist_code", "REQUIRED_FIELD") in obj_codes
    assert ("enabled", "TYPE_MISMATCH") in obj_codes


# ---------------------------------------------------------------------------
# 3. Open-World Applicability & Multi-Clause Counterexample Isolation
# ---------------------------------------------------------------------------


def test_open_world_applicability_all_ops_and_statuses() -> None:
    """验证 9 种比较运算符与开放世界 4 种单条款状态（applicable/excluded/mismatched/pending_confirmation）。"""
    rule = ClauseApplicabilityRule(
        clause_id="clause-3.1",
        all_of=[
            {"field": "category", "op": "eq", "value": "vessel"},
            {"field": "status", "op": "ne", "value": "decommissioned"},
            {"field": "pressure", "op": "gte", "value": 10, "unit": "MPa"},
            {"field": "pressure", "op": "lt", "value": 50, "unit": "MPa"},
            {"field": "tier", "op": "in", "value": ["A", "B"]},
            {"field": "region", "op": "not_in", "value": ["legacy"]},
            {"field": "tags", "op": "contains", "value": "critical"},
        ],
        any_of=[
            {"field": "temperature", "op": "gt", "value": 80},
            {"field": "humidity", "op": "lte", "value": 30},
        ],
        except_if=[
            {"field": "operating_phase", "op": "eq", "value": "commissioning"},
        ],
        conclusion="APPLY_TABLE_ALPHA",
    )

    # 1) 全部条件满足且例外明确不成立 -> applicable
    full_facts = {
        "category": "vessel",
        "status": "active",
        "pressure": {"value": 15, "unit": "MPa"},
        "tier": "A",
        "region": "north",
        "tags": ["critical", "audited"],
        "temperature": 95,
        "operating_phase": "steady",
    }
    res_ok = evaluate_clause_applicability(rule, full_facts)
    assert isinstance(res_ok, ApplicabilityOutcome)
    assert res_ok.status == "applicable"
    assert res_ok.missing_slots == []
    assert res_ok.excluded_by == []

    # 2) 显式例外命中 -> excluded（优先于缺失或满足）
    exc_facts = {**full_facts, "operating_phase": "commissioning"}
    res_excluded = evaluate_clause_applicability(rule, exc_facts)
    assert res_excluded.status == "excluded"
    assert len(res_excluded.excluded_by) == 1

    # 3) 开放世界：省略 operating_phase 例外槽位不得默认视为 False -> pending_confirmation
    missing_except_facts = {k: v for k, v in full_facts.items() if k != "operating_phase"}
    res_pending_except = evaluate_clause_applicability(rule, missing_except_facts)
    assert res_pending_except.status == "pending_confirmation"
    assert "operating_phase" in res_pending_except.missing_slots

    # 4) 开放世界：缺少必要条件槽位 -> pending_confirmation
    missing_req_facts = {k: v for k, v in full_facts.items() if k != "tier"}
    res_pending_req = evaluate_clause_applicability(rule, missing_req_facts)
    assert res_pending_req.status == "pending_confirmation"
    assert "tier" in res_pending_req.missing_slots

    # 5) 已知事实与必要条件冲突 -> mismatched（即便其他槽位缺失，已知冲突仍立即判不匹配）
    mismatch_facts = {
        "category": "piping",
        "operating_phase": "steady",
    }
    res_mismatch = evaluate_clause_applicability(rule, mismatch_facts)
    assert res_mismatch.status == "mismatched"
    assert len(res_mismatch.failed_conditions) >= 1


def test_multi_clause_counterexample_isolation_and_conflict_detection() -> None:
    """验证多条款反例隔离（A 排除或不匹配绝不污染 B）与双适用条款冲突检测。"""
    # 同段落两条独立条款反例：Class-A 执行表甲（试运行除外），Class-B 执行表乙
    clause_a = ClauseApplicabilityRule(
        clause_id="clause-class-a",
        all_of=[{"field": "grade", "op": "eq", "value": "Class-A"}],
        except_if=[{"field": "phase", "op": "eq", "value": "trial"}],
        conclusion="USE_TABLE_ALPHA",
    )
    clause_b = ClauseApplicabilityRule(
        clause_id="clause-class-b",
        all_of=[{"field": "grade", "op": "eq", "value": "Class-B"}],
        except_if=[{"field": "phase", "op": "eq", "value": "maintenance"}],
        conclusion="USE_TABLE_BETA",
    )

    # 场景 1：Class-A 常规运行 -> clause-class-a 适用，clause-class-b 不匹配，互不污染
    eval_a = evaluate_clauses_with_isolation([clause_a, clause_b], {"grade": "Class-A", "phase": "normal"})
    assert eval_a["overall_status"] == "applicable"
    assert eval_a["applicable_clause_ids"] == ["clause-class-a"]
    assert eval_a["excluded_clause_ids"] == []
    assert eval_a["conflicts"] == []
    by_id_a = {item["clause_id"]: item for item in eval_a["outcomes"]}
    assert by_id_a["clause-class-a"]["status"] == "applicable"
    assert by_id_a["clause-class-b"]["status"] == "mismatched"

    # 场景 2：条款 A 命中例外被排除，绝不污染同集合中适用的兄弟条款 C
    clause_c = ClauseApplicabilityRule(
        clause_id="clause-fallback",
        all_of=[{"field": "grade", "op": "eq", "value": "Class-A"}],
        conclusion="USE_FALLBACK_CHECKLIST",
    )
    eval_isolated = evaluate_clauses_with_isolation([clause_a, clause_c], {"grade": "Class-A", "phase": "trial"})
    assert eval_isolated["overall_status"] == "applicable"
    assert eval_isolated["excluded_clause_ids"] == ["clause-class-a"]
    assert eval_isolated["applicable_clause_ids"] == ["clause-fallback"]

    # 场景 3：两条条款同时 applicable 且结论矛盾 -> conflict
    clause_conflict_1 = ClauseApplicabilityRule(
        clause_id="clause-p1",
        all_of=[{"field": "grade", "op": "eq", "value": "Class-A"}],
        conclusion="INTERVAL_30_DAYS",
    )
    clause_conflict_2 = ClauseApplicabilityRule(
        clause_id="clause-p2",
        all_of=[{"field": "grade", "op": "eq", "value": "Class-A"}],
        conclusion="INTERVAL_90_DAYS",
    )
    eval_conflict = evaluate_clauses_with_isolation([clause_conflict_1, clause_conflict_2], {"grade": "Class-A"})
    assert eval_conflict["overall_status"] == "conflict"
    assert len(eval_conflict["conflicts"]) == 1
    assert set(eval_conflict["conflicts"][0]["clause_ids"]) == {"clause-p1", "clause-p2"}
    assert all(item["status"] == "conflict" for item in eval_conflict["outcomes"])


# ---------------------------------------------------------------------------
# 4. Bitemporal Half-Open Intervals & Supersession Window
# ---------------------------------------------------------------------------


def test_bitemporal_visibility_half_open_and_time_travel() -> None:
    """验证 [valid_from, valid_to) × [system_from, system_to) 左闭右开边界、时区对齐与历史回放。"""
    july_1 = datetime(2026, 7, 1, 0, 0, 0, tzinfo=_SHANGHAI_TZ)
    july_5 = datetime(2026, 7, 5, 12, 0, 0, tzinfo=_SHANGHAI_TZ)
    july_10 = datetime(2026, 7, 10, 9, 0, 0, tzinfo=_SHANGHAI_TZ)
    july_15 = datetime(2026, 7, 15, 9, 0, 0, tzinfo=_SHANGHAI_TZ)
    aug_1 = datetime(2026, 8, 1, 0, 0, 0, tzinfo=_SHANGHAI_TZ)

    # 修订 B 自 7 月 1 日生效，7 月 10 日获系统确认入账
    # 以 7 月 15 日视角回看 7 月 5 日 -> 可见
    assert (
        is_bitemporal_visible(
            valid_from=july_1,
            valid_to=aug_1,
            system_from=july_10,
            system_to=None,
            valid_at=july_5,
            system_at=july_15,
        )
        is True
    )
    # 重放 7 月 5 日系统当时视角 -> 不可见（当时尚未确认）
    assert (
        is_bitemporal_visible(
            valid_from=july_1,
            valid_to=aug_1,
            system_from=july_10,
            system_to=None,
            valid_at=july_5,
            system_at=july_5,
        )
        is False
    )

    # 左闭右开边界精确检验
    assert (
        is_bitemporal_visible(
            valid_from=july_1,
            valid_to=aug_1,
            system_from=july_10,
            system_to=july_15,
            valid_at=july_1,
            system_at=july_10,
        )
        is True
    )
    assert (
        is_bitemporal_visible(
            valid_from=july_1,
            valid_to=aug_1,
            system_from=july_10,
            system_to=july_15,
            valid_at=aug_1,
            system_at=july_10,
        )
        is False
    )
    assert (
        is_bitemporal_visible(
            valid_from=july_1,
            valid_to=aug_1,
            system_from=july_10,
            system_to=july_15,
            valid_at=july_5,
            system_at=july_15,
        )
        is False
    )

    # 混合无时区上海时间与 UTC 带时区时间比较不报错
    naive_july_1 = datetime(2026, 7, 1, 0, 0, 0)  # noqa: DTZ001
    utc_july_5 = datetime(2026, 7, 5, 4, 0, 0, tzinfo=UTC)
    assert (
        is_bitemporal_visible(
            valid_from=naive_july_1,
            valid_to=None,
            system_from=None,
            system_to=None,
            valid_at=utc_july_5,
            system_at=utc_july_5,
        )
        is True
    )

    # 替代窗口计算：闭区间终点与新起点严格连续且无回退
    closed_to, new_from = compute_supersession_window(existing_system_from=july_1, superseded_at=july_10)
    assert closed_to == july_10
    assert new_from == july_10

    with pytest.raises(CustomException) as back_exc:
        compute_supersession_window(existing_system_from=july_10, superseded_at=july_5)
    assert back_exc.value.status_code == 400
    assert back_exc.value.custom_code == 40052


# ---------------------------------------------------------------------------
# 5. Six Versioned Ontology Operators (Ingest + Retrieve)
# ---------------------------------------------------------------------------


def test_all_6_ontology_operators_registry_and_execution() -> None:
    """验证 6 个本体算子注册元数据及逐算子执行（含无 Port 降级与 Port 注入）。"""

    async def _run() -> None:
        registry = ensure_builtin_operators_registered(OperatorRegistry())
        assert len(ONTOLOGY_OPERATOR_SPECS) == 6
        for op_id in _EXPECTED_ONTOLOGY_OP_IDS:
            spec = registry.get(op_id)
            assert spec.is_write_op is False
            assert spec.resource_budget.default_timeout_ms is not None

        handlers = build_ontology_handlers()
        assert set(handlers.keys()) == set(_EXPECTED_ONTOLOGY_OP_IDS)

        # 确认 builtin 的 build_ingest_handlers 和 build_retrieve_handlers 自动合入对应本体算子
        ingest_handlers = build_ingest_handlers(
            doc_title="test",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d1",
            doc_version=1,
            build_uid="b1",
        )
        assert {"ontology.link@1.0.0", "ontology.extract@1.0.0", "ontology.validate@1.0.0", "ontology.resolve@1.0.0"}.issubset(ingest_handlers.keys())

        retrieve_handlers = build_retrieve_handlers()
        assert {"recall.concept@1.0.0", "evidence.applicability@1.0.0"}.issubset(retrieve_handlers.keys())

        # 1) ontology.link@1.0.0 无 Port 时优雅直通；有 Port 时富化 concept_uids/entity_uids
        base_chunk = _make_chunk("chk-1", chunk_text="球阀运行规程：tier=gold pressure=12 except_if: mode=trial")
        noop_ctx: dict[str, Any] = {}
        noop_linked = await handlers["ontology.link@1.0.0"]([base_chunk], {}, noop_ctx)
        assert noop_linked == [base_chunk]
        assert noop_ctx["_ontology_metrics"]["link"]["port_used"] is False

        async def _link_port(chunks: list[ChunkRecord], ctx: dict[str, Any]) -> dict[str, dict[str, list[str]]]:
            del ctx
            return {c.chunk_uid: {"concept_uids": ["c-ball-valve"], "entity_uids": ["alias-v1"]} for c in chunks}

        ingest_ctx: dict[str, Any] = {
            "ontology_link_port": _link_port,
            "concept_nodes": [
                ConceptNode("c-valve", "阀门"),
                ConceptNode("c-ball-valve", "球阀", parent_concept_uid="c-valve"),
            ],
            "property_schemas": {
                "APPLIES_TO": {
                    "type": "object",
                    "required_fields": ["tier"],
                    "allowed_domain_uids": ["c-valve"],
                },
            },
            "entity_aliases": {"alias-v1": "entity-valve-001"},
            "valid_at": datetime(2026, 7, 5, tzinfo=_SHANGHAI_TZ),
            "system_at": datetime(2026, 7, 15, tzinfo=_SHANGHAI_TZ),
            "superseded_at": datetime(2026, 7, 20, tzinfo=_SHANGHAI_TZ),
        }

        linked = await handlers["ontology.link@1.0.0"]([base_chunk], {}, ingest_ctx)
        assert linked[0].concept_uids == ["c-ball-valve"]
        assert linked[0].entity_uids == ["alias-v1"]

        # 2) ontology.extract@1.0.0 确定性规则抽取
        extracted = await handlers["ontology.extract@1.0.0"](linked, {"default_predicate": "APPLIES_TO"}, ingest_ctx)
        assert len(extracted[0].assertions) == 1
        assert extracted[0].assertions[0]["value_json"]["tier"] == "gold"
        assert extracted[0].assertions[0]["except_if"][0]["field"] == "mode"
        assert ingest_ctx["_ontology_metrics"]["extract"]["extracted_assertions"] == 1

        # 3) ontology.validate@1.0.0 使用定义域继承校验通过，再测非法断言过滤
        validated = await handlers["ontology.validate@1.0.0"](extracted, {"drop_invalid": False}, ingest_ctx)
        assert validated[0].assertions[0]["validation"]["valid"] is True
        assert ingest_ctx["_ontology_metrics"]["validate"]["valid"] == 1

        bad_chunk = _make_chunk(
            "chk-bad",
            concept_uids=["c-ball-valve"],
            assertions=[{"clause_id": "bad-1", "chunk_uid": "chk-bad", "predicate": "APPLIES_TO", "value_json": {}}],
        )
        dropped_ctx: dict[str, Any] = {
            "concept_nodes": ingest_ctx["concept_nodes"],
            "property_schemas": ingest_ctx["property_schemas"],
        }
        validated_dropped = await handlers["ontology.validate@1.0.0"]([bad_chunk], {"drop_invalid": True}, dropped_ctx)
        assert validated_dropped[0].assertions == []
        assert dropped_ctx["_ontology_metrics"]["validate"]["dropped"] == 1
        assert len(dropped_ctx["_ontology_validation_issues"]) >= 1

        # 4) ontology.resolve@1.0.0 实体别名归一与双时态冲突检测
        dup_assertion = dict(validated[0].assertions[0])
        dup_assertion["clause_id"] = "chk-1#a2"
        chunk_with_dup = _make_chunk(
            "chk-1",
            concept_uids=["c-ball-valve"],
            entity_uids=["alias-v1"],
            assertions=[validated[0].assertions[0], dup_assertion],
        )
        resolved = await handlers["ontology.resolve@1.0.0"]([chunk_with_dup], {"resolve_aliases": True, "check_bitemporal": True}, ingest_ctx)
        assert resolved[0].entity_uids == ["entity-valve-001"]
        assert resolved[0].assertions[0]["subject_entity_uid"] == "entity-valve-001"
        assert ingest_ctx["_ontology_metrics"]["resolve"]["resolved_aliases"] >= 1
        assert ingest_ctx["_ontology_metrics"]["resolve"]["bitemporal_conflicts"] == 1
        assert len(ingest_ctx["_ontology_resolution"]["supersession_windows"]) == 1

        # 5) recall.concept@1.0.0 概念闭包扩展与 Port 召回
        captured_expanded: list[str] = []
        concept_hit_chunk = _make_chunk("chk-concept-1", doc_uid="doc-concept", chunk_text="球阀密封圈维护周期")

        async def _concept_port(plan: QueryPlan, expanded_uids: list[str], ctx: dict[str, Any]) -> list[RecallHit]:
            del plan, ctx
            captured_expanded.extend(expanded_uids)
            return [_make_hit(concept_hit_chunk, score=0.92, channel="concept")]

        recall_ctx: dict[str, Any] = {
            "concept_nodes": [
                ConceptNode("c-valve", "阀门"),
                ConceptNode("c-ball-valve", "球阀", parent_concept_uid="c-valve"),
                ConceptNode("c-seal", "密封圈", parent_concept_uid="c-ball-valve", relation_kind="part_of"),
            ],
            "concept_recall_port": _concept_port,
        }
        qplan = QueryPlan(raw_query="球阀检查要求", expanded_terms=["球阀", "检查"])
        concept_hits = await handlers["recall.concept@1.0.0"](qplan, {"limit": 10, "expand_direction": "both"}, recall_ctx)
        assert len(concept_hits) == 1
        assert concept_hits[0].channel == "concept"
        assert set(captured_expanded) == {"c-ball-valve", "c-valve", "c-seal"}

        # 6) evidence.applicability@1.0.0 标注并按需过滤被排除命中
        hit_ok = _make_hit(_make_chunk("chk-app-1", node_id="c-ok"))
        hit_exc = _make_hit(_make_chunk("chk-app-2", node_id="c-exc"))

        async def _rules_port(hits: list[RecallHit], ctx: dict[str, Any]) -> dict[str, list[ClauseApplicabilityRule]]:
            del hits, ctx
            return {
                "chk-app-1": [ClauseApplicabilityRule(clause_id="c-ok", all_of=[{"field": "tier", "op": "eq", "value": "A"}])],
                "chk-app-2": [
                    ClauseApplicabilityRule(
                        clause_id="c-exc",
                        all_of=[{"field": "tier", "op": "eq", "value": "A"}],
                        except_if=[{"field": "mode", "op": "eq", "value": "trial"}],
                    ),
                ],
            }

        app_ctx: dict[str, Any] = {
            "applicability_rules_port": _rules_port,
            "query_facts": {"tier": "A", "mode": "trial"},
        }
        annotated = await handlers["evidence.applicability@1.0.0"]([hit_ok, hit_exc], {"filter_excluded": False}, app_ctx)
        assert len(annotated) == 2
        assert annotated[0].applicability is not None
        assert annotated[0].applicability["overall_status"] == "applicable"
        assert annotated[1].applicability is not None
        assert annotated[1].applicability["overall_status"] == "excluded"

        filtered = await handlers["evidence.applicability@1.0.0"]([hit_ok, hit_exc], {"filter_excluded": True}, app_ctx)
        assert [h.chunk.chunk_uid for h in filtered] == ["chk-app-1"]

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 6. pipelines/ontology-assisted.yaml Digest Parity & End-to-End Execution
# ---------------------------------------------------------------------------


def test_ontology_assisted_yaml_digest_parity_and_fallback_execution() -> None:
    """验证 pipelines/ontology-assisted.yaml 编译摘要 100% 一致，以及正常与降级回退执行闭环。"""

    async def _run() -> None:
        registry = ensure_builtin_operators_registered(OperatorRegistry())

        yaml_path = _PIPELINES_DIR / "ontology-assisted.yaml"
        assert yaml_path.is_file()
        yaml_def = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))

        compiled_yaml = compile_pipeline(yaml_def, registry=registry)
        compiled_template = compile_pipeline(DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE, registry=registry)
        compiled_ref = compile_pipeline(
            resolve_pipeline_reference("ontology-assisted@1", expected_kind="retrieve"),
            registry=registry,
        )

        assert "ontology-assisted" in RETRIEVE_PIPELINE_TEMPLATES
        assert compiled_yaml.compiled_digest == compiled_template.compiled_digest
        assert compiled_yaml.compiled_digest == compiled_ref.compiled_digest
        assert compiled_yaml.nodes["concept"].on_unavailable == "skip"
        assert compiled_yaml.nodes["applicable"].on_unavailable == {"use": "amended"}

        # 准备内存混合向量存储替身、证据回读回调与最小可见性门控，验证完整执行闭环
        fake_vs = InMemoryHybridVectorStore()
        doc_chunk = _make_chunk("chk-live-1", doc_uid="doc-live", chunk_text="工业阀门例行检查规程与验收标准")
        await index_test_chunks(
            fake_vs,
            tenant_id=doc_chunk.tenant_id,
            kb_id=doc_chunk.kb_id,
            chunks=[doc_chunk],
        )
        chunk_by_point_id = {build_chunk_doc_id(doc_chunk.build_uid, doc_chunk.chunk_index): doc_chunk}

        async def _evidence_hydrate(point_ids: Sequence[str]) -> dict[str, ChunkRecord]:
            return {pid: chunk_by_point_id[pid] for pid in point_ids if pid in chunk_by_point_id}

        async def _visibility_gate(hits: list[RecallHit]) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
            snapshots = {
                hit.chunk.doc_uid: DocVisibilitySnapshot(
                    doc_uid=hit.chunk.doc_uid,
                    active_version=hit.chunk.doc_version,
                    active_build_uid=hit.chunk.build_uid,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                )
                for hit in hits
            }
            return (hits, snapshots)

        async def _amends_cb(hits: list[RecallHit], vis: dict[str, DocVisibilitySnapshot]) -> list[RecallHit]:
            del hits, vis
            return []

        async def _ref_walk_cb(
            hits: list[RecallHit],
            vis: dict[str, DocVisibilitySnapshot],
            max_hops: int,
            max_extra: int,
            expand_parent: bool,
        ) -> list[RecallHit]:
            del hits, vis, max_hops, max_extra, expand_parent
            return []

        handlers = build_retrieve_handlers(
            vector_store=fake_vs,
            evidence_hydrate_callback=_evidence_hydrate,
            visibility_gate_callback=_visibility_gate,
            amends_callback=_amends_cb,
            hierarchy_ref_walk_callback=_ref_walk_cb,
        )

        # 1) 正常执行路径：concept_recall_port 与 applicability_rules_port 均生效
        concept_extra = _make_chunk("chk-live-2", doc_uid="doc-live", chunk_text="密封组件维护细则")

        async def _ok_concept_port(plan: QueryPlan, expanded: list[str], ctx: dict[str, Any]) -> list[RecallHit]:
            del plan, expanded, ctx
            return [_make_hit(concept_extra, score=0.9, channel="concept")]

        async def _ok_rules_port(hits: list[RecallHit], ctx: dict[str, Any]) -> list[dict[str, Any]]:
            del hits, ctx
            return [
                {
                    "clause_id": "clause-live",
                    "chunk_uid": "chk-live-1",
                    "all_of": [{"field": "grade", "op": "eq", "value": "A"}],
                    "except_if": [{"field": "phase", "op": "eq", "value": "trial"}],
                },
            ]

        ok_ctx: dict[str, Any] = {
            "tenant_id": "tenant-ont",
            "kb_id": "kb-ont",
            "top_k": 5,
            "concept_recall_port": _ok_concept_port,
            "applicability_rules_port": _ok_rules_port,
            "query_facts": {"grade": "A", "phase": "normal"},
        }
        output_ok, traces_ok = await execute_pipeline(compiled_yaml, "阀门例行检查", handlers, context=ok_ctx)
        assert isinstance(output_ok, EvidenceSet)
        assert len(output_ok.evidences) >= 1
        assert ok_ctx["_applicability_summary"]["overall_status"] == "applicable"
        assert all(trace.status == "ok" for trace in traces_ok)

        # 2) 故障降级路径：recall.concept 抛错触发 skip，evidence.applicability 抛错回退至 amended
        async def _failing_concept_port(plan: QueryPlan, expanded: list[str], ctx: dict[str, Any]) -> list[RecallHit]:
            del plan, expanded, ctx
            raise RuntimeError("ontology concept service timeout")

        async def _failing_rules_port(hits: list[RecallHit], ctx: dict[str, Any]) -> list[dict[str, Any]]:
            del hits, ctx
            raise RuntimeError("applicability evaluator unavailable")

        degraded_ctx: dict[str, Any] = {
            "tenant_id": "tenant-ont",
            "kb_id": "kb-ont",
            "top_k": 5,
            "concept_recall_port": _failing_concept_port,
            "applicability_rules_port": _failing_rules_port,
        }
        output_deg, traces_deg = await execute_pipeline(compiled_yaml, "阀门例行检查", handlers, context=degraded_ctx)
        assert isinstance(output_deg, EvidenceSet)
        assert len(output_deg.evidences) >= 1
        trace_by_node = {trace.node_id: trace for trace in traces_deg}
        assert trace_by_node["concept"].status == "skipped"
        assert trace_by_node["applicable"].status == "fallback"
        assert trace_by_node["applicable"].detail["fallback_node"] == "amended"

    asyncio.run(_run())
