# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:30:00
# @Author  : yangyuexiong
# @File    : test_stage8_ontology_api.py
"""PR #8 Slice 2 端到端测试：本体治理服务、REST API（/v1/ontology/*）、双时态审批替代、适用性评估、文档影响分析与在线端口接线。"""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import Environment
from app.db import session as db_session
from app.integrations.storage import RustFSClient
from app.main import create_app
from app.models.base import TZ
from app.pipelines.contracts import ChunkRecord
from app.services.document_service import submit_document
from app.services.ontology_service import link_chunks_to_ontology
from app.services.retrieval_service import execute_retrieval


def _headers(tenant_id: str, kb_id: str) -> dict[str, str]:
    """构造测试用多租户请求头。"""
    return {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }


def _make_settings() -> BaseConfig:
    """构造离线测试环境配置。"""
    return BaseConfig(
        ENV=Environment.TEST.value,
        OPENSEARCH_ENABLED=False,
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
    )


def _shanghai_iso(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0) -> str:
    """构造带上海时区偏移的标准 ISO-8601 时间戳字符串。"""
    return datetime(year, month, day, hour, minute, second, tzinfo=timezone(timedelta(hours=8))).isoformat()


def test_concept_hierarchy_crud_closure_and_cycle_rejection(isolated_db: Path) -> None:
    """验证受控概念创建、层级闭包扩展、自环拦截（400/40051）与多跳环路拦截（400/40051）。"""
    _ = isolated_db
    app = create_app(settings=_make_settings())
    headers = _headers("tenant-ont-1", "kb-ont-1")

    with TestClient(app) as client:
        # 1. 创建三级层级：industrial_equipment -> cooling_unit -> centrifugal_pump
        r_root = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "industrial_equipment",
                "canonical_label": "工业设备总类",
                "relation_kind": "is_a",
                "review_status": "APPROVED",
            },
        )
        assert r_root.status_code == 201, r_root.text
        root_uid = r_root.json()["data"]["concept_uid"]

        r_mid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "cooling_unit",
                "canonical_label": "冷却机组",
                "parent_concept_uid": root_uid,
                "relation_kind": "is_a",
                "review_status": "APPROVED",
            },
        )
        assert r_mid.status_code == 201, r_mid.text
        mid_uid = r_mid.json()["data"]["concept_uid"]

        r_leaf = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "centrifugal_pump",
                "canonical_label": "离心循环泵",
                "parent_concept_uid": mid_uid,
                "relation_kind": "part_of",
                "attributes_schema_json": {
                    "fields": {
                        "pressure_bar": {"type": "number", "min": 1, "max": 100},
                        "operating_mode": {"type": "enum", "enum": ["production", "trial", "maintenance"]},
                    },
                },
            },
        )
        assert r_leaf.status_code == 201, r_leaf.text
        leaf_data = r_leaf.json()["data"]
        leaf_uid = leaf_data["concept_uid"]
        assert set(leaf_data["ancestor_uids"]) == {mid_uid, root_uid}

        # 2. 自环校验：concept_uid == parent_concept_uid 必须被 400/40051 拦截。
        r_self_loop = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_uid": "self-loop-concept-001",
                "concept_code": "self_loop_node",
                "canonical_label": "自环测试概念",
                "parent_concept_uid": "self-loop-concept-001",
            },
        )
        assert r_self_loop.status_code == 400
        assert r_self_loop.json()["code"] == 40051

        # 3. 多跳环路校验：尝试把根节点父级指向叶子节点（root -> leaf -> mid -> root），必须被 400/40051 拦截。
        r_cycle = client.patch(
            f"/v1/ontology/concepts/{root_uid}",
            headers=headers,
            json={"parent_concept_uid": leaf_uid},
        )
        assert r_cycle.status_code == 400
        assert r_cycle.json()["code"] == 40051

        # 4. 父节点不存在校验：返回 404/40451。
        r_missing_parent = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "orphan_node",
                "canonical_label": "孤立概念",
                "parent_concept_uid": "non-existent-parent",
            },
        )
        assert r_missing_parent.status_code == 404
        assert r_missing_parent.json()["code"] == 40451

        # 5. 列表查询：父节点直属子概念与后代/祖先闭包扩展。
        r_direct = client.get(
            "/v1/ontology/concepts",
            headers=headers,
            params={"parent_concept_uid": root_uid},
        )
        assert r_direct.status_code == 200
        assert [item["concept_uid"] for item in r_direct.json()["data"]["items"]] == [mid_uid]

        r_desc = client.get(
            "/v1/ontology/concepts",
            headers=headers,
            params={"parent_concept_uid": root_uid, "expand": "descendants"},
        )
        assert r_desc.status_code == 200
        assert set(r_desc.json()["data"]["expanded_concept_uids"]) == {mid_uid, leaf_uid}

        r_anc = client.get(
            "/v1/ontology/concepts",
            headers=headers,
            params={"concept_uid": leaf_uid, "expand": "ancestors"},
        )
        assert r_anc.status_code == 200
        assert set(r_anc.json()["data"]["expanded_concept_uids"]) == {leaf_uid, mid_uid, root_uid}


def test_entity_alias_crud_and_descendant_filtering(isolated_db: Path) -> None:
    """验证实体及别称创建、唯一性冲突校验、后代概念展开过滤与别称关键词检索。"""
    _ = isolated_db
    app = create_app(settings=_make_settings())
    headers = _headers("tenant-ont-2", "kb-ont-2")

    with TestClient(app) as client:
        parent_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={"concept_code": "thermal_system", "canonical_label": "热管理系统"},
        ).json()["data"]["concept_uid"]
        child_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "plate_exchanger",
                "canonical_label": "板式换热器",
                "parent_concept_uid": parent_uid,
            },
        ).json()["data"]["concept_uid"]

        r_ent = client.post(
            "/v1/ontology/entities",
            headers=headers,
            json={
                "concept_uid": child_uid,
                "namespace": "plant-east",
                "external_asset_code": "HX-204",
                "entity_name": "东区二号板式换热器",
                "site_code": "SITE-E2",
                "aliases": ["二号换热器", "HX204", "二号换热器"],
                "attributes_json": {"design_pressure": 16},
            },
        )
        assert r_ent.status_code == 201, r_ent.text
        ent_data = r_ent.json()["data"]
        assert ent_data["aliases"] == ["二号换热器", "HX204"]
        assert ent_data["attributes_json"]["design_pressure"] == 16

        # 同命名空间同资产编码冲突应返回 409。
        r_dup = client.post(
            "/v1/ontology/entities",
            headers=headers,
            json={
                "concept_uid": child_uid,
                "namespace": "plant-east",
                "external_asset_code": "HX-204",
                "entity_name": "重复资产",
            },
        )
        assert r_dup.status_code == 409

        # 按父概念开启 include_descendants=true 应命中子概念实体。
        r_list_desc = client.get(
            "/v1/ontology/entities",
            headers=headers,
            params={"concept_uid": parent_uid, "include_descendants": True},
        )
        assert r_list_desc.status_code == 200
        assert r_list_desc.json()["data"]["total"] == 1
        assert r_list_desc.json()["data"]["items"][0]["entity_uid"] == ent_data["entity_uid"]

        # 按别称关键词过滤应精确命中。
        r_kw = client.get(
            "/v1/ontology/entities",
            headers=headers,
            params={"keyword": "HX204"},
        )
        assert r_kw.status_code == 200
        assert r_kw.json()["data"]["total"] == 1
        assert r_kw.json()["data"]["items"][0]["external_asset_code"] == "HX-204"


def test_assertion_review_bitemporal_supersession_and_point_in_time_replay(isolated_db: Path) -> None:
    """验证断言载荷校验、CANDIDATE->APPROVED/REJECTED 审核、双时态原子替代闭合与历史时间点回放。"""
    _ = isolated_db
    app = create_app(settings=_make_settings())
    headers = _headers("tenant-ont-3", "kb-ont-3")

    with TestClient(app) as client:
        concept_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "cooling_pump",
                "canonical_label": "冷却循环泵",
                "attributes_schema_json": {
                    "fields": {
                        "pressure_bar": {"type": "number", "min": 1, "max": 50},
                        "operating_mode": {"type": "enum", "enum": ["production", "trial"]},
                    },
                },
            },
        ).json()["data"]["concept_uid"]

        entity_uid = client.post(
            "/v1/ontology/entities",
            headers=headers,
            json={
                "concept_uid": concept_uid,
                "namespace": "plant-north",
                "external_asset_code": "PUMP-01",
                "entity_name": "北区一号循环泵",
            },
        ).json()["data"]["entity_uid"]

        # 1. 非法字段值（超出 max=50）应触发 validate_assertion_payload 拦截（400/40052）。
        r_invalid = client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_entity_uid": entity_uid,
                "predicate": "APPLIES_TO",
                "all_of": [{"field": "pressure_bar", "op": "eq", "value": 999}],
            },
        )
        assert r_invalid.status_code == 400
        assert r_invalid.json()["code"] == 40052

        # 2. 创建 V1 候选断言（业务有效期：2026-06-01 起）并在 T1=2026-06-05 审批通过。
        t1_iso = _shanghai_iso(2026, 6, 5, 10, 0, 0)
        t_mid_iso = _shanghai_iso(2026, 7, 5, 10, 0, 0)
        t2_iso = _shanghai_iso(2026, 7, 10, 10, 0, 0)
        t_after_iso = _shanghai_iso(2026, 7, 15, 10, 0, 0)

        r_v1 = client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_entity_uid": entity_uid,
                "predicate": "INSPECTION_POLICY",
                "all_of": [{"field": "pressure_bar", "op": "gte", "value": 10}],
                "except_if": [{"field": "operating_mode", "op": "eq", "value": "trial"}],
                "conclusion": "checklist_v1",
                "valid_from": _shanghai_iso(2026, 6, 1, 0, 0, 0),
                "system_from": _shanghai_iso(2026, 6, 4, 0, 0, 0),
            },
        )
        assert r_v1.status_code == 201, r_v1.text
        v1_uid = r_v1.json()["data"]["assertion_uid"]
        assert r_v1.json()["data"]["review_status"] == "CANDIDATE"

        r_approve_v1 = client.post(
            f"/v1/ontology/assertions/{v1_uid}/review",
            headers=headers,
            json={"action": "APPROVE", "reviewed_at": t1_iso},
        )
        assert r_approve_v1.status_code == 200, r_approve_v1.text
        assert r_approve_v1.json()["data"]["assertion"]["review_status"] == "APPROVED"
        assert r_approve_v1.json()["data"]["superseded_assertion_uids"] == []

        # 3. 创建 V2 候选断言（相同 subject & predicate，业务有效期 2026-07-01 起），在 T2=2026-07-10 审批通过。
        r_v2 = client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_entity_uid": entity_uid,
                "predicate": "INSPECTION_POLICY",
                "all_of": [{"field": "pressure_bar", "op": "gte", "value": 12}],
                "except_if": [{"field": "operating_mode", "op": "eq", "value": "trial"}],
                "conclusion": "checklist_v2",
                "valid_from": _shanghai_iso(2026, 7, 1, 0, 0, 0),
                "system_from": _shanghai_iso(2026, 7, 9, 0, 0, 0),
            },
        )
        assert r_v2.status_code == 201, r_v2.text
        v2_uid = r_v2.json()["data"]["assertion_uid"]

        r_approve_v2 = client.post(
            f"/v1/ontology/assertions/{v2_uid}/review",
            headers=headers,
            json={"action": "APPROVE", "reviewed_at": t2_iso},
        )
        assert r_approve_v2.status_code == 200, r_approve_v2.text
        assert r_approve_v2.json()["data"]["assertion"]["review_status"] == "APPROVED"
        assert r_approve_v2.json()["data"]["superseded_assertion_uids"] == [v1_uid]

        # 4. 验证追加写历史：V1 未被删除而是变为 SUPERSEDED 且 system_to == T2。
        r_all = client.get(
            "/v1/ontology/assertions",
            headers=headers,
            params={"subject_entity_uid": entity_uid, "predicate": "INSPECTION_POLICY"},
        )
        assert r_all.status_code == 200
        by_uid = {item["assertion_uid"]: item for item in r_all.json()["data"]["items"]}
        assert set(by_uid.keys()) == {v1_uid, v2_uid}
        assert by_uid[v1_uid]["review_status"] == "SUPERSEDED"
        assert by_uid[v1_uid]["system_to"] == t2_iso
        assert by_uid[v2_uid]["review_status"] == "APPROVED"
        assert by_uid[v2_uid]["system_from"] == t2_iso
        assert by_uid[v2_uid]["system_to"] is None

        # 5. 双时态回放：以 7 月 5 日系统当时所知（system_at=T_mid, valid_at=2026-07-05）应仅见 V1。
        r_replay_old = client.get(
            "/v1/ontology/assertions",
            headers=headers,
            params={
                "subject_entity_uid": entity_uid,
                "predicate": "INSPECTION_POLICY",
                "valid_at": t_mid_iso,
                "system_at": t_mid_iso,
            },
        )
        assert r_replay_old.status_code == 200
        assert [item["assertion_uid"] for item in r_replay_old.json()["data"]["items"]] == [v1_uid]

        # 6. 双时态回放：以 7 月 15 日系统已知回看 7 月 5 日业务（system_at=T_after, valid_at=2026-07-05）应仅见 V2。
        r_replay_new = client.get(
            "/v1/ontology/assertions",
            headers=headers,
            params={
                "subject_entity_uid": entity_uid,
                "predicate": "INSPECTION_POLICY",
                "valid_at": t_mid_iso,
                "system_at": t_after_iso,
            },
        )
        assert r_replay_new.status_code == 200
        assert [item["assertion_uid"] for item in r_replay_new.json()["data"]["items"]] == [v2_uid]

        # 7. 终态防重复审核：尝试再次审核已 SUPERSEDED 的 V1 或已 REJECTED 的候选断言必须返回 409。
        r_re_review_v1 = client.post(
            f"/v1/ontology/assertions/{v1_uid}/review",
            headers=headers,
            json={"action": "APPROVE"},
        )
        assert r_re_review_v1.status_code == 409

        r_cand_reject = client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_entity_uid": entity_uid,
                "predicate": "INSPECTION_POLICY",
                "all_of": [{"field": "pressure_bar", "op": "eq", "value": 20}],
            },
        )
        reject_uid = r_cand_reject.json()["data"]["assertion_uid"]
        r_do_reject = client.post(
            f"/v1/ontology/assertions/{reject_uid}/review",
            headers=headers,
            json={"action": "REJECT"},
        )
        assert r_do_reject.status_code == 200
        assert r_do_reject.json()["data"]["assertion"]["review_status"] == "REJECTED"
        assert r_do_reject.json()["data"]["assertion"]["system_to"] is not None

        r_re_review_rej = client.post(
            f"/v1/ontology/assertions/{reject_uid}/review",
            headers=headers,
            json={"action": "APPROVE"},
        )
        assert r_re_review_rej.status_code == 409


def test_applicability_evaluate_open_world_exclusion_isolation_and_stored_rules(isolated_db: Path) -> None:
    """验证开放世界 pending_confirmation、显式例外 excluded、多条款隔离防交叉污染与知识库持久化断言评估。"""
    _ = isolated_db
    app = create_app(settings=_make_settings())
    headers = _headers("tenant-ont-4", "kb-ont-4")

    with TestClient(app) as client:
        # 1. 显式规则评估：缺失 except_if 槽位 operating_mode 须返回 pending_confirmation 并列出 missing_slots。
        rules = [
            {
                "clause_id": "clause-A",
                "all_of": [
                    {"field": "service_tier", "op": "eq", "value": "tier-1"},
                    {"field": "pressure_bar", "op": "gte", "value": 10},
                ],
                "except_if": [{"field": "operating_mode", "op": "eq", "value": "trial"}],
                "conclusion": "apply_schedule_alpha",
            },
            {
                "clause_id": "clause-B",
                "all_of": [{"field": "service_tier", "op": "eq", "value": "tier-1"}],
                "except_if": [],
                "conclusion": "apply_schedule_beta",
            },
        ]

        r_pending = client.post(
            "/v1/ontology/applicability/evaluate",
            headers=headers,
            json={
                "facts": {"service_tier": "tier-1", "pressure_bar": 15},
                "rules": rules,
            },
        )
        assert r_pending.status_code == 200, r_pending.text
        pending_data = r_pending.json()["data"]
        assert "clause-A" in pending_data["pending_clause_ids"]
        assert "operating_mode" in pending_data["missing_slots"]
        assert "clause-B" in pending_data["applicable_clause_ids"]

        # 2. 多条款反例隔离：operating_mode=trial 仅排除 clause-A，绝不污染独立兄弟条款 clause-B。
        r_isolated = client.post(
            "/v1/ontology/applicability/evaluate",
            headers=headers,
            json={
                "facts": {"service_tier": "tier-1", "pressure_bar": 15, "operating_mode": "trial"},
                "rules": rules,
            },
        )
        assert r_isolated.status_code == 200, r_isolated.text
        iso_data = r_isolated.json()["data"]
        assert iso_data["excluded_clause_ids"] == ["clause-A"]
        assert iso_data["applicable_clause_ids"] == ["clause-B"]

        # 3. 冲突检测：两条均 applicable 且 conclusion 相互矛盾的条款应标记 conflict。
        r_conflict = client.post(
            "/v1/ontology/applicability/evaluate",
            headers=headers,
            json={
                "facts": {"service_tier": "tier-1", "pressure_bar": 15, "operating_mode": "production"},
                "rules": rules,
            },
        )
        assert r_conflict.status_code == 200, r_conflict.text
        conf_data = r_conflict.json()["data"]
        assert conf_data["overall_status"] == "conflict"
        assert len(conf_data["conflicts"]) >= 1

        # 4. 知识库持久化 APPROVED 断言评估（忽略未批准 CANDIDATE）。
        concept_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={"concept_code": "storage_cluster", "canonical_label": "存储集群"},
        ).json()["data"]["concept_uid"]

        client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_ref": "policy/clause-approved",
                "target_concept_uid": concept_uid,
                "predicate": "APPLIES_TO",
                "all_of": [{"field": "region", "op": "eq", "value": "cn-east"}],
                "except_if": [{"field": "sandbox", "op": "eq", "value": True}],
                "conclusion": "enable_replication",
                "review_status": "APPROVED",
            },
        )
        client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_ref": "policy/clause-candidate",
                "target_concept_uid": concept_uid,
                "predicate": "APPLIES_TO",
                "all_of": [{"field": "region", "op": "eq", "value": "cn-east"}],
                "conclusion": "candidate_only_rule",
                "review_status": "CANDIDATE",
            },
        )

        r_stored = client.post(
            "/v1/ontology/applicability/evaluate",
            headers=headers,
            json={
                "facts": {"region": "cn-east", "sandbox": False},
                "target_concept_uid": concept_uid,
            },
        )
        assert r_stored.status_code == 200, r_stored.text
        stored_data = r_stored.json()["data"]
        assert stored_data["evaluated_rule_count"] == 1
        assert stored_data["applicable_clause_ids"] == ["policy/clause-approved"]


def test_document_impact_analysis_and_tenant_kb_isolation(isolated_db: Path) -> None:
    """验证文档本体影响分析（概念层级闭包、关联实体、全状态断言与下游受影响文档）及多租户严格隔离。"""
    _ = isolated_db
    tenant_a = "tenant-ont-impact-a"
    kb_a = "kb-ont-impact-a"
    tenant_b = "tenant-ont-impact-b"
    kb_b = "kb-ont-impact-b"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)

    async def _seed_docs() -> tuple[str, str]:
        async with db_session.AsyncSessionLocal() as db:
            doc_primary = await submit_document(
                db,
                tenant_id=tenant_a,
                kb_id=kb_a,
                title="cooling_spec_main.md",
                content="# 冷却系统维保规范\n\n## 第 6 条 例行巡检\n离心循环泵在正常运行状态下须按月执行振动与压力复核。\n",
                mime_type="text/markdown",
                client_doc_id="ont-doc-primary",
                settings=settings,
                storage_client=storage,
            )
            doc_downstream = await submit_document(
                db,
                tenant_id=tenant_a,
                kb_id=kb_a,
                title="cooling_sop_downstream.md",
                content="# 冷却机组作业指导书\n\n## 第 2 条 维护准备\n面向工业设备总类及冷却机组执行标准化检维修作业。\n",
                mime_type="text/markdown",
                client_doc_id="ont-doc-downstream",
                settings=settings,
                storage_client=storage,
            )
            return (str(doc_primary["doc_uid"]), str(doc_downstream["doc_uid"]))

    doc_primary_uid, doc_downstream_uid = asyncio.run(_seed_docs())

    app = create_app(settings=settings)
    headers_a = _headers(tenant_a, kb_a)
    headers_b = _headers(tenant_b, kb_b)

    with TestClient(app) as client:
        root_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers_a,
            json={"concept_code": "rotary_equipment", "canonical_label": "旋转机械设备", "review_status": "APPROVED"},
        ).json()["data"]["concept_uid"]
        leaf_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers_a,
            json={
                "concept_code": "circulation_pump",
                "canonical_label": "循环泵",
                "parent_concept_uid": root_uid,
                "review_status": "APPROVED",
            },
        ).json()["data"]["concept_uid"]

        ent_uid = client.post(
            "/v1/ontology/entities",
            headers=headers_a,
            json={
                "concept_uid": leaf_uid,
                "namespace": "site-alpha",
                "external_asset_code": "CP-09",
                "entity_name": "九号循环泵",
                "aliases": ["CP09"],
            },
        ).json()["data"]["entity_uid"]

        # 主文档写入一条 APPROVED 断言和一条 CANDIDATE 断言。
        a1 = client.post(
            "/v1/ontology/assertions",
            headers=headers_a,
            json={
                "subject_ref": "spec/clause-6",
                "subject_entity_uid": ent_uid,
                "target_concept_uid": leaf_uid,
                "doc_uid": doc_primary_uid,
                "predicate": "APPLIES_TO",
                "all_of": [{"field": "operating_mode", "op": "eq", "value": "production"}],
                "review_status": "APPROVED",
            },
        )
        assert a1.status_code == 201, a1.text
        a1_uid = a1.json()["data"]["assertion_uid"]

        a2 = client.post(
            "/v1/ontology/assertions",
            headers=headers_a,
            json={
                "subject_ref": "spec/clause-7",
                "target_concept_uid": leaf_uid,
                "doc_uid": doc_primary_uid,
                "predicate": "APPLIES_TO",
                "all_of": [{"field": "operating_mode", "op": "eq", "value": "maintenance"}],
                "review_status": "CANDIDATE",
            },
        )
        assert a2.status_code == 201, a2.text

        # 下游文档绑定到父概念 root_uid（处于 leaf_uid 的传递层级闭包中）。
        a_down = client.post(
            "/v1/ontology/assertions",
            headers=headers_a,
            json={
                "subject_ref": "sop/clause-2",
                "target_concept_uid": root_uid,
                "doc_uid": doc_downstream_uid,
                "predicate": "APPLIES_TO",
                "review_status": "APPROVED",
            },
        )
        assert a_down.status_code == 201, a_down.text

        # 查询主文档影响分析。
        r_impact = client.get(f"/v1/ontology/impact/{doc_primary_uid}", headers=headers_a)
        assert r_impact.status_code == 200, r_impact.text
        impact = r_impact.json()["data"]
        assert impact["doc_uid"] == doc_primary_uid
        assert impact["direct_concept_uids"] == [leaf_uid]
        assert set(impact["closure_concept_uids"]) == {leaf_uid, root_uid}
        assert [e["entity_uid"] for e in impact["entities"]] == [ent_uid]
        assert impact["summary"]["approved_assertions"] == 1
        assert impact["summary"]["candidate_assertions"] == 1
        assert len(impact["downstream_documents"]) == 1
        assert impact["downstream_documents"][0]["doc_uid"] == doc_downstream_uid
        assert "shared_concept_closure" in impact["downstream_documents"][0]["impact_reasons"]

        # 多租户严格隔离：租户 B 不可读取、不可引用、不可审核、不可影响分析租户 A 资源。
        assert client.get("/v1/ontology/concepts", headers=headers_b).json()["data"]["total"] == 0
        assert client.get("/v1/ontology/entities", headers=headers_b).json()["data"]["total"] == 0
        assert client.get("/v1/ontology/assertions", headers=headers_b).json()["data"]["total"] == 0
        assert client.get(f"/v1/ontology/impact/{doc_primary_uid}", headers=headers_b).status_code == 404
        assert (
            client.post(
                "/v1/ontology/entities",
                headers=headers_b,
                json={
                    "concept_uid": leaf_uid,
                    "external_asset_code": "CROSS-01",
                    "entity_name": "跨租户越权实体",
                },
            ).status_code
            == 404
        )
        assert (
            client.post(
                f"/v1/ontology/assertions/{a1_uid}/review",
                headers=headers_b,
                json={"action": "REJECT"},
            ).status_code
            == 404
        )


def test_live_ontology_assisted_retrieval_and_ingest_link_port(isolated_db: Path) -> None:
    """验证 ontology-assisted 在线检索端口接线（concept_recall_port + applicability_rules_port）及入库 ontology_link_port。"""
    _ = isolated_db
    tenant_id = "tenant-ont-live"
    kb_id = "kb-ont-live"
    settings = _make_settings()
    storage = RustFSClient.from_settings(settings)

    async def _seed_and_verify() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as db:
            doc_res = await submit_document(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="cryogenic_valve_guide.md",
                content=(
                    "# 低温阀门运维手册\n\n## 第 4 条 例行检漏\n针对精密调节阀与超低温阀门（代号 CV-88），正常生产模式下须每周校验密封压力，试运行阶段除外。\n"
                ),
                mime_type="text/markdown",
                client_doc_id="ont-live-doc-1",
                settings=settings,
                storage_client=storage,
            )
            assert doc_res["http_status"] == 200
            return doc_res

    doc_res = asyncio.run(_seed_and_verify())
    doc_uid = str(doc_res["doc_uid"])

    app = create_app(settings=settings)
    headers = _headers(tenant_id, kb_id)

    with TestClient(app) as client:
        root_concept_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "industrial_valve",
                "canonical_label": "工业阀门",
                "review_status": "APPROVED",
            },
        ).json()["data"]["concept_uid"]

        sub_concept_uid = client.post(
            "/v1/ontology/concepts",
            headers=headers,
            json={
                "concept_code": "cryogenic_valve",
                "canonical_label": "超低温阀门",
                "parent_concept_uid": root_concept_uid,
                "review_status": "APPROVED",
            },
        ).json()["data"]["concept_uid"]

        entity_uid = client.post(
            "/v1/ontology/entities",
            headers=headers,
            json={
                "concept_uid": sub_concept_uid,
                "namespace": "cryo-line",
                "external_asset_code": "CV-88",
                "entity_name": "八十八号精密调节阀",
                "aliases": ["精密调节阀", "CV88"],
            },
        ).json()["data"]["entity_uid"]

        now_start = (datetime.now(TZ) - timedelta(days=1)).isoformat()
        r_assert = client.post(
            "/v1/ontology/assertions",
            headers=headers,
            json={
                "subject_ref": "cryo/clause-4",
                "subject_entity_uid": entity_uid,
                "target_concept_uid": sub_concept_uid,
                "doc_uid": doc_uid,
                "predicate": "APPLIES_TO",
                "all_of": [{"field": "operating_mode", "op": "eq", "value": "production"}],
                "except_if": [{"field": "trial_phase", "op": "eq", "value": True}],
                "conclusion": "weekly_leak_check",
                "review_status": "APPROVED",
                "valid_from": now_start,
            },
        )
        assert r_assert.status_code == 201, r_assert.text

        # 1. 通过 HTTP /v1/retrieve 调用 ontology-assisted profile，验证算子链与实时端口正常执行。
        r_retrieve = client.post(
            "/v1/retrieve",
            headers=headers,
            json={
                "query": "超低温阀门 检漏 压力",
                "profile": "ontology-assisted",
                "top_k": 5,
                "debug_trace": True,
            },
        )
        assert r_retrieve.status_code == 200, r_retrieve.text
        ret_data = r_retrieve.json()["data"]
        assert ret_data["profile"] == "ontology-assisted"
        assert len(ret_data["evidences"]) >= 1
        assert ret_data["evidences"][0]["doc_uid"] == doc_uid
        stage_ops = [stage["op"] for stage in ret_data["trace"]["stages"]]
        assert "recall.concept@1.0.0" in stage_ops
        assert "evidence.applicability@1.0.0" in stage_ops
        assert "_meta" in ret_data
        assert "applicability" in ret_data["_meta"]
        assert "cryo/clause-4" in ret_data["_meta"]["applicability"]["pending_clause_ids"]

    # 2. 通过服务层传入 query_facts 验证 applicability_rules_port 实时判定 applicable 与 excluded，以及入库 ontology_link_port。
    async def _verify_live_ports() -> None:
        async with db_session.AsyncSessionLocal() as db:
            res_applicable = await execute_retrieval(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query="工业阀门 检漏",
                profile="ontology-assisted",
                top_k=5,
                query_facts={"operating_mode": "production", "trial_phase": False},
                settings=settings,
            )
            assert res_applicable["profile"] == "ontology-assisted"
            assert len(res_applicable["evidences"]) >= 1
            assert res_applicable["_meta"]["applicability"]["applicable_clause_ids"] == ["cryo/clause-4"]
            assert res_applicable["evidences"][0]["applicability"]["overall_status"] == "applicable"

            res_excluded = await execute_retrieval(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query="工业阀门 检漏",
                profile="ontology-assisted",
                top_k=5,
                query_facts={"operating_mode": "production", "trial_phase": True},
                settings=settings,
            )
            assert res_excluded["_meta"]["applicability"]["excluded_clause_ids"] == ["cryo/clause-4"]
            assert res_excluded["evidences"][0]["applicability"]["overall_status"] == "excluded"

            sample_chunk = ChunkRecord(
                chunk_uid="chunk-link-test-1",
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=str(doc_res["build_uid"]),
                chunk_index=0,
                node_id="n1",
                parent_node_id=None,
                doc_title="低温阀门运维手册",
                heading_path="低温阀门运维手册 > 第 4 条",
                chunk_text="现场巡检发现精密调节阀（CV-88）密封完好。",
                raw_text="现场巡检发现精密调节阀（CV-88）密封完好。",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=20,
            )
            linked = await link_chunks_to_ontology(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                chunks=[sample_chunk],
            )
            assert "chunk-link-test-1" in linked
            assert entity_uid in linked["chunk-link-test-1"]["entity_uids"]
            assert sub_concept_uid in linked["chunk-link-test-1"]["concept_uids"]

    asyncio.run(_verify_live_ports())

    # 3. 通过自定义入库 Release 流水线（包含 ontology.link@1.0.0）验证 document_service.py 实时 ontology_link_port 接线。
    with TestClient(app) as client:
        r_rel = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=headers,
            json={
                "release_code": "ontology-ingest-test@1",
                "definition": {
                    "kind": "release",
                    "name": "ontology-ingest-test",
                    "version": 1,
                    "ingest_routes": {
                        "text/markdown": {
                            "kind": "ingest",
                            "name": "structured-text-ontology-link",
                            "version": 1,
                            "input": "source_ref/v1",
                            "nodes": [
                                {"id": "decoded", "op": "text.decode@1.0.0", "from": "input"},
                                {"id": "probed", "op": "page.probe@1.0.0", "from": "decoded"},
                                {"id": "tree", "op": "dom.assemble@1.0.0", "from": "probed"},
                                {"id": "repaired", "op": "structure.repair@1.0.0", "from": "tree"},
                                {"id": "chunks", "op": "chunk.hybrid@1.0.0", "from": "repaired"},
                                {"id": "linked", "op": "ontology.link@1.0.0", "from": "chunks"},
                                {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["repaired", "linked"]},
                            ],
                            "output": "bundle",
                        },
                    },
                    "retrieve_profiles": {
                        "default": "ontology-assisted@1",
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
                    "policies": ["current-version@1", "source-required@1"],
                },
            },
        )
        assert r_rel.status_code in (200, 201), r_rel.text

    async def _verify_live_ingest_pipeline() -> None:
        async with db_session.AsyncSessionLocal() as db:
            ingested = await submit_document(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="valve_maintenance_log.md",
                content="# 巡检记录\n\n对精密调节阀 CV-88 执行周期性密封校验并归档。\n",
                mime_type="text/markdown",
                client_doc_id="ont-live-doc-2",
                settings=settings,
                storage_client=storage,
            )
            assert ingested["http_status"] == 200

    asyncio.run(_verify_live_ingest_pipeline())
