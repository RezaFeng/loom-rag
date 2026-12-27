# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 02:40:00
# @Author  : yangyuexiong
# @File    : test_stage7_tables.py
"""PR #7 Slice 1 端到端测试：Ch. 8 双轨结构化表格抽取、量纲清洗、列存压缩、只读查询 DSL 与多租户可见性隔离。"""

import asyncio
import zlib
from datetime import UTC, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.api.v1.routes.tables import router as tables_router
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus, Environment
from app.db import session as db_session
from app.documents.table_store import (
    COLUMNAR_FORMAT_VERSION,
    build_structured_table_from_rows,
    build_table_columnar_key,
    clean_numeric_cell,
    deserialize_columnar_table,
    execute_table_query,
    serialize_columnar_table,
)
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbDocument
from app.models.taxonomy import KbTableMeta
from app.services.document_service import delete_document
from app.services.evidence.tables import list_structured_tables, query_structured_table
from tests.ingest_support import create_ingest_app, submit_with_test_worker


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


def _create_app_with_tables() -> FastAPI:
    """创建 FastAPI 测试应用，若 router.py 尚未挂载 tables 路由则在测试实例中按 /v1 挂载。"""
    app = create_ingest_app(settings=_make_settings())
    mounted_paths = {getattr(route, "path", "") for route in app.routes}
    if "/v1/tables" not in mounted_paths:
        app.include_router(tables_router, prefix="/v1")
    return app


def _build_metrics_markdown(row_count: int, *, title: str = "微服务运行指标明细表") -> str:
    """构造含丰富量纲单位（ms/%/￥/MB/kPa/℃）的 Markdown 表格文档。"""
    regions = ("华东", "华北", "华南")
    lines = [
        f"# {title}",
        "",
        "| service_name | region | response_time | availability | monthly_cost | mem_usage | pressure | temperature |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for idx in range(1, row_count + 1):
        region = regions[(idx - 1) % len(regions)]
        latency = f"{50.0 + idx * 2.5:.1f}ms"
        avail = f"{95.0 + (idx % 5) * 1.1:.1f}%"
        cost = f"￥{1000 + idx * 50:,.2f}"
        mem = f"{32 + idx * 2}MB"
        pressure = f"{10.0 + idx * 0.5:.1f}kPa"
        temp = f"{30.0 + (idx % 10) * 0.5:.1f}℃"
        lines.append(f"| svc-{idx:03d} | {region} | {latency} | {avail} | {cost} | {mem} | {pressure} | {temp} |")
    return "\n".join(lines) + "\n"


def _build_metrics_csv(row_count: int) -> str:
    """构造含货币与百分比量纲的 CSV 台账数据。"""
    lines = ["item_code,category,latency,uptime,price"]
    categories = ("核心节点", "边缘节点", "存储节点")
    for idx in range(1, row_count + 1):
        cat = categories[(idx - 1) % len(categories)]
        lines.append(f'NODE-{idx:03d},{cat},{80.5 + idx:.1f}ms,{99.0 + (idx % 9) * 0.1:.1f}%,"￥{1200 + idx * 25:,.2f}"')
    return "\n".join(lines) + "\n"


def test_numeric_unit_stripping_cleaner_and_columnar_roundtrip() -> None:
    """验证多类工程/货币/百分比量纲剥离、原始文本保留、防误拆及 zlib 列存往返一致性。"""
    cases = [
        ("120.5ms", 120.5, "float", "ms"),
        ("99.8%", 99.8, "float", "%"),
        ("￥1,250.00", 1250.0, "float", "￥"),
        ("50MB", 50, "integer", "MB"),
        ("12.5kPa", 12.5, "float", "kPa"),
        ("36.5℃", 36.5, "float", "℃"),
        ("-$2,400.50", -2400.5, "float", "$"),
        ("2026-01-15", "2026-01-15", "string", None),
        ("SRV-001", "SRV-001", "string", None),
        ("true", True, "boolean", None),
        ("N/A", None, "null", None),
    ]
    for raw_text, expected_val, expected_type, expected_unit in cases:
        cleaned = clean_numeric_cell(raw_text)
        assert cleaned.raw == raw_text
        assert cleaned.value == expected_val
        assert cleaned.value_type == expected_type
        assert cleaned.unit == expected_unit

    rows = [
        ["service_name", "response_time", "availability", "monthly_cost", "mem_usage", "enabled"],
        ["svc-1", "120.5ms", "99.8%", "￥1,250.00", "50MB", "是"],
        ["svc-2", "80ms", "99.2%", "￥980.00", "64MB", "否"],
        ["svc-3", "N/A", "98.5%", "￥1,500.50", "128MB", "是"],
    ]
    extracted = build_structured_table_from_rows(rows, table_title="样例指标表", min_rows=3)
    assert extracted is not None
    assert extracted.row_count == 3
    assert extracted.schema_json["format"] == COLUMNAR_FORMAT_VERSION
    assert extracted.schema_json["unit_map"] == {
        "response_time": "ms",
        "availability": "%",
        "monthly_cost": "￥",
        "mem_usage": "MB",
    }

    col_types = {col["name"]: col["type"] for col in extracted.schema_json["columns"]}
    assert col_types == {
        "service_name": "string",
        "response_time": "float",
        "availability": "float",
        "monthly_cost": "float",
        "mem_usage": "integer",
        "enabled": "boolean",
    }
    assert extracted.columns["response_time"] == [120.5, 80.0, None]
    assert extracted.raw_columns["response_time"] == ["120.5ms", "80ms", "N/A"]
    assert extracted.columns["monthly_cost"] == [1250.0, 980.0, 1500.5]
    assert extracted.raw_columns["monthly_cost"] == ["￥1,250.00", "￥980.00", "￥1,500.50"]

    key = build_table_columnar_key("t-1", "kb-1", "b-1", "tbl-1")
    assert key == "t-1/kb-1/b-1/tbl-1.parquet"

    payload = extracted.to_columnar_payload(table_uid="tbl-1")
    blob = serialize_columnar_table(payload)
    assert blob[:4] == b"PAR1"
    restored = deserialize_columnar_table(blob)
    assert restored == payload


def test_dual_track_threshold_markdown_and_csv_ingest_persistence(isolated_db: Path) -> None:
    """验证 >=20 行 Markdown/CSV 大表落盘 KbTableMeta 与 RustFS 列存对象，而 <20 行小表仅走文本轨。"""
    _ = isolated_db
    tenant_id = "tenant-stage7"
    kb_id = "kb-stage7"

    async def _run() -> None:
        settings = _make_settings()
        storage = RustFSClient.from_settings(settings)

        async with db_session.AsyncSessionLocal() as db:
            # 1. 19 行小表（<20）：不写入 KbTableMeta，仅走常规文本切块轨。
            small_res = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="small_metrics.md",
                content=_build_metrics_markdown(19, title="小表指标"),
                mime_type="text/markdown",
                client_doc_id="doc-small-19",
                settings=settings,
                storage_client=storage,
            )
            assert small_res["http_status"] == 200
            small_tables = await list_structured_tables(db, tenant_id=tenant_id, kb_id=kb_id, doc_uid=small_res["doc_uid"])
            assert small_tables == []

            # 2. 60 行 Markdown 大表（>=20）：写入 KbTableMeta + RustFS 列存对象。
            large_res = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="large_metrics.md",
                content=_build_metrics_markdown(60, title="生产监控大表"),
                mime_type="text/markdown",
                client_doc_id="doc-large-60",
                settings=settings,
                storage_client=storage,
            )
            assert large_res["http_status"] == 200

            md_tables = await list_structured_tables(db, tenant_id=tenant_id, kb_id=kb_id, doc_uid=large_res["doc_uid"])
            assert len(md_tables) == 1
            md_meta = md_tables[0]
            assert md_meta["row_count"] == 60
            assert md_meta["build_uid"] == large_res["build_uid"]
            expected_prefix = f"{tenant_id}/{kb_id}/{large_res['build_uid']}/"
            assert md_meta["parquet_object_key"].startswith(expected_prefix)
            assert md_meta["parquet_object_key"].endswith(".parquet")
            assert await storage.exists(storage.bucket_parquet, md_meta["parquet_object_key"])
            stored_blob = await storage.get_object(storage.bucket_parquet, md_meta["parquet_object_key"])
            assert stored_blob[:4] == b"PAR1"
            assert md_meta["table_schema"]["unit_map"]["response_time"] == "ms"
            assert md_meta["table_schema"]["unit_map"]["availability"] == "%"
            assert md_meta["table_schema"]["unit_map"]["monthly_cost"] == "￥"
            assert md_meta["table_schema"]["unit_map"]["mem_usage"] == "MB"
            assert md_meta["table_schema"]["unit_map"]["pressure"] == "kPa"
            assert md_meta["table_schema"]["unit_map"]["temperature"] == "℃"

            # 3. 25 行 CSV 大表（>=20）：同样自动入双轨并可查询。
            csv_res = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="inventory.csv",
                content=_build_metrics_csv(25),
                mime_type="text/csv",
                client_doc_id="doc-csv-25",
                settings=settings,
                storage_client=storage,
            )
            assert csv_res["http_status"] == 200
            csv_tables = await list_structured_tables(db, tenant_id=tenant_id, kb_id=kb_id, doc_uid=csv_res["doc_uid"])
            assert len(csv_tables) == 1
            assert csv_tables[0]["row_count"] == 25
            assert await storage.exists(storage.bucket_parquet, csv_tables[0]["parquet_object_key"])

            # 验证数据库总表数量恰好为 2（小表未落库）。
            all_db_tables = list(
                (
                    await db.execute(
                        select(KbTableMeta).where(
                            KbTableMeta.tenant_id == tenant_id,
                            KbTableMeta.kb_id == kb_id,
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            assert len(all_db_tables) == 2

    asyncio.run(_run())


def test_query_dsl_filters_group_by_aggregations_order_limit_summary_and_fuzzy_columns(isolated_db: Path) -> None:
    """端到端验证只读查询 DSL：过滤/聚合/排序/50行上限/截断前全量 summary_stats 与模糊列名建议/纠偏。"""
    _ = isolated_db
    tenant_id = "tenant-dsl"
    kb_id = "kb-dsl"
    app = _create_app_with_tables()

    with TestClient(app) as client:
        submit_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=_headers(tenant_id, kb_id),
            json={
                "title": "ops_metrics.md",
                "content": _build_metrics_markdown(60, title="服务指标台账"),
                "mime_type": "text/markdown",
                "client_doc_id": "ops-metrics-60",
            },
        )
        assert submit_resp.status_code == 200, submit_resp.text
        doc_uid = submit_resp.json()["data"]["doc_uid"]

        # 1. GET /v1/tables 列出结构化表格
        list_resp = client.get(
            "/v1/tables",
            headers=_headers(tenant_id, kb_id),
            params={"doc_uid": doc_uid},
        )
        assert list_resp.status_code == 200, list_resp.text
        tables = list_resp.json()["data"]
        assert len(tables) == 1
        table_uid = tables[0]["table_uid"]

        # 2. 截断前全量 summary_stats + limit 截断 + order_by + 原始文本保留
        # idx = 1..60 -> response_time = 50 + 2.5*idx => 52.5 .. 200.0
        # 过滤 response_time > 100ms => idx = 21..60（共 40 行）
        q_filter = client.post(
            f"/v1/tables/{table_uid}/query",
            headers=_headers(tenant_id, kb_id),
            json={
                "select": ["service_name", "region", "response_time", "monthly_cost"],
                "filters": [
                    {"column": "response_time", "op": "gt", "value": "100ms"},
                    {"column": "region", "op": "in", "value": ["华东", "华北", "华南"]},
                    {"column": "service_name", "op": "contains", "value": "SVC-"},
                ],
                "order_by": [{"column": "response_time", "direction": "desc"}],
                "limit": 5,
            },
        )
        assert q_filter.status_code == 200, q_filter.text
        data = q_filter.json()["data"]
        assert data["total_matched_rows"] == 40
        assert data["returned_rows"] == 5
        assert data["truncated"] is True
        assert [row["response_time"] for row in data["rows"]] == [200.0, 197.5, 195.0, 192.5, 190.0]
        assert data["raw_rows"][0]["response_time"] == "200.0ms"
        assert data["raw_rows"][0]["monthly_cost"] == "￥4,000.00"

        # 校验 summary_stats 是基于全量 40 条命中行（而非仅返回的 5 条）计算的！
        summary = data["summary_stats"]
        assert summary["total_matched_rows"] == 40
        assert summary["returned_rows"] == 5
        assert summary["truncated"] is True
        rt_stats = summary["columns"]["response_time"]
        expected_rts = [50.0 + idx * 2.5 for idx in range(21, 61)]
        assert rt_stats["count"] == 40
        assert rt_stats["min"] == pytest.approx(min(expected_rts))
        assert rt_stats["max"] == pytest.approx(max(expected_rts))
        assert rt_stats["sum"] == pytest.approx(sum(expected_rts))
        assert rt_stats["avg"] == pytest.approx(sum(expected_rts) / 40)
        assert rt_stats["unit"] == "ms"

        # 3. group_by + sum/avg/min/max/count + order_by（按聚合别名降序）
        q_agg = client.post(
            f"/v1/tables/{table_uid}/query",
            headers=_headers(tenant_id, kb_id),
            json={
                "filters": [{"column": "monthly_cost", "op": "gte", "value": 2000}],
                "group_by": ["region"],
                "aggregations": [
                    {"column": "*", "func": "count", "alias": "svc_cnt"},
                    {"column": "monthly_cost", "func": "sum", "alias": "total_cost"},
                    {"column": "response_time", "func": "avg", "alias": "avg_rt"},
                    {"column": "availability", "func": "min", "alias": "min_avail"},
                    {"column": "mem_usage", "func": "max", "alias": "max_mem"},
                ],
                "order_by": [{"column": "total_cost", "direction": "desc"}],
                "limit": 10,
            },
        )
        assert q_agg.status_code == 200, q_agg.text
        agg_data = q_agg.json()["data"]
        assert agg_data["returned_rows"] == 3
        assert agg_data["raw_rows"] is None
        totals = [row["total_cost"] for row in agg_data["rows"]]
        assert totals == sorted(totals, reverse=True)
        # monthly_cost >= 2000 对应 idx = 20..60，共 41 行
        assert sum(row["svc_cnt"] for row in agg_data["rows"]) == 41
        assert agg_data["summary_stats"]["columns"]["monthly_cost"]["count"] == 41

        # 4. REST 校验 limit > 50 被 Pydantic 契约拒绝（全局校验异常处理器统一返回 400）
        q_over_limit = client.post(
            f"/v1/tables/{table_uid}/query",
            headers=_headers(tenant_id, kb_id),
            json={"limit": 51},
        )
        assert q_over_limit.status_code == 400

        # 5. 未知列名 + auto_correct_columns=False -> 400 且携带 difflib 模糊候选建议
        q_typo = client.post(
            f"/v1/tables/{table_uid}/query",
            headers=_headers(tenant_id, kb_id),
            json={
                "select": ["service_name", "responce_time"],
                "auto_correct_columns": False,
            },
        )
        assert q_typo.status_code == 400
        err_body = q_typo.json()
        assert "response_time" in err_body["message"]
        assert "response_time" in err_body["data"]["suggestions"]

        # 6. 未知列名 + auto_correct_columns=True -> 自动纠偏并记录 column_corrections
        q_autocorrect = client.post(
            f"/v1/tables/{table_uid}/query",
            headers=_headers(tenant_id, kb_id),
            json={
                "select": ["service_name", "responce_time"],
                "filters": [{"column": "availabilty", "op": "gte", "value": 98.0}],
                "order_by": [{"column": "responce_time", "direction": "asc"}],
                "limit": 5,
                "auto_correct_columns": True,
            },
        )
        assert q_autocorrect.status_code == 200, q_autocorrect.text
        corr_data = q_autocorrect.json()["data"]
        assert corr_data["column_corrections"] == {
            "responce_time": "response_time",
            "availabilty": "availability",
        }
        assert corr_data["columns"] == ["service_name", "response_time"]
        assert corr_data["returned_rows"] == 5

        # 7. 完全无相近列的非法列名即便开启 auto_correct_columns=True 也必须 400 拦截
        q_bogus = client.post(
            f"/v1/tables/{table_uid}/query",
            headers=_headers(tenant_id, kb_id),
            json={
                "select": ["nonexistent_xyz_column"],
                "auto_correct_columns": True,
            },
        )
        assert q_bogus.status_code == 400

    # 8. 直接调用服务层 query_structured_table 时 limit > 50 也严格硬截断在 50 行以内
    async def _check_service_cap() -> None:
        async with db_session.AsyncSessionLocal() as db:
            res = await query_structured_table(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                table_uid=table_uid,
                query_spec={"limit": 100},
                settings=_make_settings(),
            )
            assert res["total_matched_rows"] == 60
            assert res["returned_rows"] == 50
            assert res["truncated"] is True
            assert len(res["rows"]) == 50
            assert res["summary_stats"]["columns"]["response_time"]["count"] == 60

    asyncio.run(_check_service_cap())


def test_tenant_isolation_active_build_visibility_and_delete_cleanup(isolated_db: Path) -> None:
    """验证多租户/多知识库隔离、仅 ACTIVE 生效构建可见（旧版/暂存/废止均隐藏）及删文档级联清理。"""
    _ = isolated_db
    tenant_a = "tenant-alpha"
    tenant_b = "tenant-beta"
    kb_1 = "kb-main"
    kb_2 = "kb-other"
    app = _create_app_with_tables()

    with TestClient(app) as client:
        # 1. 租户 A 上传 v1（22 行）
        v1_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=_headers(tenant_a, kb_1),
            json={
                "title": "service_ledger.md",
                "content": _build_metrics_markdown(22, title="账单明细 v1"),
                "mime_type": "text/markdown",
                "client_doc_id": "ledger-doc-1",
            },
        )
        assert v1_resp.status_code == 200
        doc_uid = v1_resp.json()["data"]["doc_uid"]
        v1_tables = client.get("/v1/tables", headers=_headers(tenant_a, kb_1)).json()["data"]
        assert len(v1_tables) == 1
        v1_table_uid = v1_tables[0]["table_uid"]
        assert v1_tables[0]["row_count"] == 22

        # 2. 租户 B 或租户 A 的另一个 KB 均不可见该表，直接查 table_uid 返回 404
        assert client.get("/v1/tables", headers=_headers(tenant_b, kb_1)).json()["data"] == []
        assert client.get("/v1/tables", headers=_headers(tenant_a, kb_2)).json()["data"] == []
        assert client.post(f"/v1/tables/{v1_table_uid}/query", headers=_headers(tenant_b, kb_1), json={}).status_code == 404
        assert client.post(f"/v1/tables/{v1_table_uid}/query", headers=_headers(tenant_a, kb_2), json={}).status_code == 404

        # 3. 蓝绿升级至 v2（28 行）：旧 build 的 v1_table_uid 必须自动隐藏，仅 v2_table_uid 可见
        v2_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=_headers(tenant_a, kb_1),
            json={
                "title": "service_ledger.md",
                "content": _build_metrics_markdown(28, title="账单明细 v2"),
                "mime_type": "text/markdown",
                "client_doc_id": "ledger-doc-1",
            },
        )
        assert v2_resp.status_code == 200
        v2_tables = client.get("/v1/tables", headers=_headers(tenant_a, kb_1)).json()["data"]
        assert len(v2_tables) == 1
        v2_table_uid = v2_tables[0]["table_uid"]
        assert v2_table_uid != v1_table_uid
        assert v2_tables[0]["row_count"] == 28
        assert client.post(f"/v1/tables/{v1_table_uid}/query", headers=_headers(tenant_a, kb_1), json={}).status_code == 404
        assert client.post(f"/v1/tables/{v2_table_uid}/query", headers=_headers(tenant_a, kb_1), json={}).status_code == 200

        # 4. 插入一个未激活构建（staged）的表格元数据，验证严格按 active_build_uid 过滤不会泄露
        async def _check_visibility_states() -> None:
            settings = _make_settings()
            storage = RustFSClient.from_settings(settings)
            async with db_session.AsyncSessionLocal() as db:
                db.add(
                    KbTableMeta(
                        table_uid="00000000-0000-7000-8000-stagedtable1",
                        tenant_id=tenant_a,
                        kb_id=kb_1,
                        doc_uid=doc_uid,
                        doc_version=3,
                        build_uid="00000000-0000-7000-8000-stagedbuild1",
                        table_title="未切换暂存表",
                        kv_context_json=None,
                        schema_json={"column_names": ["a"], "columns": []},
                        row_count=30,
                        parquet_object_key=f"{tenant_a}/{kb_1}/staged/staged.parquet",
                    ),
                )
                await db.commit()

                visible_now = await list_structured_tables(db, tenant_id=tenant_a, kb_id=kb_1)
                assert [item["table_uid"] for item in visible_now] == [v2_table_uid]
                with pytest.raises(CustomException) as exc_info:
                    await query_structured_table(
                        db,
                        tenant_id=tenant_a,
                        kb_id=kb_1,
                        table_uid="00000000-0000-7000-8000-stagedtable1",
                        query_spec={},
                        storage_client=storage,
                        settings=settings,
                    )
                assert exc_info.value.status_code == 404

                # 5. 文档置为 ABOLISHED（废止）后，表格完全不可见
                doc = (
                    await db.execute(
                        select(KbDocument).where(
                            KbDocument.tenant_id == tenant_a,
                            KbDocument.kb_id == kb_1,
                            KbDocument.doc_uid == doc_uid,
                        ),
                    )
                ).scalar_one()
                doc.lifecycle_status = DocumentLifecycleStatus.ABOLISHED.value
                await db.commit()

                assert await list_structured_tables(db, tenant_id=tenant_a, kb_id=kb_1) == []
                with pytest.raises(CustomException) as exc_abolished:
                    await query_structured_table(
                        db,
                        tenant_id=tenant_a,
                        kb_id=kb_1,
                        table_uid=v2_table_uid,
                        query_spec={},
                        storage_client=storage,
                        settings=settings,
                    )
                assert exc_abolished.value.status_code == 404

                # 恢复 ACTIVE 后验证 delete_document 级联删除所有 KbTableMeta 行及列存对象
                doc.lifecycle_status = DocumentLifecycleStatus.ACTIVE.value
                await db.commit()

                v2_key = v2_tables[0]["parquet_object_key"]
                assert await storage.exists(storage.bucket_parquet, v2_key)
                await delete_document(
                    db,
                    tenant_id=tenant_a,
                    kb_id=kb_1,
                    doc_uid=doc_uid,
                    actor="test-admin",
                    is_admin=True,
                    settings=settings,
                    storage_client=storage,
                )
                remaining_meta = list(
                    (
                        await db.execute(
                            select(KbTableMeta).where(
                                KbTableMeta.tenant_id == tenant_a,
                                KbTableMeta.kb_id == kb_1,
                                KbTableMeta.doc_uid == doc_uid,
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert remaining_meta == []
                assert not await storage.exists(storage.bucket_parquet, v2_key)

        asyncio.run(_check_visibility_states())


def test_execute_table_query_edge_cases() -> None:
    """验证空表过滤、非法操作符、字符串列求 sum 拦截及全局无分组聚合。"""
    rows = [
        ["name", "score", "note"],
        ["alpha", "10", "ok"],
        ["beta", "20", "warn"],
        ["gamma", "30", "ok"],
    ]
    extracted = build_structured_table_from_rows(rows, min_rows=1)
    assert extracted is not None
    payload = extracted.to_columnar_payload(table_uid="t-edge")

    # 全局聚合（无 group_by）
    global_agg: dict[str, Any] = execute_table_query(
        payload,
        {
            "aggregations": [
                {"column": "*", "func": "count", "alias": "cnt"},
                {"column": "score", "func": "sum", "alias": "total_score"},
                {"column": "score", "func": "avg", "alias": "avg_score"},
            ],
        },
    )
    assert global_agg["rows"] == [{"cnt": 3, "total_score": 60.0, "avg_score": 20.0}]
    assert global_agg["total_matched_rows"] == 3

    # 非法操作符拦截
    with pytest.raises(CustomException) as bad_op:
        execute_table_query(payload, {"filters": [{"column": "score", "op": "regex", "value": ".*"}]})
    assert bad_op.value.status_code == 400

    # 非数值列 sum 拦截
    with pytest.raises(CustomException) as bad_sum:
        execute_table_query(payload, {"aggregations": [{"column": "name", "func": "sum"}]})
    assert bad_sum.value.status_code == 400

    # order_by 字符串简写（"-col" / "col desc" / "col asc" / 多列逗号分隔）
    desc_res = execute_table_query(payload, {"order_by": "-score"})
    assert [row["score"] for row in desc_res["rows"]] == [30, 20, 10]

    desc_kw_res = execute_table_query(payload, {"order_by": "score desc"})
    assert [row["score"] for row in desc_kw_res["rows"]] == [30, 20, 10]

    asc_res = execute_table_query(payload, {"order_by": "score"})
    assert [row["score"] for row in asc_res["rows"]] == [10, 20, 30]

    multi_res = execute_table_query(payload, {"order_by": "note asc, -score"})
    assert [(row["note"], row["score"]) for row in multi_res["rows"]] == [
        ("ok", 30),
        ("ok", 10),
        ("warn", 20),
    ]


def test_deserialize_columnar_table_rejects_zlib_bomb_and_oversized_payload() -> None:
    """验证有界 zlib 解压拦截高压缩比炸弹与超长压缩输入（413 / 41302）及截断损坏流（500 / 50041）。"""
    # 1. 高压缩比 zlib 炸弹：压缩后仅数 KB，解压后超过 2 MiB，传入 64 KiB 上限时必须报 41302。
    bomb_json = b'{"columns":{},"schema":{},"pad":"' + (b"A" * (2 * 1024 * 1024)) + b'"}'
    bomb_blob = zlib.compress(bomb_json, level=9)
    assert len(bomb_blob) < 16 * 1024

    with pytest.raises(CustomException) as bomb_exc:
        deserialize_columnar_table(bomb_blob, max_uncompressed_bytes=64 * 1024)
    assert bomb_exc.value.status_code == 413
    assert bomb_exc.value.custom_code == 41302

    # 2. 压缩体本身超过 max_compressed_bytes 时直接报 41302，不触发解压。
    with pytest.raises(CustomException) as comp_exc:
        deserialize_columnar_table(bomb_blob, max_compressed_bytes=64)
    assert comp_exc.value.status_code == 413
    assert comp_exc.value.custom_code == 41302

    # 3. 截断的不完整 zlib 流报 50041。
    valid_blob = serialize_columnar_table({"columns": {"a": [1]}, "schema": {"columns": []}})
    with pytest.raises(CustomException) as trunc_exc:
        deserialize_columnar_table(valid_blob[:-4])
    assert trunc_exc.value.status_code == 500
    assert trunc_exc.value.custom_code == 50041


def test_future_effective_date_structured_tables_hidden_everywhere(isolated_db: Path) -> None:
    """验证未来生效日期（effective_date > today）文档的结构化表格在列表与查询接口中均被严格隐藏。"""
    _ = isolated_db
    tenant_id = "tenant-future-tbl"
    kb_id = "kb-future-tbl"
    future_date = shanghai_now().date() + timedelta(days=30)
    today = shanghai_now().date()
    app = _create_app_with_tables()

    with TestClient(app) as client:
        submit_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=_headers(tenant_id, kb_id),
            json={
                "title": "future_metrics.md",
                "content": _build_metrics_markdown(24, title="未来生效指标表"),
                "mime_type": "text/markdown",
                "client_doc_id": "future-doc-1",
                "effective_date": future_date.isoformat(),
            },
        )
        assert submit_resp.status_code == 200, submit_resp.text
        doc_uid = submit_resp.json()["data"]["doc_uid"]

        # GET /v1/tables 必须隐藏未来生效文档的结构化表格。
        list_resp = client.get("/v1/tables", headers=_headers(tenant_id, kb_id))
        assert list_resp.status_code == 200
        assert list_resp.json()["data"] == []

        async def _get_raw_table_uid() -> str:
            async with db_session.AsyncSessionLocal() as db:
                row = (
                    await db.execute(
                        select(KbTableMeta).where(
                            KbTableMeta.tenant_id == tenant_id,
                            KbTableMeta.kb_id == kb_id,
                            KbTableMeta.doc_uid == doc_uid,
                        ),
                    )
                ).scalar_one()
                return row.table_uid

        table_uid = asyncio.run(_get_raw_table_uid())

        # 直接查询该 table_uid 必须返回 404。
        q_future = client.post(f"/v1/tables/{table_uid}/query", headers=_headers(tenant_id, kb_id), json={})
        assert q_future.status_code == 404

        # 将 effective_date 调整为今天并触发正式到期激活命令后，列表与查询均恢复可见。
        async def _activate_today() -> None:
            from datetime import datetime, time

            from app.services.publication.transitions import activate_due_pending_effective_documents

            async with db_session.AsyncSessionLocal() as db:
                await activate_due_pending_effective_documents(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    clock=lambda: datetime.combine(future_date, time(12, 0), tzinfo=UTC),
                    auto_commit=True,
                )
                doc = (
                    await db.execute(
                        select(KbDocument).where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.doc_uid == doc_uid,
                        ),
                    )
                ).scalar_one()
                doc.effective_date = today
                await db.commit()

        asyncio.run(_activate_today())

        list_now = client.get("/v1/tables", headers=_headers(tenant_id, kb_id))
        assert list_now.status_code == 200
        assert [item["table_uid"] for item in list_now.json()["data"]] == [table_uid]

        q_now = client.post(f"/v1/tables/{table_uid}/query", headers=_headers(tenant_id, kb_id), json={"limit": 5})
        assert q_now.status_code == 200
        assert q_now.json()["data"]["returned_rows"] == 5


def test_delete_document_route_cleans_parquet_and_closes_fallback_storage(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 DELETE /v1/documents/{doc_uid} 透传 app.state.rustfs_client 清理列存，且缺省回退客户端会被关闭。"""
    _ = isolated_db
    tenant_id = "tenant-del-p2"
    kb_id = "kb-del-p2"
    app = _create_app_with_tables()

    with TestClient(app) as client:
        submit_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=_headers(tenant_id, kb_id),
            json={
                "title": "cleanup_metrics.md",
                "content": _build_metrics_markdown(22, title="待删除指标表"),
                "mime_type": "text/markdown",
                "client_doc_id": "cleanup-doc-1",
            },
        )
        assert submit_resp.status_code == 200
        doc_uid = submit_resp.json()["data"]["doc_uid"]

        tables = client.get("/v1/tables", headers=_headers(tenant_id, kb_id)).json()["data"]
        assert len(tables) == 1
        table_uid = tables[0]["table_uid"]
        parquet_key = tables[0]["parquet_object_key"]

        # 验证 query_structured_table 未传入 storage_client 时会关闭本地构造的回退客户端。
        close_calls = 0
        original_close = RustFSClient.close

        async def _tracked_close(self: RustFSClient) -> None:
            nonlocal close_calls
            close_calls += 1
            await original_close(self)

        monkeypatch.setattr(RustFSClient, "close", _tracked_close)

        async def _query_with_fallback_storage() -> None:
            async with db_session.AsyncSessionLocal() as db:
                res = await query_structured_table(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    table_uid=table_uid,
                    query_spec={"limit": 3},
                    settings=_make_settings(),
                )
                assert res["returned_rows"] == 3

        asyncio.run(_query_with_fallback_storage())
        assert close_calls == 1

        # 通过 HTTP DELETE /v1/documents/{doc_uid} 删除文档并确认对象存储列存已被清理。
        app_storage: RustFSClient = app.state.rustfs_client
        assert asyncio.run(app_storage.exists(app_storage.bucket_parquet, parquet_key))

        del_resp = client.delete(f"/v1/documents/{doc_uid}", headers=_headers(tenant_id, kb_id))
        assert del_resp.status_code == 200
        assert not asyncio.run(app_storage.exists(app_storage.bucket_parquet, parquet_key))
