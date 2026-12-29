# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:00:00
# @Author  : yangyuexiong
# @File    : test_stage10_parquet_duckdb.py
"""Stage 10 Slice 2 单元测试：Apache Parquet（Polars+PyArrow）、SQLGlot 安全门禁与 DuckDB 锁定只读沙箱。"""

from __future__ import annotations

import asyncio
import io
import json
from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import Environment
from app.db import session as db_session
from app.documents.table_store import (
    COLUMNAR_FORMAT_VERSION,
    PARQUET_MAGIC,
    PARQUET_META_KEY,
    build_structured_table_from_rows,
    build_table_columnar_key,
    create_locked_duckdb_sandbox,
    deserialize_columnar_table,
    deserialize_parquet_arrow_table,
    execute_table_query,
    serialize_columnar_table,
    validate_readonly_duckdb_sql,
)
from app.integrations.storage import RustFSClient
from app.services.evidence.tables import list_structured_tables, query_structured_table
from tests.ingest_support import submit_with_test_worker


def _make_settings() -> BaseConfig:
    """构造离线测试环境配置。"""
    return BaseConfig(
        ENV=Environment.TEST.value,
        QDRANT_ENABLED=False,
        QDRANT_URL="",
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
    )


def test_parquet_zstd_magic_metadata_and_pyarrow_polars_readability() -> None:
    """验证序列化产物为真正 Zstd Apache Parquet（PAR1），附带 loom_table_meta 且可被 PyArrow 与 Polars 原生读取。"""
    rows = [
        ["device_id", "latency", "throughput", "cost", "enabled"],
        ["node-01", "12.5ms", "1,200req/s", "$120.50", "是"],
        ["node-02", "8.0ms", "950req/s", "$98.00", "否"],
        ["node-03", "N/A", "1,500req/s", "$145.25", "是"],
    ]
    extracted = build_structured_table_from_rows(rows, table_title="节点性能台账", min_rows=3)
    assert extracted is not None
    payload = extracted.to_columnar_payload(table_uid="tbl-parquet-1")

    blob = serialize_columnar_table(payload)
    assert blob[:4] == PARQUET_MAGIC
    assert blob[-4:] == PARQUET_MAGIC

    # 1. PyArrow 原生读取与 Schema 元数据验证
    arrow_table = pq.read_table(io.BytesIO(blob))
    assert arrow_table.num_rows == 3
    assert "device_id" in arrow_table.column_names
    assert "latency" in arrow_table.column_names
    assert "__raw__latency" in arrow_table.column_names
    assert "__raw__cost" in arrow_table.column_names
    assert "__raw__enabled" in arrow_table.column_names
    # device_id 展示文本与清洗值完全一致，无需冗余伴随 __raw__ 列
    assert "__raw__device_id" not in arrow_table.column_names

    raw_meta = arrow_table.schema.metadata or {}
    assert PARQUET_META_KEY in raw_meta
    loom_meta = json.loads(raw_meta[PARQUET_META_KEY].decode("utf-8"))
    assert loom_meta["format"] == COLUMNAR_FORMAT_VERSION == "apache_parquet_zstd/v2"
    assert loom_meta["table_title"] == "节点性能台账"
    assert loom_meta["row_count"] == 3
    assert loom_meta["column_types"]["latency"] == "float"
    assert loom_meta["column_units"]["latency"] == "ms"
    assert "__raw__latency" in loom_meta["raw_column_names"]

    # 2. Polars 原生读取验证
    polars_df = pl.read_parquet(io.BytesIO(blob))
    assert polars_df.height == 3
    assert polars_df["latency"].to_list() == [12.5, 8.0, None]
    assert polars_df["__raw__latency"].to_list() == ["12.5ms", "8.0ms", "N/A"]

    # 3. 对象键不含冗余 kb-parquet/ 前缀且以 .parquet 结尾
    object_key = build_table_columnar_key("tenant-a", "kb-1", "build-9", "tbl-parquet-1")
    assert object_key == "tenant-a/kb-1/build-9/tbl-parquet-1.parquet"
    assert not object_key.startswith("kb-parquet/")

    # 4. deserialize_columnar_table 往返完全一致
    restored = deserialize_columnar_table(blob)
    assert restored == payload


def test_parquet_decompression_bomb_rejected_before_and_during_read() -> None:
    """验证 Parquet 解压炸弹（元信息未压缩体积超限与字典展开体积超限）均被 413/41302 拦截。"""
    # 1. 非字典编码高压缩比 Zstd Parquet：元数据 total_byte_size > 2MiB，压缩体积很小 -> 读取前被拦截
    big_strings = [f"row-{idx:05d}-" + ("X" * 4080) for idx in range(512)]
    arrow_plain = pa.table({"payload": pa.array(big_strings, type=pa.string())})
    buf_plain = io.BytesIO()
    pq.write_table(arrow_plain, buf_plain, compression="zstd", use_dictionary=False)
    plain_bomb = buf_plain.getvalue()
    assert plain_bomb[:4] == PARQUET_MAGIC
    assert len(plain_bomb) < 64 * 1024

    with pytest.raises(CustomException) as exc_meta_bomb:
        deserialize_columnar_table(plain_bomb, max_uncompressed_bytes=64 * 1024)
    assert exc_meta_bomb.value.status_code == 413
    assert exc_meta_bomb.value.custom_code == 41302

    # 2. 字典编码高膨胀率 Parquet：元数据极小但展开内存 > 2MiB -> 按行组展开体积校验拦截
    dup_strings = ["A" * 4096 for _ in range(512)]
    arrow_dict = pa.table({"payload": pa.array(dup_strings, type=pa.string())})
    buf_dict = io.BytesIO()
    pq.write_table(arrow_dict, buf_dict, compression="zstd", use_dictionary=True)
    dict_bomb = buf_dict.getvalue()
    assert dict_bomb[:4] == PARQUET_MAGIC
    assert len(dict_bomb) < 64 * 1024

    with pytest.raises(CustomException) as exc_dict_bomb:
        deserialize_parquet_arrow_table(dict_bomb, max_uncompressed_bytes=64 * 1024)
    assert exc_dict_bomb.value.status_code == 413
    assert exc_dict_bomb.value.custom_code == 41302


@pytest.mark.parametrize(
    "malicious_sql",
    [
        "DROP TABLE authorized_table",
        "COPY authorized_table TO '/tmp/leak.parquet'",
        "PRAGMA database_list",
        "ATTACH '/tmp/evil.db' AS evil",
        "SET enable_external_access = true",
        "INSERT INTO authorized_table VALUES ('x', 1)",
        "DELETE FROM authorized_table",
        "UPDATE authorized_table SET score = 0",
        "CREATE TABLE hacked (a INT)",
        "SELECT * FROM read_parquet('/etc/passwd')",
        "SELECT * FROM read_csv('/etc/passwd')",
        "SELECT * FROM read_json('/etc/passwd')",
        "SELECT * FROM read_text('/etc/passwd')",
        "SELECT * FROM glob('/etc/*')",
        "SELECT * FROM sqlite_scan('/tmp/a.db', 't')",
        "SELECT * FROM postgres_scan('conn', 'public', 't')",
        "SELECT * FROM '/etc/passwd'",
        "SELECT name FROM unauthorized_table",
        "SELECT name FROM authorized_table; DROP TABLE authorized_table",
        "SELECT name FROM authorized_table UNION SELECT 'injected'",
        "SELECT secret_column FROM authorized_table",
        "SELECT * FROM authorized_table",
        "SELECT authorized_table.* FROM authorized_table",
    ],
)
def test_sqlglot_ast_validator_rejects_dangerous_and_unauthorized_sql(malicious_sql: str) -> None:
    """验证 SQLGlot AST 安全门禁严格拒绝 DDL/DML/COPY/PRAGMA/外部 I/O 表函数、多语句、SELECT * 及未授权列/表。"""
    with pytest.raises(CustomException) as exc_info:
        validate_readonly_duckdb_sql(malicious_sql, allowed_columns={"name", "score"})
    assert exc_info.value.status_code == 400
    assert exc_info.value.custom_code in {40041, 40047}


def test_sqlglot_ast_validator_rejects_select_star_but_allows_count_star() -> None:
    """验证 validate_readonly_duckdb_sql 拒绝裸 SELECT * 但放行聚合函数内的 COUNT(*)。"""
    with pytest.raises(CustomException) as star_exc:
        validate_readonly_duckdb_sql("SELECT * FROM authorized_table", {"a"})
    assert star_exc.value.status_code == 400
    assert star_exc.value.custom_code == 40047

    tree = validate_readonly_duckdb_sql('SELECT COUNT(*) AS "total" FROM "authorized_table"', {"a"})
    assert tree is not None


def test_sqlglot_ast_validator_accepts_valid_parameterized_select_and_order_alias() -> None:
    """验证合法的参数化只读 SELECT 及基于 SELECT 别名的 ORDER BY 可通过 SQLGlot AST 校验。"""
    valid_sql = (
        'SELECT "region", COUNT(*) AS "cnt", SUM("cost") AS "total_cost" '
        'FROM "authorized_table" WHERE "cost" >= ? GROUP BY "region" ORDER BY "total_cost" DESC LIMIT 10'
    )
    tree = validate_readonly_duckdb_sql(valid_sql, allowed_columns={"region", "cost"})
    assert tree is not None


def test_duckdb_locked_sandbox_fails_closed_on_external_io_and_config_mutation() -> None:
    """验证 DuckDB 沙箱在 lock_configuration = true 后对外部文件读取与配置解锁均强制失败关闭。"""
    arrow_tbl = pl.DataFrame({"name": ["alpha", "beta"], "score": [10, 20]}).to_arrow()
    conn = create_locked_duckdb_sandbox(arrow_tbl)
    try:
        # 正常查询已授权表成功
        rows = conn.execute('SELECT "name", "score" FROM "authorized_table" WHERE "score" > ?', [15]).fetchall()
        assert rows == [("beta", 20)]

        # 外部文件读取必须失败关闭
        with pytest.raises(duckdb.Error):
            conn.execute("SELECT * FROM read_csv('/etc/passwd')").fetchall()

        with pytest.raises(duckdb.Error):
            conn.execute("SELECT * FROM read_parquet('/etc/passwd')").fetchall()

        # 尝试在 lock_configuration = true 后重新开启外部访问必须失败关闭
        with pytest.raises(duckdb.Error):
            conn.execute("SET enable_external_access = true")

        with pytest.raises(duckdb.Error):
            conn.execute("SET autoload_known_extensions = true")
    finally:
        conn.close()


def test_parameterized_filter_neutralizes_sql_injection_payloads() -> None:
    """验证过滤值中的 SQL 注入载荷通过 DuckDB 参数绑定仅作为普通字面量处理，不改变语义或泄露数据。"""
    rows = [
        ["service_name", "region", "latency"],
        ["svc-001", "华东", "50.0ms"],
        ["svc-002", "华北", "75.0ms"],
        ["' OR 1=1 --", "华南", "90.0ms"],
    ]
    extracted = build_structured_table_from_rows(rows, min_rows=1)
    assert extracted is not None
    payload = extracted.to_columnar_payload(table_uid="tbl-sqli")

    # 1. eq 注入载荷仅精确匹配字面量相等的 1 行（不会匹配全部 3 行）
    res_literal = execute_table_query(
        payload,
        {"filters": [{"column": "service_name", "op": "eq", "value": "' OR 1=1 --"}]},
    )
    assert res_literal["total_matched_rows"] == 1
    assert res_literal["rows"][0]["service_name"] == "' OR 1=1 --"

    # 2. 不存在的注入载荷返回 0 行且不报错
    res_drop = execute_table_query(
        payload,
        {"filters": [{"column": "service_name", "op": "eq", "value": "svc-001'; DROP TABLE authorized_table; --"}]},
    )
    assert res_drop["total_matched_rows"] == 0
    assert res_drop["rows"] == []

    # 3. contains 注入载荷同样安全参数化（包含 % 和引号均按字面量匹配）
    res_contains = execute_table_query(
        payload,
        {"filters": [{"column": "service_name", "op": "contains", "value": "' OR 1=1"}]},
    )
    assert res_contains["total_matched_rows"] == 1
    assert res_contains["rows"][0]["region"] == "华南"


def test_e2e_large_table_ingest_parquet_rustfs_and_duckdb_query(isolated_db: Path) -> None:
    """端到端验证 >=20 行表格入库 -> RustFS 存储真正 .parquet（PAR1）-> DuckDB 过滤/分组/聚合/排序/全量统计。"""
    _ = isolated_db
    tenant_id = "tenant-s10-duckdb"
    kb_id = "kb-s10-duckdb"

    regions = ("华东", "华北", "华南")
    md_lines = [
        "# 集群节点监控明细",
        "",
        "| node_id | region | latency | memory | cost |",
        "| --- | --- | --- | --- | --- |",
    ]
    for idx in range(1, 31):
        region = regions[(idx - 1) % len(regions)]
        md_lines.append(f"| node-{idx:03d} | {region} | {20.0 + idx * 1.5:.1f}ms | {16 + idx * 4}MB | ￥{500 + idx * 20:,.2f} |")
    markdown_content = "\n".join(md_lines) + "\n"

    async def _run() -> None:
        settings = _make_settings()
        storage = RustFSClient.from_settings(settings)
        try:
            async with db_session.AsyncSessionLocal() as db:
                submit_res = await submit_with_test_worker(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title="cluster_metrics.md",
                    content=markdown_content,
                    mime_type="text/markdown",
                    client_doc_id="cluster-metrics-30",
                    settings=settings,
                    storage_client=storage,
                )
                assert submit_res["http_status"] == 200

                tables = await list_structured_tables(db, tenant_id=tenant_id, kb_id=kb_id, doc_uid=submit_res["doc_uid"])
                assert len(tables) == 1
                meta = tables[0]
                table_uid = meta["table_uid"]
                object_key = meta["parquet_object_key"]
                assert object_key == f"{tenant_id}/{kb_id}/{submit_res['build_uid']}/{table_uid}.parquet"

                # 校验 RustFS 中落盘的是标准 Apache Parquet（PAR1），且 Polars/PyArrow 可直接读取
                raw_blob = await storage.get_object(storage.bucket_parquet, object_key)
                assert raw_blob[:4] == PARQUET_MAGIC
                assert raw_blob[-4:] == PARQUET_MAGIC
                pq_tbl = pq.read_table(io.BytesIO(raw_blob))
                assert pq_tbl.num_rows == 30
                assert pl.read_parquet(io.BytesIO(raw_blob)).height == 30

                # 1. 过滤 + 排序 + 截断 + 截断前全量 DuckDB summary_stats
                # latency = 20 + 1.5*idx; latency >= 50ms => idx = 20..30 (共 11 行)
                filtered = await query_structured_table(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    table_uid=table_uid,
                    query_spec={
                        "select": ["node_id", "region", "latency", "cost"],
                        "filters": [{"column": "latency", "op": "gte", "value": "50ms"}],
                        "order_by": "-latency",
                        "limit": 4,
                    },
                    storage_client=storage,
                    settings=settings,
                )
                assert filtered["total_matched_rows"] == 11
                assert filtered["returned_rows"] == 4
                assert filtered["truncated"] is True
                assert [r["latency"] for r in filtered["rows"]] == [65.0, 63.5, 62.0, 60.5]
                assert filtered["raw_rows"][0]["latency"] == "65.0ms"
                assert filtered["raw_rows"][0]["cost"] == "￥1,100.00"

                expected_latencies = [20.0 + i * 1.5 for i in range(20, 31)]
                lat_stats = filtered["summary_stats"]["columns"]["latency"]
                assert lat_stats["count"] == 11
                assert lat_stats["min"] == pytest.approx(min(expected_latencies))
                assert lat_stats["max"] == pytest.approx(max(expected_latencies))
                assert lat_stats["sum"] == pytest.approx(sum(expected_latencies))
                assert lat_stats["avg"] == pytest.approx(sum(expected_latencies) / 11)
                assert lat_stats["unit"] == "ms"

                # 2. group_by + 聚合 + 排序 + 全量 summary_stats
                grouped = await query_structured_table(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    table_uid=table_uid,
                    query_spec={
                        "filters": [{"column": "memory", "op": "gt", "value": "60MB"}],
                        "group_by": ["region"],
                        "aggregations": [
                            {"column": "*", "func": "count", "alias": "node_cnt"},
                            {"column": "cost", "func": "sum", "alias": "total_cost"},
                            {"column": "latency", "func": "avg", "alias": "avg_latency"},
                            {"column": "memory", "func": "max", "alias": "max_mem"},
                        ],
                        "order_by": [{"column": "total_cost", "direction": "desc"}],
                        "limit": 10,
                    },
                    storage_client=storage,
                    settings=settings,
                )
                # memory = 16 + 4*idx > 60 => idx >= 12..30 (共 19 行)
                assert grouped["returned_rows"] == 3
                assert grouped["total_matched_rows"] == 3
                assert grouped["truncated"] is False
                assert grouped["raw_rows"] is None
                assert sum(r["node_cnt"] for r in grouped["rows"]) == 19
                costs = [r["total_cost"] for r in grouped["rows"]]
                assert costs == sorted(costs, reverse=True)
                assert grouped["summary_stats"]["columns"]["memory"]["count"] == 19
        finally:
            await storage.close()

    asyncio.run(_run())
