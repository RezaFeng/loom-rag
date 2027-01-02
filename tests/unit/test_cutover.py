# -*- coding: utf-8 -*-
"""退役入口与写权限回归。只解析 Git 基线中的字面量，不导入旧代码。"""

import ast
import os
import re
import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.domain_contracts import RETIRED_IN_PR03_TABLES, RETIRED_IN_PR14_TABLES
from tests.ingest_support import create_ingest_app

ROOT = Path(__file__).resolve().parents[2]
ARCH_TEST = "tests/unit/test_architecture_constraints.py"
RETIRED = {
    "_dispatch_outbox_batch_job",
    "_reconcile_stale_job",
    "_forward_dispatch_ingest_task",
    "RawObjectWriteLeaseRegistry",
    "RawWriteLeaseToken",
    "raw_write_lease_registry",
    "_delete_storage_object_if_unreferenced",
    "dispatch_ingest_task",
    "reconcile_stale_documents_task",
    "mark_dispatch_ingest_outbox_delivered",
    "mark_dispatch_ingest_outbox_failed",
    "_execute_ingest_job",
    "schedule_local_ingest_job",
    "shutdown_local_ingest_tasks",
    "resume_pending_local_ingest_runs",
    "dispatch_registered_ingest_task",
    "ensure_task_dispatchers_registered",
    "register_ingest_task_dispatcher",
    "KbPendingLineageTombstone",
    "KbCanonicalTag",
    "KbAssertion",
    "KbDocChunk",
    "binding_service",
    "release_service",
    "fencing_service",
    "ingest_dispatcher",
    "IngestTaskDispatcher",
    "task_dispatch",
    "outbox_service",
    "_finalize_upsert_index_promotion",
    "table_service",
    "retrieval_service",
    "fenced_update_document",
    "lexicon_service",
    "ontology_service",
    "HybridChunkIndexStore",
    "chunk_index_store",
    "index_backend",
    "compute_local_dense_vector",
    "compute_sparse_vector",
    "chunk_record_from_orm",
    "build_dense_vector_sidecar_key",
    "pack_dense_vectors_payload",
    "unpack_dense_vectors_payload",
    "persist_build_dense_vectors",
    "_load_bounded_allowed_build_uids",
    "LocalHydrationCallback",
    "OpenSearchGateway",
    "opensearch_recall",
    "build_chunk_index_name",
    "build_chunk_index_body",
    "build_chunk_index_document",
    "build_ik_ext_dict",
    "legacy_subtokens",
    "legacy_phrase_pairs",
    "DEFAULT_OPENSEARCH_RETRIEVE_PIPELINE",
    "InMemoryOpenSearchGateway",
    "ExistingIndexGateway",
    "OpenSearchTestClient",
    "_DOC_TYPE_RULES",
    "_ORG_DOMAIN_RULES",
    "_AUDIENCE_RULES",
    "_LIFECYCLE_PHASE_RULES",
    "_TOPIC_DOMAIN_RULES",
    "_DEFAULT_DIMENSION_FALLBACKS",
    "classify_five_dimensions",
    "_KNOWN_PREFIXES",
    "_KNOWN_SERIES_PREFIXES",
    "_DOC_TYPE_CUES",
    "_extract_rule_tags",
    "AnchorRecallCallback",
    "evaluate_anchor_match",
    "score_anchor_candidates",
    "_recall_anchors_from_pg",
    "_anchor_recall_callback",
    "_handle_recall_anchor",
    "_MAX_REMOTE_RERANK_CANDIDATES",
    "_MAX_REMOTE_RERANK_DOC_CHARS",
    "HARD_RERANK_BUDGET_MS",
    "_extract_controlled_three_line_tables",
    "extract_table_grid_with_slanet",
    "reconstruct_native_digital_table_grid",
    "dify_retrieval",
    "execute_dify_retrieval",
    "_normalize_dify_scores",
    "_tag_value_matches",
    "_evaluate_dify_field_operator",
    "_matches_dify_metadata_condition",
    "DifyRetrievalSettingIn",
    "DifyRetrievalIn",
    "DifyRecordOut",
    "DifyRetrievalOut",
    "_ILLUMINATION_RETRY_CONF_THRESHOLD",
    "_ILLUMINATION_RETRY_MIN_EMPTY_CONF",
    "_should_accept_illumination_retry",
    "_find_vertical_gutter",
    "_sort_lines_reading_order",
    "_group_visual_bands",
    "_sort_visual_lines",
    "flatten_illumination_for_ocr",
    "_resolve_target_kb_ids",
    "surviving_host_uids",
    "_run_stub_ocr_engine",
    "deskew_image_bytes",
    "estimate_skew_angle",
}
WORKER_ENTRIES = {"execute_claimed_ingest_run", "execute_ingest_job", "run_ingest_task"}


def symbol(node: ast.AST) -> str | None:
    """识别定义、导入和限定访问的符号。"""
    if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef, ast.alias)):
        return node.name.rsplit(".", 1)[-1]
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    return None


def cutover_errors(path: str, tree: ast.Module, stage: int = 0) -> list[str]:
    """返回带定位的旧路径和断言违规。"""
    errors = []
    for node in ast.walk(tree):
        name = symbol(node)
        if isinstance(node, ast.alias) and node.asname in RETIRED:
            errors.append(f"{path}:{node.lineno} 禁止导入为旧名 {node.asname}")
        if stage >= 4 and path == "app/core/enums.py" and isinstance(node, ast.ClassDef):
            retired = {"DocumentLifecycleStatus": {"INGESTING"}, "IngestRunStatus": {"PENDING", "DEGRADED"}}
            errors.extend(
                f"{path}:{child.lineno} PR04 退役状态 {node.name}.{child.id}"
                for child in ast.walk(node)
                if isinstance(child, ast.Name) and child.id in retired.get(node.name, set())
            )
        if isinstance(node, ast.ImportFrom) and node.module and any(part in RETIRED for part in node.module.split(".")):
            errors.append(f"{path}:{node.lineno} 禁止从已退役模块导入 {node.module}")
        if name in RETIRED or (path.startswith("app/api/") and name in WORKER_ENTRIES):
            errors.append(f"{path}:{node.lineno} 非法执行入口 {name}")
        if path == "app/services/document_service.py" and name == "execute_claimed_ingest_run":
            errors.append(f"{path}:{node.lineno} PR08 已退役旧执行入口 {name}")
        if path.startswith("app/services/evidence/") and isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in {"insert", "update", "delete"}:
                errors.append(f"{path}:{node.lineno} PR08 只读证据域禁止调用 DML {node.func.id}()")
            if (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in {"add", "add_all", "delete", "merge", "commit", "flush"}
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in {"db", "session"}
            ):
                errors.append(f"{path}:{node.lineno} PR08 只读证据域禁止调用会话写入 {node.func.value.id}.{node.func.attr}()")
        if (path in {"app/main.py", "app/services/document_service.py"} or path.startswith("app/api/")) and name == "dispatch_ingest_task":
            errors.append(f"{path}:{node.lineno} PR05 受理与入口禁止直接同步调用 Broker 派发 {name}")
        if (
            path == "app/services/document_service.py"
            and isinstance(node, ast.AsyncFunctionDef)
            and name in {"submit_document", "reparse_document"}
            and any(symbol(child) in WORKER_ENTRIES for child in ast.walk(node))
        ):
            errors.append(f"{path}:{node.lineno} 受理用例直接执行 Worker")
        if path == "app/services/document_service.py" and isinstance(node, ast.Constant) and node.value in {50311, "50311"}:
            errors.append(f"{path}:{node.lineno} PR05 受理用例禁止残留 PR02 同步 Broker 失败分支 50311")
        if (
            path.startswith("app/")
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and (
                node.value
                in {
                    "api-inline",
                    "PYTEST_CURRENT_TEST",
                    "KB_REHEARSAL_BYPASS",
                    "BYPASS_FENCING",
                    "SKIP_AUTH_FOR_REHEARSAL",
                    "recall.anchor@1.0.0",
                    "recall.anchor",
                    "ExactAnchor",
                    "channel_deltas",
                    "/v1/dify/retrieval",
                }
                or "/dify/retrieval" in node.value
                or node.value.startswith("local-queued:")
                or "directories.json" in node.value
                or "credentials.json" in node.value
                or ".f32.bin" in node.value
                or "ik-ext-dict" in node.value
                or "opensearch-hybrid" in node.value
                or "lexicon_packages" in node.value
                or node.value.startswith("kb_lex_")
                or node.value.startswith("kb_chunks_")
            )
        ):
            errors.append(f"{path}:{node.lineno} 已退役的执行分支或演练旁路 {node.value}")
        if (
            path.startswith("app/")
            and path != "app/core/domain_contracts.py"
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value == "kb_doc_chunks"
        ):
            errors.append(f"{path}:{node.lineno} PR14 已退役 PostgreSQL 表名 kb_doc_chunks")
        if path.startswith("app/"):
            retired_param: str | None = None
            retired_names = {"allowed_build_uids", "allow_local_fallback", "fallback_to_local"}
            if name in retired_names:
                retired_param = name
            elif isinstance(node, (ast.arg, ast.keyword)) and node.arg in retired_names:
                retired_param = node.arg
            if retired_param is not None:
                errors.append(f"{path}:{node.lineno} PR14 已退役双轨/全库预拉取参数 {retired_param}")
        if (
            path == "app/services/health_service.py"
            and isinstance(node, ast.Call)
            and ((isinstance(node.func, ast.Attribute) and node.func.attr == "signature") or (isinstance(node.func, ast.Name) and node.func.id == "signature"))
        ):
            errors.append(f"{path}:{node.lineno} 禁止反射探测兼容垫片 inspect.signature")
        if (
            path == "app/services/health_service.py"
            and isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "hasattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and node.args[1].value == "ping"
        ):
            errors.append(f"{path}:{node.lineno} 禁止反射探测兼容垫片 hasattr(..., 'ping')")
        if (
            path == "app/tasks/ingest_tasks.py"
            and isinstance(node, ast.ImportFrom)
            and node.module
            and (node.module.startswith("app.models") or node.module == "sqlalchemy" or node.module.startswith("sqlalchemy."))
        ):
            errors.append(f"{path}:{node.lineno} PR06 薄任务入口禁止直接导入 ORM 模型或 SQLAlchemy ({node.module})")
        if path == "app/tasks/ingest_tasks.py" and isinstance(node, ast.Import):
            errors.extend(
                f"{path}:{node.lineno} PR06 薄任务入口禁止直接导入 ORM 模型或 SQLAlchemy ({alias.name})"
                for alias in node.names
                if alias.name.startswith("app.models") or alias.name == "sqlalchemy" or alias.name.startswith("sqlalchemy.")
            )
        if path in {"app/tasks/ingest_tasks.py", "app/tasks/pg_dispatcher.py"} and isinstance(node, ast.arg) and node.arg == "poison_threshold":
            errors.append(f"{path}:{node.lineno} PR06 禁止残留未使用参数 poison_threshold")
        if (
            path == "app/integrations/storage.py"
            and isinstance(node, ast.FunctionDef)
            and node.name in {"build_docpack_key", "build_parquet_key"}
            and "build_uid" not in {arg.arg for arg in node.args.args}
        ):
            errors.append(f"{path}:{node.lineno} PR06 存储键构造器 {node.name} 必须强制包含 build_uid 隔离参数")
        if path == "app/services/publication/delivery.py" and name in {"KbActivePointer", "KbDocument", "active_version", "active_build_uid"}:
            errors.append(f"{path}:{node.lineno} PR07 发件箱投递器严禁触碰生效指针或文档版本提升 ({name})")
        if (
            path.startswith("app/")
            and isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "values"
            and any(kw.arg in {"active_generation", "active_release_code"} for kw in node.keywords)
        ):
            chain_nodes: list[ast.AST] = []
            cursor: ast.AST = node.func.value
            updates_kb_binding = False
            has_revision_where = False
            while isinstance(cursor, ast.Call):
                chain_nodes.append(cursor)
                if (
                    isinstance(cursor.func, ast.Name)
                    and cursor.func.id == "update"
                    and cursor.args
                    and isinstance(cursor.args[0], ast.Name)
                    and cursor.args[0].id == "KbBinding"
                ):
                    updates_kb_binding = True
                    break
                if isinstance(cursor.func, ast.Attribute):
                    if cursor.func.attr == "where":
                        for sub in ast.walk(cursor):
                            if isinstance(sub, ast.Attribute) and sub.attr == "revision" and isinstance(sub.value, ast.Name) and sub.value.id == "KbBinding":
                                has_revision_where = True
                    cursor = cursor.func.value
                else:
                    break
            if updates_kb_binding and not has_revision_where:
                errors.append(f"{path}:{node.lineno} PR09 禁止无 revision CAS 条件直接更新 KbBinding.active_generation / active_release_code")
        if path.startswith("app/api/") and name == "KbTableMeta":
            errors.append(f"{path}:{node.lineno} PR10 API 路由严禁绕过 evidence.tables 直接查询 KbTableMeta")
        if (
            path == "app/services/evidence/tables.py"
            and isinstance(node, ast.AsyncFunctionDef)
            and node.name in {"list_structured_tables", "query_structured_table"}
            and "active_build_uid" not in {symbol(child) for child in ast.walk(node)}
        ):
            errors.append(f"{path}:{node.lineno} PR10 表查询入口 {node.name} 必须强制执行 active_build_uid 作用域校验")
        if path == "app/documents/table_store.py" and isinstance(node, ast.FunctionDef) and node.name == "create_locked_duckdb_sandbox":
            literals = {c.value for c in ast.walk(node) if isinstance(c, ast.Constant) and isinstance(c.value, str)}
            if not any("enable_external_access" in lit and "false" in lit.lower() for lit in literals):
                errors.append(f"{path}:{node.lineno} PR10 DuckDB 沙箱必须显式禁用 enable_external_access = false")
            if not any("lock_configuration" in lit and "true" in lit.lower() for lit in literals):
                errors.append(f"{path}:{node.lineno} PR10 DuckDB 沙箱必须显式锁定 lock_configuration = true")
        if (
            path == "app/services/document_service.py"
            and isinstance(node, ast.AsyncFunctionDef)
            and node.name == "submit_document"
            and not ({"precheck_upload", "precheck_upload_file"} & {symbol(child) for child in ast.walk(node)})
        ):
            errors.append(f"{path}:{node.lineno} PR10 文档受理入口 submit_document 严禁绕过格式预检")
        if path.startswith(("app/services/evidence/", "app/services/documents/", "app/services/vocabulary/")):
            if isinstance(node, ast.arg) and node.arg in {"doc_id", "table_id"}:
                errors.append(f"{path}:{node.lineno} PR12 领域服务禁止接收旧协议别名参数 {node.arg}")
            if isinstance(node, ast.Constant) and node.value in {"doc_id", "table_id"}:
                errors.append(f"{path}:{node.lineno} PR12 领域服务禁止解析旧协议别名键 {node.value!r}")
        if path in {"app/schemas/mcp.py", "app/services/mcp_service.py", "app/api/v1/routes/mcp.py"} and (
            name == "kb_list_docs" or (isinstance(node, ast.Constant) and node.value == "kb_list_docs")
        ):
            errors.append(f"{path}:{node.lineno} PR12 MCP 协议严禁重新引入已封禁工具 kb_list_docs")
        if path == "app/services/operations/service.py" and isinstance(node, ast.AsyncFunctionDef) and node.name == "update_qos_policy":
            pos_args = node.args.args
            defaults = node.args.defaults
            if not pos_args or pos_args[0].arg != "db":
                errors.append(f"{path}:{node.lineno} PR12 update_qos_policy 必须以数据库会话 db 为首参")
            elif len(defaults) >= len(pos_args):
                errors.append(f"{path}:{node.lineno} PR12 update_qos_policy 禁止保留 db=None 单进程策略写入分支")
        if isinstance(node, ast.Assert):
            for call in ast.walk(node.test):
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "get" and len(call.args) == 2:
                    field = call.args[0]
                    if isinstance(field, ast.Constant) and field.value in {"doc_version", "build_uid", "run_uid"}:
                        errors.append(f"{path}:{call.lineno} 必填标识 {field.value} 不能使用断言默认值")
    return errors


def cutover_stage() -> int:
    """从交付分支取得当前阶段。"""
    match = re.match(r"refactor/(\d{2})-", os.getenv("CUTOVER_BRANCH", ""))
    return int(match[1]) if match else 0


def private_forwarders(tree: ast.Module) -> dict[str, int]:
    """只检查模块顶层私有转发，排除框架注册和具有业务逻辑的函数。"""
    found = {}
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) or node.decorator_list or not node.name.startswith("_"):
            continue
        body = node.body[1:] if ast.get_docstring(node) is not None else node.body
        if len(body) != 1 or not isinstance(body[0], (ast.Return, ast.Expr)):
            continue
        value = body[0].value
        if isinstance(value, ast.Await):
            value = value.value
        if isinstance(value, ast.Call):
            found[node.name] = node.lineno
    return found


def find_test_only_forwarders(sources: dict[str, ast.Module]) -> list[str]:
    """只被测试调用的生产转发函数应由测试迁移到正式入口。"""
    callers: set[str] = set()
    test_callers: set[str] = set()
    candidates = []
    for path, tree in sources.items():
        if path.startswith("app/"):
            candidates.extend((name, path, line) for name, line in private_forwarders(tree).items())
        refs = test_callers if path.startswith("tests/") else callers
        for node in ast.walk(tree):
            if isinstance(node, (ast.Name, ast.Attribute)) and isinstance(node.ctx, ast.Load):
                refs.add(node.id if isinstance(node, ast.Name) else node.attr)
            elif isinstance(node, ast.alias):
                refs.add(node.name)
    only_tests = test_callers - callers
    return [f"{path}:{line} 仅测试引用的私有转发函数 {name}" for name, path, line in candidates if name in only_tests]


def test_forwarder_detection_respects_real_callers() -> None:
    """未知旧名也能发现，真实调用方与装饰器注册不误报。"""
    sources = {
        "app/jobs.py": ast.parse("async def _old_job(uid): return await dispatch(uid)"),
        "tests/test_jobs.py": ast.parse("from app.jobs import _old_job as job"),
    }
    assert find_test_only_forwarders(sources) == ["app/jobs.py:1 仅测试引用的私有转发函数 _old_job"]
    sources["app/other.py"] = ast.parse("jobs._old_job(uid)")
    assert not find_test_only_forwarders(sources)
    assert not private_forwarders(ast.parse("@celery.task\ndef _job(): return run()"))


def test_no_retired_paths() -> None:
    """扫描生产入口、脚本与测试调用方。"""
    errors = []
    stage = cutover_stage()
    sources = {}
    for folder in ("app", "tests", "scripts"):
        for path in (ROOT / folder).rglob("*.py"):
            label = path.relative_to(ROOT).as_posix()
            sources[label] = ast.parse(path.read_text(encoding="utf-8"), filename=label)
            errors.extend(cutover_errors(label, sources[label], stage))
    errors.extend(find_test_only_forwarders(sources))
    assert not errors, "\n".join(errors)


@pytest.mark.parametrize(
    ("path", "source"),
    [
        ("app/tasks/jobs.py", "async def _dispatch_outbox_batch_job(): pass"),
        ("tests/example.py", "from app.tasks.ingest_tasks import _reconcile_stale_job as run"),
        ("tests/example.py", "jobs._execute_ingest_job()"),
        ("app/tasks/jobs.py", "from worker import execute_ingest_job as _execute_ingest_job"),
        ("app/services/document_service.py", "async def submit_document(): await svc.execute_claimed_ingest_run()"),
        ("app/api/upload.py", "from app.tasks.ingest_tasks import execute_ingest_job as worker"),
        ("app/services/doc.py", 'worker = "api-inline"'),
        ("app/tasks/jobs.py", 'task_id = f"local-queued:{run_uid}"'),
        ("app/tasks/jobs.py", 'os.getenv("PYTEST_CURRENT_TEST")'),
        ("tests/example.py", 'assert citation.get("doc_version", 2) == 2'),
        ("app/services/health_service.py", "import inspect\nsig = inspect.signature(model_gateway.ping)"),
        ("app/services/health_service.py", 'if hasattr(model_gateway, "ping"): pass'),
        ("app/services/doc.py", "from app.models.ontology import KbAssertion"),
        ("app/services/doc.py", "from app.services.binding_service import switch_binding_cas"),
        ("app/services/doc.py", "from app.services.fencing_service import claim_document_execution"),
        ("app/services/catalog/service.py", 'key = "console/t1/kb1/directories.json"'),
        ("app/services/access/service.py", 'key = "console/t1/credentials.json"'),
        ("app/main.py", "from app.tasks.ingest_tasks import dispatch_ingest_task"),
        ("app/main.py", "app.state.ingest_dispatcher = None"),
        ("app/services/document_service.py", 'err = "50311"'),
        ("app/tasks/ingest_tasks.py", "from app.models.document import KbIngestRun"),
        ("app/tasks/ingest_tasks.py", "from sqlalchemy import update"),
        ("app/tasks/ingest_tasks.py", "import sqlalchemy"),
        ("app/tasks/pg_dispatcher.py", "def run(poison_threshold: int = 4): pass"),
        ("app/integrations/storage.py", "def build_docpack_key(sha256, doc_uid, doc_version): pass"),
        ("app/tasks/ingest_tasks.py", "from app.services.outbox_service import dispatch_single_outbox_event"),
        ("app/services/publication/delivery.py", "async def _finalize_upsert_index_promotion(): pass"),
        ("app/services/publication/delivery.py", "from app.models.document import KbActivePointer"),
        ("app/services/publication/delivery.py", "doc.active_version = 2"),
        ("app/services/document_service.py", "async def execute_claimed_ingest_run(): pass"),
        ("app/services/evidence/reader.py", "await db.commit()"),
        ("app/services/evidence/search.py", "await db.execute(update(KbDocument))"),
        ("app/api/v1/routes/tables.py", "from app.services.table_service import list_structured_tables"),
        ("app/api/v1/routes/retrieve.py", "from app.services.retrieval_service import execute_retrieval"),
        ("app/services/releases/service.py", "update(KbBinding).where(KbBinding.kb_id == kb_id).values(active_generation=2)"),
        ("app/services/releases/evolution.py", "update(KbBinding).values(active_release_code='rel-2', active_generation=2)"),
        ("app/api/v1/routes/tables.py", "from app.models.taxonomy import KbTableMeta"),
        ("app/services/evidence/tables.py", "async def query_structured_table(session, table_uid): return await session.get(KbTableMeta, table_uid)"),
        ("app/documents/table_store.py", "def create_locked_duckdb_sandbox(arrow_table): return duckdb.connect(':memory:')"),
        ("app/services/document_service.py", "async def submit_document(db, raw_bytes): return await db.commit()"),
        ("app/api/v1/routes/lexicon.py", "from app.services.lexicon_service import load_kb_synonyms"),
        ("app/api/v1/routes/ontology.py", "from app.services.ontology_service import create_concept"),
        ("app/services/evidence/reader.py", "async def get_document_detail(db, doc_uid=None, doc_id=None): pass"),
        ("app/services/evidence/tables.py", 'table_uid = query_spec.get("table_id")'),
        ("app/schemas/mcp.py", 'TOOLS = [{"name": "kb_list_docs"}]'),
        ("app/services/evidence/search.py", "from app.models.document import KbDocChunk"),
        ("app/services/evidence/search.py", "from app.retrieval.index_backend import HybridChunkIndexStore"),
        ("app/services/publication/indexer.py", "def resolve_chunk_dense_vectors(chunks, allow_local_fallback=True): pass"),
        ("app/services/evidence/search.py", "async def search(allowed_build_uids=None): pass"),
        ("app/services/publication/cleanup.py", 'sidecar = f"embeddings/{build_uid}.f32.bin"'),
        ("app/services/evidence/reader.py", 'table = "kb_doc_chunks"'),
        ("app/services/mcp_service.py", 'if tool_name == "kb_list_docs": pass'),
        ("app/services/operations/service.py", "async def update_qos_policy(db=None, *, day_bulk_quota=1): pass"),
        ("app/services/ingestion/transitions.py", 'if os.getenv("KB_REHEARSAL_BYPASS"): pass'),
        ("app/services/publication/transitions.py", 'mode = "BYPASS_FENCING"'),
        ("app/services/publication/indexer.py", "from app.integrations.opensearch import OpenSearchGateway"),
        ("app/api/v1/routes/lexicon.py", 'route = "/v1/lexicon/ik-ext-dict"'),
        ("app/services/vocabulary/lexicon.py", "async def build_ik_ext_dict(): pass"),
        ("app/retrieval/query_ops.py", "def legacy_subtokens(q): return []"),
        ("app/pipelines/templates.py", 'profile = "opensearch-hybrid"'),
        ("app/services/publication/targets.py", 'idx = "kb_lex_demo"'),
        ("app/documents/tagging.py", "_DOC_TYPE_RULES = (('操作手册', ('操作手册',)),)"),
        ("app/documents/tagging.py", "_ORG_DOMAIN_RULES = (('信息安全', ('安全',)),)"),
        ("app/documents/tagging.py", "_AUDIENCE_RULES = (('运维工程师', ('运维',)),)"),
        ("app/documents/tagging.py", "_LIFECYCLE_PHASE_RULES = (('运行维护', ('运维',)),)"),
        ("app/documents/tagging.py", "_TOPIC_DOMAIN_RULES = (('身份认证与访问控制', ('MFA',)),)"),
        ("app/documents/tagging.py", "_DEFAULT_DIMENSION_FALLBACKS = {'org_domain': '通用业务'}"),
        ("app/documents/tagging.py", "def classify_five_dimensions(text): return {}"),
        ("app/retrieval/query_ops.py", "_KNOWN_PREFIXES = ('GB/T', 'DL/T')"),
        ("app/retrieval/query_ops.py", "_KNOWN_SERIES_PREFIXES = ('GB/T', 'ISO')"),
        ("app/retrieval/query_ops.py", "_DOC_TYPE_CUES = {'安全规程': ('安规',)}"),
        ("app/documents/chunker.py", "def _extract_rule_tags(text): return []"),
        ("app/documents/decoders.py", "def _extract_controlled_three_line_tables(plumber_page): return []"),
        ("app/services/vocabulary/packages.py", 'pkg = Path("examples/lexicon_packages/power_grid_om.yaml")'),
        ("app/api/v1/routes/dify.py", "async def dify_retrieval(): pass"),
        ("app/api/v1/routes/dify.py", 'route = "/v1/dify/retrieval"'),
        ("app/api/v1/routes/dify.py", 'route = "/dify/retrieval"'),
        ("app/schemas/retrieval.py", "class DifyRetrievalSettingIn: pass"),
        ("app/schemas/retrieval.py", "class DifyRetrievalIn: pass"),
        ("app/schemas/retrieval.py", "class DifyRecordOut: pass"),
        ("app/schemas/retrieval.py", "class DifyRetrievalOut: pass"),
        ("app/services/evidence/search.py", "async def execute_dify_retrieval(): return []"),
        ("app/services/evidence/search.py", "def _normalize_dify_scores(scores): return scores"),
        ("app/services/evidence/search.py", "def _tag_value_matches(tags, target): return False"),
        ("app/services/evidence/search.py", "def _evaluate_dify_field_operator(val, op, exp): return False"),
        ("app/services/evidence/search.py", "def _matches_dify_metadata_condition(fields, cond): return True"),
        ("app/integrations/model_gateway.py", "HARD_RERANK_BUDGET_MS = 450"),
        ("app/integrations/__init__.py", "from app.integrations.model_gateway import HARD_RERANK_BUDGET_MS"),
        ("app/retrieval/rerank_multihop.py", "_MAX_REMOTE_RERANK_DOC_CHARS = 1200"),
        ("app/integrations/local_ocr.py", "_ILLUMINATION_RETRY_CONF_THRESHOLD = 0.72"),
        ("app/integrations/local_ocr.py", "_ILLUMINATION_RETRY_MIN_EMPTY_CONF = 0.55"),
        ("app/integrations/local_ocr.py", "def _should_accept_illumination_retry(a, b, c, d): return False"),
        ("app/integrations/local_ocr.py", "def _find_vertical_gutter(lines): return None"),
        ("app/integrations/local_ocr.py", "def _sort_lines_reading_order(lines): return lines"),
        ("app/integrations/local_ocr.py", "def _group_visual_bands(lines): return []"),
        ("app/integrations/local_ocr.py", "def _sort_visual_lines(lines): return lines"),
        ("app/utils/image_ops.py", "def flatten_illumination_for_ocr(image_bytes): return image_bytes"),
        ("app/services/mcp_service.py", "def _resolve_target_kb_ids(requested_kb_ids): return []"),
        ("app/services/mcp_service.py", "surviving_host_uids: set[str] = set()"),
        ("app/integrations/local_ocr.py", "def _run_stub_ocr_engine(engine, image_bytes): return []"),
        ("app/integrations/local_ocr.py", "def deskew_image_bytes(image_bytes): return image_bytes, 0.0"),
        ("app/integrations/local_ocr.py", "def estimate_skew_angle(image): return 0.0"),
    ],
)
def test_reintroduced_paths_are_detected(path: str, source: str) -> None:
    """确认每类已知反例可被拦截。"""
    assert cutover_errors(path, ast.parse(source))


def legacy_entries(source: str) -> set[tuple[str, str, object]]:
    """按清单、文件、权限拆开，保留受控列和退出编号。"""
    entries: set[tuple[str, str, object]] = set()
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
        elif isinstance(node, ast.AnnAssign):
            target = node.target
        else:
            continue
        if not isinstance(target, ast.Name):
            continue
        name = target.id
        if not name.startswith("LEGACY_PRE_REFACTOR_") and name != "SESSION_INFRA_ALLOWLIST":
            continue
        value = node.value
        assert value is not None
        for call in ast.walk(value):
            if isinstance(call, ast.Call):
                assert isinstance(call.func, ast.Name)
                assert call.func.id == "frozenset"
                assert len(call.args) == 1
        if isinstance(value, ast.Call):
            entries.update((name, path, None) for path in ast.literal_eval(value.args[0]))
            continue
        assert isinstance(value, ast.Dict)
        for key, permissions in zip(value.keys, value.values, strict=True):
            path = ast.literal_eval(key)
            items = ast.literal_eval(permissions.args[0]) if isinstance(permissions, ast.Call) else [ast.literal_eval(permissions)]
            entries.update((name, path, item) for item in items)
    return entries


def git(*args: str) -> str:
    """仅执行固定 Git 子命令，基线作为单个参数传入。"""
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()  # noqa: S603, S607


def test_legacy_permissions_only_shrink() -> None:
    """比较目标分支写入权限并核对退出批次。"""
    current = legacy_entries((ROOT / ARCH_TEST).read_text(encoding="utf-8"))
    base = os.getenv("CUTOVER_BASE")
    if base:
        previous = legacy_entries(git("show", f"{base}:{ARCH_TEST}"))
        if not previous and current:
            history = git("log", "--reverse", "--format=%H", "-SLEGACY_PRE_REFACTOR_WRITE_ALLOWLIST", f"{base}..HEAD", "--", ARCH_TEST)
            assert history, "找不到首次登记的写入权限基线"
            previous = legacy_entries(git("show", f"{history.splitlines()[0]}:{ARCH_TEST}"))
        assert current <= previous, f"历史权限新增或退出时间被修改: {current - previous}"

    stage = cutover_stage()
    check_deadlines(current, stage)
    non_infra = {entry for entry in current if entry[0] != "SESSION_INFRA_ALLOWLIST"}
    assert non_infra == set(), f"PR11 完成后全部 LEGACY_PRE_REFACTOR_* 例外必须清零，当前残留: {sorted(non_infra)}"


def check_deadlines(entries: set[tuple[str, str, object]], stage: int) -> None:
    """表级退出优先于更晚的文件级退出，附属权限随文件一起清理。"""
    exits = {path: item for name, path, item in entries if name.endswith(("EXIT_PR", "SESSION_COMMIT_ALLOWLIST"))}
    for name, path, item in entries:
        if name == "SESSION_INFRA_ALLOWLIST":
            continue
        deadline = exits.get(path)
        assert isinstance(deadline, str), f"{path} 缺少退出编号"
        assert re.fullmatch(r"PR\d{2}", deadline), f"{path} 缺少退出编号"
        assert int(deadline[2:]) > stage, f"{path} 写入例外应在 {deadline} 退出"
        table = item[0] if isinstance(item, tuple) else item
        if isinstance(table, str) and table in RETIRED_IN_PR03_TABLES:
            assert stage < 3, f"{path} 的 {table} 例外应在 PR03 退出"
        if isinstance(table, str) and table in RETIRED_IN_PR14_TABLES:
            assert stage < 14, f"{path} 的 {table} 例外应在 PR14 退出"


def test_table_and_state_deadlines() -> None:
    """文件尚未到期时，也要拦截已退役表与状态。"""
    entries = {("LEGACY_PRE_REFACTOR_EXIT_PR", "svc", "PR11"), ("LEGACY_PRE_REFACTOR_PROTECTED_COLUMN_ALLOWLIST", "svc", ("kb_assertions", "review_status"))}
    check_deadlines(entries, 2)
    with pytest.raises(AssertionError, match="PR03"):
        check_deadlines(entries, 3)
    with pytest.raises(AssertionError, match="PR11"):
        check_deadlines({("LEGACY_PRE_REFACTOR_EXIT_PR", "svc", "PR11")}, 11)
    source = 'class IngestRunStatus:\n    PENDING = "PENDING"'
    assert not cutover_errors("app/core/enums.py", ast.parse(source), 3)
    assert cutover_errors("app/core/enums.py", ast.parse(source), 4)


def test_legacy_diff_detects_added_column_and_postponed_exit() -> None:
    """新增列与延期均产生可检测的差异。"""
    baseline = 'LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST: dict = {"svc": frozenset({("doc", "status")})}'
    changed = baseline.replace('"status")', '"status"), ("doc", "version")')
    assert legacy_entries(changed) - legacy_entries(baseline) == {("LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST", "svc", ("doc", "version"))}
    deadline = 'LEGACY_PRE_REFACTOR_EXIT_PR: dict = {"svc": "PR04"}'
    assert legacy_entries(deadline.replace("PR04", "PR05")) - legacy_entries(deadline)


def test_retired_dify_endpoint_returns_404_and_absent_from_openapi(isolated_db: Path) -> None:
    """PR34-AC01: 已退役的 POST /v1/dify/retrieval 返回 404 且 OpenAPI 零 Dify 条目，同时 REST 与 MCP 正常。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", DOCS_ENABLE=True, KB_OFFLINE_STRICT=True))
    with TestClient(app) as client:
        openapi_resp = client.get("/openapi.json")
        assert openapi_resp.status_code == 200
        schema = openapi_resp.json()
        paths = schema.get("paths", {})
        assert "/v1/dify/retrieval" not in paths
        assert not any("dify" in path.lower() for path in paths)
        assert not any("dify" in name.lower() for name in schema.get("components", {}).get("schemas", {}))
        assert not any("dify" in str(tag).lower() for tag in schema.get("tags", []))
        for ops in paths.values():
            for op in ops.values():
                if isinstance(op, dict):
                    assert not any("dify" in str(tag).lower() for tag in op.get("tags", []))

        retired_resp = client.post(
            "/v1/dify/retrieval",
            headers={"X-Tenant-ID": "tenant-pr34", "X-KB-ID": "kb-pr34", "X-Authorized-KB-IDs": "kb-pr34"},
            json={"knowledge_id": "kb-pr34", "query": "test"},
        )
        assert retired_resp.status_code == 404

        rest_resp = client.post(
            "/v1/retrieve",
            headers={"X-Tenant-ID": "tenant-pr34", "X-KB-ID": "kb-pr34", "X-Authorized-KB-IDs": "kb-pr34"},
            json={"query": "test", "top_k": 3},
        )
        assert rest_resp.status_code == 200

        mcp_resp = client.post(
            "/mcp",
            headers={"X-Tenant-ID": "tenant-pr34", "X-KB-ID": "kb-pr34", "X-Authorized-KB-IDs": "kb-pr34"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        assert mcp_resp.status_code == 200
        assert "tools" in mcp_resp.json().get("result", {})
