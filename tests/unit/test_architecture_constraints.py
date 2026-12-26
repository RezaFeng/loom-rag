# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 22:35:00
# @Author  : yangyuexiong
# @File    : test_architecture_constraints.py
"""ArchUnit 风格架构约束守卫测试：校验分层白名单、无环依赖图、延迟导入注释、边界隔离与通用域卫生。"""

import ast
import re
import tomllib
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import importlinter.cli as importlinter_cli
import pytest

import app.models
from app.core.domain_contracts import (
    ALL_TABLE_OWNERSHIP,
    CANONICAL_DOMAIN_NAMES,
    CURRENT_TABLE_OWNERSHIP,
    DOMAIN_SPECS,
)
from app.models.base import CustomBaseModel

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = REPO_ROOT / "app"
API_ROOT = APP_ROOT / "api"
COMPOSITION_ROOTS = frozenset(
    {
        "app.main",
        "app.core.lifespan",
    },
)

PACKAGE_ALLOWLIST: dict[str, frozenset[str]] = {
    "utils": frozenset(),
    "core": frozenset(
        {
            "core",
            "utils",
        },
    ),
    "models": frozenset(
        {
            "core",
            "utils",
        },
    ),
    "db": frozenset(
        {
            "core",
            "models",
            "utils",
        },
    ),
    "schemas": frozenset(
        {
            "core",
            "utils",
        },
    ),
    "integrations": frozenset(
        {
            "core",
            "utils",
        },
    ),
    "pipelines": frozenset(
        {
            "core",
            "utils",
        },
    ),
    "profiles": frozenset(
        {
            "core",
            "pipelines",
            "utils",
        },
    ),
    "documents": frozenset(
        {
            "core",
            "pipelines",
            "profiles",
            "utils",
        },
    ),
    "retrieval": frozenset(
        {
            "core",
            "integrations",
            "pipelines",
            "utils",
        },
    ),
    "ontology": frozenset(
        {
            "core",
            "pipelines",
            "profiles",
            "utils",
        },
    ),
    "components": frozenset(
        {
            "core",
            "documents",
            "integrations",
            "ontology",
            "pipelines",
            "profiles",
            "retrieval",
            "utils",
        },
    ),
    "services": frozenset(
        {
            "components",
            "core",
            "db",
            "documents",
            "integrations",
            "models",
            "ontology",
            "pipelines",
            "profiles",
            "retrieval",
            "schemas",
            "utils",
        },
    ),
    "api.v1": frozenset(
        {
            "api",
            "core",
            "schemas",
            "services",
        },
    ),
    "api": frozenset(
        {
            "api",
            "core",
            "db",
            "schemas",
            "services",
        },
    ),
    "tasks": frozenset(
        {
            "core",
            "db",
            "integrations",
            "models",
            "retrieval",
            "services",
            "utils",
        },
    ),
    "static": frozenset(),
}

NON_API_PACKAGES: tuple[str, ...] = (
    "services",
    "models",
    "schemas",
    "db",
    "integrations",
    "components",
    "pipelines",
    "documents",
    "retrieval",
    "ontology",
    "profiles",
    "tasks",
    "utils",
)

FORBIDDEN_ROUTE_METHODS = frozenset(
    {
        "commit",
        "rollback",
        "flush",
        "refresh",
        "execute",
        "scalar",
        "scalars",
    },
)
FORBIDDEN_SQLALCHEMY_SYMBOLS = frozenset(
    {
        "select",
        "update",
        "delete",
        "insert",
        "text",
    },
)
DOMAIN_SCOPED_ROOT_PACKAGES: tuple[str, ...] = (
    "services",
    "models",
    "schemas",
)
STRICT_PEER_ISOLATED_DOMAIN_PACKAGES: frozenset[str] = frozenset(
    {
        "models",
        "schemas",
    },
)
PROTECTED_ENTITY_COLUMN_OWNERS: dict[tuple[str, str], frozenset[str]] = {
    ("kb_documents", "lifecycle_status"): frozenset({"documents"}),
    ("kb_documents", "superseded_by_doc_uid"): frozenset({"documents"}),
    ("kb_documents", "effective_date"): frozenset({"documents"}),
    ("kb_documents", "latest_version"): frozenset({"documents"}),
    ("kb_documents", "active_version"): frozenset(
        {
            "documents",
            "publication",
        },
    ),
    ("kb_documents", "active_build_uid"): frozenset({"publication"}),
    ("kb_documents", "docpack_object_key"): frozenset({"publication"}),
    ("kb_documents", "ingest_status"): frozenset({"ingestion"}),
    ("kb_documents", "processing_epoch"): frozenset({"ingestion"}),
    ("kb_documents", "heartbeat_time"): frozenset({"ingestion"}),
    ("kb_documents", "crash_count"): frozenset({"ingestion"}),
    ("kb_ingest_runs", "run_status"): frozenset({"ingestion"}),
    ("kb_ingest_runs", "run_epoch"): frozenset({"ingestion"}),
    ("kb_ingest_runs", "current_stage"): frozenset({"ingestion"}),
    ("kb_ingest_runs", "checkpoint_json"): frozenset({"ingestion"}),
    ("kb_ingest_runs", "error_code"): frozenset({"ingestion"}),
    ("kb_ingest_runs", "error_detail"): frozenset({"ingestion"}),
    ("kb_doc_builds", "build_status"): frozenset({"publication"}),
    ("kb_doc_builds", "manifest_json"): frozenset({"publication"}),
    ("kb_doc_builds", "docpack_object_key"): frozenset({"publication"}),
    ("kb_releases", "release_status"): frozenset({"releases"}),
    ("kb_releases", "release_version"): frozenset({"releases"}),
    ("kb_bindings", "revision"): frozenset({"releases"}),
    ("kb_bindings", "active_release_code"): frozenset({"releases"}),
    ("kb_bindings", "active_generation"): frozenset({"releases"}),
    ("kb_bindings", "previous_release_code"): frozenset({"releases"}),
    ("kb_catalogs", "revision"): frozenset({"catalog"}),
    ("kb_directories", "revision"): frozenset({"catalog"}),
    ("kb_outbox_events", "done_mask"): frozenset({"publication"}),
    ("kb_outbox_events", "target_mask"): frozenset({"publication"}),
    ("kb_outbox_events", "locked_until"): frozenset({"publication"}),
    ("kb_outbox_events", "retry_count"): frozenset({"publication"}),
    ("kb_concepts", "review_status"): frozenset({"vocabulary"}),
    ("kb_assertions", "review_status"): frozenset({"vocabulary"}),
    ("kb_assertions", "system_to"): frozenset({"vocabulary"}),
    ("kb_ontology_processes", "review_status"): frozenset({"vocabulary"}),
    ("kb_ontology_rules", "review_status"): frozenset({"vocabulary"}),
    ("kb_doc_references", "ref_status"): frozenset({"documents"}),
}
PROTECTED_COLUMN_NAMES: frozenset[str] = frozenset(col for _, col in PROTECTED_ENTITY_COLUMN_OWNERS)
PROTECTED_COLUMN_OWNER_SETS: dict[str, set[frozenset[str]]] = defaultdict(set)
for _entity_table, _entity_col in PROTECTED_ENTITY_COLUMN_OWNERS:
    PROTECTED_COLUMN_OWNER_SETS[_entity_col].add(PROTECTED_ENTITY_COLUMN_OWNERS[(_entity_table, _entity_col)])

PLANNED_ORM_MODEL_TO_TABLE: dict[str, str] = {
    "KbActivePointer": "kb_active_pointers",
    "KbAuditLog": "kb_audit_logs",
    "KbCatalog": "kb_catalogs",
    "KbCredential": "kb_credentials",
    "KbDirectory": "kb_directories",
    "KbDocVersion": "kb_doc_versions",
    "KbIngestSubmission": "kb_ingest_submissions",
    "KbOntologyAudit": "kb_ontology_audits",
    "KbOntologyGoldenCase": "kb_ontology_golden_cases",
    "KbOntologyLink": "kb_ontology_links",
    "KbOntologyModule": "kb_ontology_modules",
    "KbOntologyProcess": "kb_ontology_processes",
    "KbOntologyRule": "kb_ontology_rules",
    "KbQosPolicy": "kb_qos_policies",
}
ORM_MODEL_TO_TABLE: dict[str, str] = {
    **PLANNED_ORM_MODEL_TO_TABLE,
    **{model_name: str(getattr(app.models, model_name).__tablename__) for model_name in app.models.__all__},
}
ORM_ALL_COLUMN_NAMES: frozenset[str] = (
    frozenset(col.name for table in CustomBaseModel.metadata.tables.values() for col in table.columns) | PROTECTED_COLUMN_NAMES
)
SESSION_MUTATION_METHODS: frozenset[str] = frozenset(
    {
        "add",
        "add_all",
        "delete",
        "merge",
        "commit",
        "flush",
    },
)
DML_CALL_NAMES: frozenset[str] = frozenset(
    {
        "insert",
        "update",
        "delete",
    },
)
# PR03–PR08 拆解完成前冻结的存量扁平文件写表上限清单：严禁新增未登记写表或扩大跨表范围。
LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST: dict[str, frozenset[str]] = {
    "app/services/binding_service.py": frozenset(
        {
            "kb_bindings",
            "kb_releases",
        },
    ),
    "app/services/document_service.py": frozenset(
        {
            "kb_canonical_tags",
            "kb_doc_builds",
            "kb_doc_chunks",
            "kb_doc_references",
            "kb_doc_trees",
            "kb_documents",
            "kb_ingest_runs",
            "kb_pending_lineage_tombstones",
        },
    ),
    "app/services/fencing_service.py": frozenset({"kb_documents"}),
    "app/services/lexicon_service.py": frozenset({"kb_canonical_tags"}),
    "app/services/ontology_service.py": frozenset(
        {
            "kb_assertions",
            "kb_concepts",
            "kb_entities",
        },
    ),
    "app/services/outbox_service.py": frozenset({"kb_outbox_events"}),
    "app/services/table_service.py": frozenset({"kb_tables_meta"}),
    "app/tasks/ingest_tasks.py": frozenset({"kb_ingest_runs"}),
}
# 每项存量写表例外的计划退出节点（PR03–PR11），防止临时豁免永久滞留。
LEGACY_PRE_REFACTOR_EXIT_PR: dict[str, str] = {
    "app/services/binding_service.py": "PR03",
    "app/services/document_service.py": "PR08",
    "app/services/fencing_service.py": "PR04",
    "app/services/lexicon_service.py": "PR11",
    "app/services/ontology_service.py": "PR11",
    "app/services/outbox_service.py": "PR07",
    "app/services/table_service.py": "PR08",
    "app/tasks/ingest_tasks.py": "PR06",
}
# 存量外层编排服务仅允许保留事务提交（零直接写表），随 PR03 拆解同步退出。
LEGACY_PRE_REFACTOR_SESSION_COMMIT_ALLOWLIST: dict[str, str] = {
    "app/services/release_service.py": "PR03",
}
# 存量扁平文件中通过实例属性跨表修改的过渡上限（随 PR06/PR07 拆解同步退出）。
LEGACY_PRE_REFACTOR_ATTR_TABLE_ALLOWLIST: dict[str, frozenset[str]] = {
    "app/services/outbox_service.py": frozenset({"kb_documents"}),
    "app/tasks/ingest_tasks.py": frozenset({"kb_documents"}),
}
# 存量扁平文件中不透明 .values(**payload) 过渡上限（新增领域服务与其余文件一律零容忍）。
LEGACY_PRE_REFACTOR_OPAQUE_VALUES_ALLOWLIST: frozenset[str] = frozenset(
    {
        "app/services/document_service.py",
        "app/services/ontology_service.py",
    },
)
SESSION_INFRA_ALLOWLIST: frozenset[str] = frozenset(
    {
        "app/db/session.py",
        "app/api/deps.py",
    },
)
RAW_SQL_DML_PATTERN = re.compile(
    r"\b(INSERT\s+INTO|UPDATE\s+(?:ONLY\s+)?[\w.\"`\[\]]+(?:\s+(?:AS\s+)?\w+)?\s+SET|DELETE\s+FROM|TRUNCATE\s+|MERGE\s+INTO|REPLACE\s+INTO)\b",
    re.IGNORECASE,
)
# 存量扁平文件精确受控列修改上限：(table_name, column_name)，防止在已放行表上私自扩展写入受控状态列。
LEGACY_PRE_REFACTOR_PROTECTED_COLUMN_ALLOWLIST: dict[str, frozenset[tuple[str, str]]] = {
    "app/services/binding_service.py": frozenset(
        {
            ("kb_bindings", "active_generation"),
            ("kb_bindings", "active_release_code"),
            ("kb_bindings", "previous_release_code"),
            ("kb_bindings", "revision"),
        },
    ),
    "app/services/document_service.py": frozenset(
        {
            ("kb_doc_builds", "docpack_object_key"),
            ("kb_doc_builds", "manifest_json"),
            ("kb_doc_references", "ref_status"),
            ("kb_documents", "active_build_uid"),
            ("kb_documents", "active_version"),
            ("kb_documents", "docpack_object_key"),
            ("kb_documents", "effective_date"),
            ("kb_documents", "heartbeat_time"),
            ("kb_documents", "ingest_status"),
            ("kb_documents", "latest_version"),
            ("kb_documents", "lifecycle_status"),
            ("kb_documents", "superseded_by_doc_uid"),
            ("kb_ingest_runs", "checkpoint_json"),
            ("kb_ingest_runs", "current_stage"),
            ("kb_ingest_runs", "error_code"),
            ("kb_ingest_runs", "error_detail"),
            ("kb_ingest_runs", "run_epoch"),
            ("kb_ingest_runs", "run_status"),
        },
    ),
    "app/services/fencing_service.py": frozenset(
        {
            ("kb_documents", "crash_count"),
            ("kb_documents", "heartbeat_time"),
            ("kb_documents", "ingest_status"),
            ("kb_documents", "processing_epoch"),
        },
    ),
    "app/services/ontology_service.py": frozenset(
        {
            ("kb_assertions", "review_status"),
            ("kb_assertions", "system_to"),
            ("kb_concepts", "review_status"),
        },
    ),
    "app/services/outbox_service.py": frozenset(
        {
            ("kb_documents", "active_build_uid"),
            ("kb_documents", "active_version"),
            ("kb_documents", "docpack_object_key"),
            ("kb_documents", "lifecycle_status"),
            ("kb_documents", "superseded_by_doc_uid"),
            ("kb_outbox_events", "done_mask"),
            ("kb_outbox_events", "locked_until"),
            ("kb_outbox_events", "retry_count"),
        },
    ),
    "app/tasks/ingest_tasks.py": frozenset(
        {
            ("kb_documents", "heartbeat_time"),
            ("kb_documents", "ingest_status"),
            ("kb_ingest_runs", "current_stage"),
            ("kb_ingest_runs", "run_status"),
        },
    ),
}
CHINESE_CHAR_PATTERN = re.compile(r"[\u4e00-\u9fff]")
LAZY_IMPORT_MARKER = "# 延迟导入："
UTF8_HEADER_LINE = "# -*- coding: utf-8 -*-"
BINARY_FILE_SUFFIXES = frozenset(
    {
        ".pyc",
        ".pyo",
        ".pyd",
        ".so",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".tif",
        ".tiff",
        ".pdf",
        ".docx",
        ".doc",
        ".xlsx",
        ".xls",
        ".xlsb",
        ".ppt",
        ".pptx",
        ".zip",
        ".db",
        ".sqlite",
        ".sqlite3",
    },
)

# 通过 Unicode 码点动态拼接通用知识库平台禁用的行业耦合词，避免测试文件本身触发源码扫描误报。
_FORBIDDEN_DOMAIN_CODEPOINTS: tuple[tuple[int, ...], ...] = (
    (0x7535, 0x529B),
    (0x7535, 0x7F51),
    (0x53D8, 0x7535),
    (0x4E3B, 0x53D8),
    (0x6CB9, 0x6D78),
    (0x6CB9, 0x8272, 0x8C31),
    (0x5B9A, 0x503C, 0x5355),
    (0x5B89, 0x89C4),
    (0x70, 0x6F, 0x77, 0x65, 0x72, 0x2E, 0x70, 0x79),
    (0x6B, 0x62, 0x2D, 0x70, 0x6F, 0x77, 0x65, 0x72),
    (0x44, 0x4C, 0x2F, 0x54),
)


@dataclass(frozen=True, slots=True)
class ImportRecord:
    """单条 AST 导入语句解析结果。"""

    lineno: int
    is_top_level: bool
    module: str
    imported_names: tuple[str, ...]
    candidate_targets: tuple[str, ...]


def _path_to_module(file_path: Path, repo_root: Path = REPO_ROOT) -> str:
    """将仓库内 Python 文件路径转换为点分模块名。"""
    relative_parts = list(file_path.relative_to(repo_root).with_suffix("").parts)
    if relative_parts and relative_parts[-1] == "__init__":
        relative_parts = relative_parts[:-1]
    return ".".join(relative_parts)


def _iter_app_python_files(app_root: Path = APP_ROOT) -> list[Path]:
    """按稳定顺序遍历 app 目录下全部 Python 源文件。"""
    return sorted(path for path in app_root.rglob("*.py") if "__pycache__" not in path.parts)


def _resolve_relative_module(current_module: str, node_module: str | None, level: int) -> str:
    """将相对导入解析为绝对模块路径。"""
    if level == 0:
        return node_module or ""
    parts = current_module.split(".")
    base_parts = parts[: max(len(parts) - level, 0)]
    if node_module:
        base_parts.extend(node_module.split("."))
    return ".".join(base_parts)


def _collect_dynamic_import_aliases(tree: ast.AST) -> tuple[set[str], set[str]]:
    """收集 importlib 模块别名与 import_module 函数别名。"""
    importlib_aliases: set[str] = {"importlib"}
    import_module_aliases: set[str] = {"import_module"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "importlib":
                    importlib_aliases.add(alias.asname or "importlib")
        elif isinstance(node, ast.ImportFrom) and node.module == "importlib":
            for alias in node.names:
                if alias.name == "import_module":
                    import_module_aliases.add(alias.asname or "import_module")
    return importlib_aliases, import_module_aliases


def _extract_dynamic_import_call(
    node: ast.Call,
    importlib_aliases: set[str],
    import_module_aliases: set[str],
) -> tuple[str | None, bool]:
    """识别 importlib.import_module / __import__ 调用，返回 (常量模块名或 None, 是否动态导入调用)。"""
    is_dynamic_call = (isinstance(node.func, ast.Name) and (node.func.id in import_module_aliases or node.func.id == "__import__")) or (
        isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and (
            (node.func.value.id in importlib_aliases and node.func.attr == "import_module")
            or (node.func.value.id == "builtins" and node.func.attr == "__import__")
        )
    )

    if not is_dynamic_call:
        return None, False

    target_arg: ast.AST | None = node.args[0] if node.args else None
    if target_arg is None:
        for kw in node.keywords:
            if kw.arg == "name":
                target_arg = kw.value
                break

    if isinstance(target_arg, ast.Constant) and isinstance(target_arg.value, str):
        return target_arg.value, True
    return None, True


def _parse_module_imports(source: str, current_module: str, filename: str = "<memory>") -> tuple[list[ImportRecord], list[int]]:
    """单次 AST 解析源码中全部顶层、嵌套延迟导入、常量动态导入，以及非字面量动态导入行号。"""
    tree = ast.parse(source, filename=filename)
    top_level_nodes = set(tree.body)
    importlib_aliases, import_module_aliases = _collect_dynamic_import_aliases(tree)
    records: list[ImportRecord] = []
    non_constant_dyn_lines: list[int] = []

    for node in ast.walk(tree):
        is_top_level = node in top_level_nodes
        if isinstance(node, ast.Import):
            records.extend(
                ImportRecord(
                    lineno=node.lineno,
                    is_top_level=is_top_level,
                    module=alias.name,
                    imported_names=(),
                    candidate_targets=(alias.name,),
                )
                for alias in node.names
            )
        elif isinstance(node, ast.ImportFrom):
            resolved_module = _resolve_relative_module(current_module, node.module, node.level)
            names = tuple(alias.name for alias in node.names)
            candidates: list[str] = []
            if resolved_module:
                candidates.append(resolved_module)
                candidates.extend(f"{resolved_module}.{name}" for name in names if name != "*")
            records.append(
                ImportRecord(
                    lineno=node.lineno,
                    is_top_level=is_top_level,
                    module=resolved_module,
                    imported_names=names,
                    candidate_targets=tuple(candidates),
                ),
            )
        elif isinstance(node, ast.Call):
            dyn_mod, is_dyn = _extract_dynamic_import_call(node, importlib_aliases, import_module_aliases)
            if is_dyn:
                if dyn_mod:
                    records.append(
                        ImportRecord(
                            lineno=node.lineno,
                            is_top_level=False,
                            module=dyn_mod,
                            imported_names=(),
                            candidate_targets=(dyn_mod,),
                        ),
                    )
                else:
                    non_constant_dyn_lines.append(node.lineno)

    return records, non_constant_dyn_lines


def _extract_imports(source: str, current_module: str, filename: str = "<memory>") -> list[ImportRecord]:
    """解析源码中全部顶层、嵌套延迟导入及常量 importlib.import_module/__import__ 导入记录。"""
    records, _ = _parse_module_imports(source=source, current_module=current_module, filename=filename)
    return records


def _extract_app_subpackages(record: ImportRecord) -> set[str]:
    """从导入记录中提取所引用的 app 一级子包名集合。"""
    subpackages: set[str] = set()
    if record.module == "app":
        for name in record.imported_names:
            if name != "*":
                subpackages.add(name)
        return subpackages

    if record.module.startswith("app."):
        parts = record.module.split(".")
        if len(parts) >= 2:
            subpackages.add(parts[1])
    return subpackages


def _references_lifespan(record: ImportRecord) -> bool:
    """判断导入记录是否引用了组合根 app.core.lifespan。"""
    return any(target == "app.core.lifespan" or target.startswith("app.core.lifespan.") for target in record.candidate_targets)


def _allowlist_key_for_module(module_name: str) -> tuple[str | None, str | None]:
    """返回模块对应的白名单规则键与所属一级子包名。"""
    if module_name == "app":
        return None, None
    parts = module_name.split(".")
    if len(parts) < 2 or parts[0] != "app":
        return None, None
    top_pkg = parts[1]
    if module_name == "app.api.v1" or module_name.startswith("app.api.v1."):
        return "api.v1", top_pkg
    return top_pkg, top_pkg


def check_module_package_allowlist(module_name: str, source: str, filename: str = "<memory>") -> list[str]:
    """校验单个模块的全部顶层及延迟导入是否符合包依赖白名单与组合根隔离约束。"""
    violations: list[str] = []
    records, non_constant_dyn_lines = _parse_module_imports(source=source, current_module=module_name, filename=filename)

    if module_name not in COMPOSITION_ROOTS:
        violations.extend(f"{module_name}:{record.lineno} 禁止导入组合根 app.core.lifespan" for record in records if _references_lifespan(record))

    if module_name in COMPOSITION_ROOTS:
        return violations

    violations.extend(f"{module_name}:{lineno} 禁止使用非字面量动态导入 importlib.import_module/__import__ 绕过依赖白名单" for lineno in non_constant_dyn_lines)

    allowlist_key, source_top_pkg = _allowlist_key_for_module(module_name)
    if allowlist_key is None:
        violations.extend(f"{module_name}:{record.lineno} 根模块不应直接导入子包 ({record.module})" for record in records if _extract_app_subpackages(record))
        return violations

    allowed_packages = PACKAGE_ALLOWLIST.get(allowlist_key)
    if allowed_packages is None:
        violations.append(f"{module_name} 所属子包 {allowlist_key!r} 未登记在 PACKAGE_ALLOWLIST 中")
        return violations

    for record in records:
        for target_pkg in sorted(_extract_app_subpackages(record)):
            if target_pkg == source_top_pkg:
                continue
            if target_pkg not in allowed_packages:
                scope = "顶层" if record.is_top_level else "延迟"
                violations.append(f"{module_name}:{record.lineno} ({scope}导入) 禁止依赖 app.{target_pkg} (允许: {sorted(allowed_packages)})")

    return violations


def build_import_graphs(module_sources: Mapping[str, str]) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """根据模块源码映射构建模块级有向依赖图（含隐式父包 __init__.py 边）与包级有向依赖图。"""
    known_modules = set(module_sources.keys())
    module_graph: dict[str, set[str]] = defaultdict(set)
    package_graph: dict[str, set[str]] = defaultdict(set)

    for module_name, source in sorted(module_sources.items()):
        module_graph.setdefault(module_name, set())
        records = _extract_imports(source=source, current_module=module_name, filename=module_name)
        _, source_pkg = _allowlist_key_for_module(module_name)

        for record in records:
            resolved_targets: set[str] = set()
            if record.imported_names:
                for name in record.imported_names:
                    candidate = f"{record.module}.{name}" if record.module else name
                    if candidate in known_modules:
                        resolved_targets.add(candidate)
                    elif record.module in known_modules:
                        resolved_targets.add(record.module)
            elif record.module in known_modules:
                resolved_targets.add(record.module)

            # 导入子模块 `from app.x.y import z` 在 Python 运行时会隐式执行外部父包 `app.x.__init__`。
            implicit_parents: set[str] = set()
            for target_module in resolved_targets:
                parts = target_module.split(".")
                for depth in range(1, len(parts)):
                    ancestor = ".".join(parts[:depth])
                    if ancestor in known_modules and ancestor != module_name and not module_name.startswith(f"{ancestor}."):
                        implicit_parents.add(ancestor)
            resolved_targets.update(implicit_parents)

            for target_module in resolved_targets:
                if target_module != module_name:
                    module_graph[module_name].add(target_module)
                    module_graph.setdefault(target_module, set())

                if module_name in COMPOSITION_ROOTS or target_module in COMPOSITION_ROOTS:
                    continue
                _, target_pkg = _allowlist_key_for_module(target_module)
                if source_pkg and target_pkg and source_pkg != target_pkg:
                    package_graph[source_pkg].add(target_pkg)
                    package_graph.setdefault(target_pkg, set())

    return dict(module_graph), dict(package_graph)


def find_directed_cycles(graph: Mapping[str, set[str]]) -> list[list[str]]:
    """基于 Tarjan 强连通分量算法检测有向图中的全部环（含自环）。"""
    index_counter = 0
    stack: list[str] = []
    on_stack: set[str] = set()
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    cycles: list[list[str]] = []

    all_nodes = set(graph.keys())
    for targets in graph.values():
        all_nodes.update(targets)

    def strongconnect(node: str) -> None:
        nonlocal index_counter
        indices[node] = index_counter
        lowlink[node] = index_counter
        index_counter += 1
        stack.append(node)
        on_stack.add(node)

        for neighbor in sorted(graph.get(node, set())):
            if neighbor not in indices:
                strongconnect(neighbor)
                lowlink[node] = min(lowlink[node], lowlink[neighbor])
            elif neighbor in on_stack:
                lowlink[node] = min(lowlink[node], indices[neighbor])

        if lowlink[node] == indices[node]:
            component: list[str] = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break
            if len(component) > 1 or node in graph.get(node, set()):
                cycles.append(sorted(component))

    for node in sorted(all_nodes):
        if node not in indices:
            strongconnect(node)

    return cycles


def find_undocumented_lazy_imports(file_label: str, source: str) -> list[str]:
    """检测缺少 `# 延迟导入：` 说明注释的非顶层 app 导入语句。"""
    lines = source.splitlines()
    tree = ast.parse(source, filename=file_label)
    top_level_nodes = set(tree.body)
    violations: list[str] = []

    for node in ast.walk(tree):
        if node in top_level_nodes or not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue

        is_app_import = False
        if isinstance(node, ast.Import):
            is_app_import = any(alias.name == "app" or alias.name.startswith("app.") for alias in node.names)
        else:
            module = node.module or ""
            is_app_import = node.level > 0 or module == "app" or module.startswith("app.")

        if not is_app_import:
            continue

        preceding_lines = lines[max(0, node.lineno - 3) : node.lineno - 1]
        if not any(LAZY_IMPORT_MARKER in line for line in preceding_lines):
            violations.append(f"{file_label}:{node.lineno} 非顶层 app 导入缺少 `{LAZY_IMPORT_MARKER}` 注释说明")

    return violations


def find_api_persistence_violations(file_label: str, source: str) -> list[str]:
    """检测 app/api 路由层源码中的直接事务调用、ORM 查询调用或非法持久层导入（含动态导入）。"""
    tree = ast.parse(source, filename=file_label)
    importlib_aliases, import_module_aliases = _collect_dynamic_import_aliases(tree)
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Attribute) and node.func.attr in FORBIDDEN_ROUTE_METHODS:
                violations.append(f"{file_label}:{node.lineno} 路由层禁止直接调用 .{node.func.attr}()")
            dyn_mod, is_dyn = _extract_dynamic_import_call(node, importlib_aliases, import_module_aliases)
            if is_dyn:
                if dyn_mod is None:
                    violations.append(f"{file_label}:{node.lineno} 路由层禁止使用非字面量动态导入")
                elif dyn_mod in {"app.models", "sqlalchemy"} or dyn_mod.startswith(("app.models.", "sqlalchemy.")):
                    violations.append(f"{file_label}:{node.lineno} 路由层禁止动态导入 {dyn_mod}")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "app.models" or alias.name.startswith("app.models."):
                    violations.append(f"{file_label}:{node.lineno} 路由层禁止导入 {alias.name}")
                elif alias.name == "sqlalchemy" or alias.name == "sqlalchemy.sql":
                    violations.append(f"{file_label}:{node.lineno} 路由层禁止导入 {alias.name} 查询构造器")
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if module == "app.models" or module.startswith("app.models."):
                violations.append(f"{file_label}:{node.lineno} 路由层禁止从 {module} 导入 ORM 模型")
            elif module == "app" and any(alias.name == "models" for alias in node.names):
                violations.append(f"{file_label}:{node.lineno} 路由层禁止导入 app.models")
            elif module == "sqlalchemy" or module.startswith("sqlalchemy."):
                violations.extend(
                    f"{file_label}:{node.lineno} 路由层禁止导入 sqlalchemy.{alias.name}"
                    for alias in node.names
                    if alias.name == "*" or alias.name in FORBIDDEN_SQLALCHEMY_SYMBOLS
                )

    return violations


def find_non_api_framework_violations(file_label: str, source: str) -> list[str]:
    """检测非 API 层源码中是否非法导入 fastapi 或 starlette.requests。"""
    tree = ast.parse(source, filename=file_label)
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            violations.extend(
                f"{file_label}:{node.lineno} 非 API 层禁止导入 {alias.name}"
                for alias in node.names
                if alias.name in {"fastapi", "starlette.requests"} or alias.name.startswith(("fastapi.", "starlette.requests."))
            )
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            is_forbidden_from = (
                module in {"fastapi", "starlette.requests"}
                or module.startswith(("fastapi.", "starlette.requests."))
                or (module == "starlette" and any(alias.name == "requests" for alias in node.names))
            )
            if is_forbidden_from:
                violations.append(f"{file_label}:{node.lineno} 非 API 层禁止导入 {module}")

    return violations


def find_code_hygiene_violations(file_label: str, source: str) -> list[str]:
    """检测业务源码的 UTF-8 文件头、ast.Assert 语句与 print() 调用违规。"""
    lines = source.splitlines()
    violations: list[str] = []

    if not lines or lines[0] != UTF8_HEADER_LINE:
        violations.append(f"{file_label}:1 缺少标准编码头 `{UTF8_HEADER_LINE}`")

    tree = ast.parse(source, filename=file_label)
    for node in ast.walk(tree):
        if isinstance(node, ast.Assert):
            violations.append(f"{file_label}:{node.lineno} 生产代码禁止使用 assert 语句")
        elif isinstance(node, ast.Call):
            is_builtin_print = isinstance(node.func, ast.Name) and node.func.id == "print"
            is_qualified_print = (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "builtins"
                and node.func.attr == "print"
            )
            if is_builtin_print or is_qualified_print:
                violations.append(f"{file_label}:{node.lineno} 生产代码禁止使用 print() 调试输出")

    return violations


def build_forbidden_domain_pattern() -> re.Pattern[str]:
    """动态组装通用知识库平台禁用的行业特定词汇匹配正则。"""
    keywords = ["".join(chr(code) for code in codepoints) for codepoints in _FORBIDDEN_DOMAIN_CODEPOINTS]
    return re.compile("|".join(re.escape(keyword) for keyword in keywords))


def find_forbidden_domain_terms(file_label: str, content: str, pattern: re.Pattern[str]) -> list[str]:
    """扫描单段文本中是否包含任何行业特定耦合词。"""
    hits: list[str] = []
    for lineno, line in enumerate(content.splitlines(), start=1):
        match = pattern.search(line)
        if match is not None:
            hits.append(f"{file_label}:{lineno} 命中禁用行业词 {match.group(0)!r}")
    return hits


def _extract_domain_package_parts(module_name: str) -> tuple[str, str] | None:
    """若模块位于 app.(services|models|schemas).<domain> 子包下，返回 (root_pkg, domain_name)；扁平存量文件不误判为子包。"""
    parts = module_name.split(".")
    if len(parts) >= 4 and parts[0] == "app" and parts[1] in DOMAIN_SCOPED_ROOT_PACKAGES:
        return (parts[1], parts[2])
    if len(parts) == 3 and parts[0] == "app" and parts[1] in DOMAIN_SCOPED_ROOT_PACKAGES and parts[2] in CANONICAL_DOMAIN_NAMES:
        return (parts[1], parts[2])
    return None


def _is_private_identifier(name: str) -> bool:
    """判断标识符是否为单下划线私有符号（排除 __dunder__）。"""
    return name.startswith("_") and not (name.startswith("__") and name.endswith("__"))


def _resolve_dotted_attr_chain(node: ast.AST) -> list[str] | None:
    """将连续属性访问链解析为标识符列表，非纯属性链返回 None。"""
    parts: list[str] = []
    cur: ast.AST | None = node
    while isinstance(cur, ast.Attribute):
        parts.append(cur.attr)
        cur = cur.value
    if isinstance(cur, ast.Name):
        parts.append(cur.id)
        parts.reverse()
        return parts
    return None


def _extract_target_domain_from_module(target_module: str) -> tuple[str, str] | None:
    """从绝对模块路径提取所属 (root_pkg, canonical_domain)。"""
    parts = target_module.split(".")
    if len(parts) >= 3 and parts[0] == "app" and parts[1] in DOMAIN_SCOPED_ROOT_PACKAGES and parts[2] in CANONICAL_DOMAIN_NAMES:
        return (parts[1], parts[2])
    return None


def find_cross_domain_private_access_violations(module_name: str, source: str) -> list[str]:
    """扫描任意 app 模块，拦截跨业务域导入私有子模块/私有符号以及经模块别名访问他域私有属性（含 getattr）。"""
    violations: list[str] = []
    owner_info = _extract_domain_package_parts(module_name)
    source_domain = owner_info[1] if owner_info is not None and owner_info[1] in CANONICAL_DOMAIN_NAMES else None

    tree = ast.parse(source, filename=module_name)
    importlib_aliases, import_module_aliases = _collect_dynamic_import_aliases(tree)
    # alias_name -> (root_pkg, target_domain, full_module)
    foreign_domain_aliases: dict[str, tuple[str, str, str]] = {}
    seen_hits: set[tuple[int, str]] = set()

    def _record_alias(alias_name: str, target_module: str) -> None:
        info = _extract_target_domain_from_module(target_module)
        if info is not None and info[1] != source_domain:
            foreign_domain_aliases[alias_name] = (info[0], info[1], target_module)

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                info = _extract_target_domain_from_module(alias.name)
                if info is not None and info[1] != source_domain:
                    target_parts = alias.name.split(".")
                    if any(_is_private_identifier(seg) for seg in target_parts[3:]):
                        hit_key = (node.lineno, alias.name)
                        if hit_key not in seen_hits:
                            seen_hits.add(hit_key)
                            violations.append(f"{module_name}:{node.lineno} 禁止跨业务域导入他域私有模块 ({alias.name})")
                    if alias.asname:
                        _record_alias(alias.asname, alias.name)
        elif isinstance(node, ast.ImportFrom):
            resolved_module = _resolve_relative_module(module_name, node.module, node.level)
            for alias in node.names:
                orig_name = alias.name
                bound_name = alias.asname or orig_name
                candidate = f"{resolved_module}.{orig_name}" if resolved_module and orig_name != "*" else resolved_module
                info = _extract_target_domain_from_module(candidate)
                if info is None or info[1] == source_domain:
                    continue
                target_parts = candidate.split(".")
                if _is_private_identifier(orig_name) or any(_is_private_identifier(seg) for seg in target_parts[3:]):
                    hit_key = (node.lineno, candidate)
                    if hit_key not in seen_hits:
                        seen_hits.add(hit_key)
                        violations.append(f"{module_name}:{node.lineno} 禁止跨业务域导入兄弟服务私有模块或私有符号 ({candidate})")
                else:
                    _record_alias(bound_name, candidate)
        elif isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            dyn_mod, is_dyn = _extract_dynamic_import_call(node.value, importlib_aliases, import_module_aliases)
            if is_dyn and dyn_mod:
                info = _extract_target_domain_from_module(dyn_mod)
                if info is not None and info[1] != source_domain:
                    target_parts = dyn_mod.split(".")
                    if any(_is_private_identifier(seg) for seg in target_parts[3:]):
                        hit_key = (node.lineno, dyn_mod)
                        if hit_key not in seen_hits:
                            seen_hits.add(hit_key)
                            violations.append(f"{module_name}:{node.lineno} 禁止跨业务域动态导入他域私有模块 ({dyn_mod})")
                    for target in node.targets:
                        if isinstance(target, ast.Name):
                            _record_alias(target.id, dyn_mod)

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and _is_private_identifier(node.attr):
            chain = _resolve_dotted_attr_chain(node.value)
            if not chain:
                continue
            if chain[0] in foreign_domain_aliases:
                _, target_domain, full_mod = foreign_domain_aliases[chain[0]]
                hit_key = (node.lineno, f"{full_mod}.{node.attr}")
                if hit_key not in seen_hits:
                    seen_hits.add(hit_key)
                    violations.append(
                        f"{module_name}:{node.lineno} 禁止经模块别名 {chain[0]} 访问他域 {target_domain} 的私有符号 .{node.attr}",
                    )
            elif len(chain) >= 3 and chain[0] == "app" and chain[1] in DOMAIN_SCOPED_ROOT_PACKAGES and chain[2] in CANONICAL_DOMAIN_NAMES:
                target_domain = chain[2]
                if target_domain != source_domain:
                    hit_key = (node.lineno, f"{'.'.join(chain)}.{node.attr}")
                    if hit_key not in seen_hits:
                        seen_hits.add(hit_key)
                        violations.append(
                            f"{module_name}:{node.lineno} 禁止跨业务域访问他域 {target_domain} 的私有符号 {'.'.join(chain)}.{node.attr}",
                        )
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "getattr" and len(node.args) >= 2:
            chain = _resolve_dotted_attr_chain(node.args[0])
            if chain and chain[0] in foreign_domain_aliases:
                _, target_domain, full_mod = foreign_domain_aliases[chain[0]]
                attr_arg = node.args[1]
                if isinstance(attr_arg, ast.Constant) and isinstance(attr_arg.value, str):
                    if _is_private_identifier(attr_arg.value):
                        violations.append(
                            f"{module_name}:{node.lineno} 禁止经 getattr({chain[0]}, {attr_arg.value!r}) 访问他域 {target_domain} 私有符号",
                        )
                else:
                    violations.append(
                        f"{module_name}:{node.lineno} 禁止对他域模块别名 {chain[0]} ({full_mod}) 使用动态 getattr",
                    )

    return violations


def find_domain_subpackage_violations(module_name: str, source: str) -> list[str]:
    """校验领域子包命名合规性以及同层领域包隔离与私有符号边界约束。"""
    violations: list[str] = []
    owner_info = _extract_domain_package_parts(module_name)
    if owner_info is None:
        return violations

    root_pkg, source_domain = owner_info
    if source_domain not in CANONICAL_DOMAIN_NAMES:
        violations.append(f"{module_name} 所属领域子包 {source_domain!r} 不在九大规范业务域 {sorted(CANONICAL_DOMAIN_NAMES)} 中")
        return violations

    records = _extract_imports(source=source, current_module=module_name, filename=module_name)
    seen_hits: set[tuple[int, str, str]] = set()
    for record in records:
        targets_to_check: list[str] = []
        if record.module:
            targets_to_check.append(record.module)
        for candidate in record.candidate_targets:
            if candidate not in targets_to_check:
                targets_to_check.append(candidate)

        for target in targets_to_check:
            target_parts = target.split(".")
            if len(target_parts) < 3 or target_parts[0] != "app" or target_parts[1] != root_pkg:
                continue
            target_domain = target_parts[2]
            if target_domain == source_domain or target_domain not in CANONICAL_DOMAIN_NAMES:
                continue

            if root_pkg in STRICT_PEER_ISOLATED_DOMAIN_PACKAGES:
                hit_key = (record.lineno, "peer", target_domain)
                if hit_key not in seen_hits:
                    seen_hits.add(hit_key)
                    violations.append(
                        f"{module_name}:{record.lineno} 禁止 app.{root_pkg}.{source_domain} 跨领域导入兄弟包 app.{root_pkg}.{target_domain}",
                    )

    violations.extend(find_cross_domain_private_access_violations(module_name=module_name, source=source))
    return violations


@dataclass(frozen=True, slots=True)
class OrmWriteAuditResult:
    """单文件 AST 静态 ORM 写入与受控列修改审计结果。"""

    written_tables: frozenset[str]
    attr_mutated_tables: frozenset[str]
    dml_column_writes: frozenset[tuple[str, str]]
    typed_attr_writes: frozenset[tuple[str, str]]
    untyped_protected_attr_writes: frozenset[str]
    session_mutations: tuple[str, ...]
    readonly_orm_attr_writes: tuple[str, ...]
    raw_sql_dml_calls: tuple[str, ...]
    opaque_values_calls: tuple[str, ...]
    dynamic_setattr_calls: tuple[str, ...]


def _collect_import_aliases(
    tree: ast.AST,
    model_to_table: Mapping[str, str],
) -> tuple[dict[str, str], set[str], set[str], set[str]]:
    """收集文件内 ORM 模型本地别名、模型模块别名、SQLAlchemy DML 函数别名与 text() 别名。"""
    local_model_aliases: dict[str, str] = dict(model_to_table)
    model_module_aliases: set[str] = {"models"}
    dml_func_aliases: set[str] = set(DML_CALL_NAMES)
    text_func_aliases: set[str] = {"text"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                bound_name = alias.asname or alias.name.split(".")[0]
                if alias.name == "app.models" or alias.name.startswith("app.models."):
                    model_module_aliases.add(bound_name)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            for alias in node.names:
                orig_name = alias.name
                bound_name = alias.asname or orig_name
                if orig_name in model_to_table:
                    local_model_aliases[bound_name] = model_to_table[orig_name]
                if (module == "app" and orig_name == "models") or (module == "app.models" and orig_name not in model_to_table and orig_name != "*"):
                    model_module_aliases.add(bound_name)
                if module == "sqlalchemy" or module.startswith("sqlalchemy."):
                    if orig_name in DML_CALL_NAMES:
                        dml_func_aliases.add(bound_name)
                    if orig_name == "text":
                        text_func_aliases.add(bound_name)

    return local_model_aliases, model_module_aliases, dml_func_aliases, text_func_aliases


def _collect_table_ref_aliases(
    tree: ast.AST,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
) -> dict[str, str]:
    """收集如 `tbl = KbDocument.__table__` 或 `doc_cls = KbDocument` 的局部表引用变量。"""
    merged = dict(local_model_aliases)
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            resolved = _resolve_model_table_expr(node.value, merged, model_module_aliases, model_to_table)
            if resolved is not None:
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        merged[target.id] = resolved
    return merged


def _resolve_model_table_expr(
    node: ast.AST | None,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
) -> str | None:
    """将 AST 表达式解析为对应的 ORM 表名（支持别名、模块限定、.__table__ 与 .__table__.c）。"""
    if node is None:
        return None
    if isinstance(node, ast.Name):
        return local_model_aliases.get(node.id)
    if isinstance(node, ast.Attribute):
        if node.attr in {"__table__", "c"}:
            return _resolve_model_table_expr(node.value, local_model_aliases, model_module_aliases, model_to_table)
        if node.attr in model_to_table:
            if isinstance(node.value, ast.Name) and node.value.id in model_module_aliases:
                return model_to_table[node.attr]
            if isinstance(node.value, ast.Attribute) and (node.value.attr == "models" or _is_models_attr_chain(node.value)):
                return model_to_table[node.attr]
    return None


def _is_models_attr_chain(node: ast.AST) -> bool:
    """判断属性链是否指向 app.models 或其子模块。"""
    parts: list[str] = []
    cur: ast.AST | None = node
    while isinstance(cur, ast.Attribute):
        parts.append(cur.attr)
        cur = cur.value
    if isinstance(cur, ast.Name):
        parts.append(cur.id)
    dotted = ".".join(reversed(parts))
    return dotted == "app.models" or dotted.startswith("app.models.")


def _extract_table_from_annotation(
    annotation: ast.AST | None,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
) -> str | None:
    """从类型注解（含 Optional / Union / Sequence 等包装）中提取 ORM 表名。"""
    if annotation is None:
        return None
    direct = _resolve_model_table_expr(annotation, local_model_aliases, model_module_aliases, model_to_table)
    if direct is not None:
        return direct
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        return local_model_aliases.get(annotation.value)
    if isinstance(annotation, ast.BinOp) and isinstance(annotation.op, ast.BitOr):
        return _extract_table_from_annotation(annotation.left, local_model_aliases, model_module_aliases, model_to_table) or _extract_table_from_annotation(
            annotation.right, local_model_aliases, model_module_aliases, model_to_table
        )
    if isinstance(annotation, ast.Subscript):
        return _extract_table_from_annotation(annotation.slice, local_model_aliases, model_module_aliases, model_to_table)
    if isinstance(annotation, ast.Tuple):
        for elt in annotation.elts:
            resolved = _extract_table_from_annotation(elt, local_model_aliases, model_module_aliases, model_to_table)
            if resolved is not None:
                return resolved
    return None


def _extract_table_from_rhs(
    value: ast.AST | None,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
) -> str | None:
    """从赋值右侧表达式（Model(...) 或 select(Model) 包装调用）推断变量所属 ORM 表名。"""
    if value is None:
        return None
    if isinstance(value, ast.Await):
        return _extract_table_from_rhs(value.value, local_model_aliases, model_module_aliases, model_to_table)
    if isinstance(value, ast.Call):
        direct_ctor = _resolve_model_table_expr(value.func, local_model_aliases, model_module_aliases, model_to_table)
        if direct_ctor is not None:
            return direct_ctor
        if isinstance(value.func, ast.Name) and value.func.id == "select" and value.args:
            return _resolve_model_table_expr(value.args[0], local_model_aliases, model_module_aliases, model_to_table)
        if isinstance(value.func, ast.Attribute) and value.func.attr == "select" and value.args:
            return _resolve_model_table_expr(value.args[0], local_model_aliases, model_module_aliases, model_to_table)
        for arg in value.args:
            nested = _extract_table_from_rhs(arg, local_model_aliases, model_module_aliases, model_to_table)
            if nested is not None:
                return nested
        if isinstance(value.func, ast.Attribute):
            return _extract_table_from_rhs(value.func.value, local_model_aliases, model_module_aliases, model_to_table)
    return None


def _is_dml_call(node: ast.Call, dml_func_aliases: set[str]) -> bool:
    """判断调用节点是否为 SQLAlchemy insert/update/delete 构造调用。"""
    if isinstance(node.func, ast.Name) and node.func.id in dml_func_aliases:
        return True
    return isinstance(node.func, ast.Attribute) and node.func.attr in DML_CALL_NAMES


def _extract_root_dml_table(
    expr: ast.AST,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
    dml_func_aliases: set[str],
) -> str | None:
    """沿链式 SQLAlchemy 构造表达式向下追踪根 insert/update/delete(Model) 或 Model.__table__.update() 目标表。"""
    cur: ast.AST | None = expr
    while isinstance(cur, ast.Call):
        if _is_dml_call(cur, dml_func_aliases):
            if cur.args:
                resolved = _resolve_model_table_expr(cur.args[0], local_model_aliases, model_module_aliases, model_to_table)
                if resolved is not None:
                    return resolved
            if isinstance(cur.func, ast.Attribute) and cur.func.attr in DML_CALL_NAMES:
                receiver_table = _resolve_model_table_expr(cur.func.value, local_model_aliases, model_module_aliases, model_to_table)
                if receiver_table is not None:
                    return receiver_table
        if isinstance(cur.func, ast.Attribute):
            cur = cur.func.value
        else:
            break
    return None


def _analyze_values_call(
    call_node: ast.Call,
    root_table: str,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
) -> tuple[set[tuple[str, str]], set[str], bool]:
    """解析 SQLAlchemy .values(...)：返回 (精确(表, 列)写入集合, 跨表引用的额外表集合, 是否存在不透明字典/解包传参)。"""
    column_writes: set[tuple[str, str]] = set()
    extra_tables: set[str] = set()
    is_opaque = False

    for kw in call_node.keywords:
        if kw.arg is None:
            is_opaque = True
        else:
            column_writes.add((root_table, kw.arg))

    for arg in call_node.args:
        if isinstance(arg, ast.Dict):
            for key in arg.keys:
                if key is None:
                    is_opaque = True
                elif isinstance(key, ast.Constant) and isinstance(key.value, str):
                    column_writes.add((root_table, key.value))
                elif isinstance(key, ast.Attribute):
                    key_table = _resolve_model_table_expr(key.value, local_model_aliases, model_module_aliases, model_to_table)
                    if key_table is not None:
                        column_writes.add((key_table, key.attr))
                        if key_table != root_table:
                            extra_tables.add(key_table)
                    else:
                        column_writes.add((root_table, key.attr))
                else:
                    is_opaque = True
        else:
            is_opaque = True

    return column_writes, extra_tables, is_opaque


def _collect_var_table_bindings(
    tree: ast.AST,
    local_model_aliases: Mapping[str, str],
    model_module_aliases: set[str],
    model_to_table: Mapping[str, str],
) -> dict[str, set[str]]:
    """从函数参数注解、带注解赋值与构造/查询赋值中收集变量名到 ORM 表名的候选映射。"""
    var_tables: dict[str, set[str]] = defaultdict(set)

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            all_args = [
                *node.args.posonlyargs,
                *node.args.args,
                *node.args.kwonlyargs,
            ]
            if node.args.vararg is not None:
                all_args.append(node.args.vararg)
            if node.args.kwarg is not None:
                all_args.append(node.args.kwarg)
            for arg in all_args:
                resolved = _extract_table_from_annotation(arg.annotation, local_model_aliases, model_module_aliases, model_to_table)
                if resolved is not None:
                    var_tables[arg.arg].add(resolved)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            resolved = _extract_table_from_annotation(node.annotation, local_model_aliases, model_module_aliases, model_to_table)
            if resolved is None:
                resolved = _extract_table_from_rhs(node.value, local_model_aliases, model_module_aliases, model_to_table)
            if resolved is not None:
                var_tables[node.target.id].add(resolved)
        elif isinstance(node, ast.Assign):
            resolved = _extract_table_from_rhs(node.value, local_model_aliases, model_module_aliases, model_to_table)
            if resolved is not None:
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        var_tables[target.id].add(resolved)

    return var_tables


def _collect_session_var_and_attr_names(tree: ast.AST) -> tuple[set[str], set[str]]:
    """收集文件内数据库会话变量名与属性名（含 self.db / ctx.session / 带 Session 注解的属性）。"""
    session_vars: set[str] = {"db", "session", "async_session", "db_session"}
    session_attrs: set[str] = {"db", "session", "async_session", "db_session"}
    non_session_vars: set[str] = set()

    def _annotation_mentions_session(ann: ast.AST | None) -> bool:
        if ann is None:
            return False
        if isinstance(ann, ast.Name):
            return ann.id in {"AsyncSession", "Session"}
        if isinstance(ann, ast.Attribute):
            return ann.attr in {"AsyncSession", "Session"}
        if isinstance(ann, ast.Constant) and isinstance(ann.value, str):
            return "Session" in ann.value
        return any(_annotation_mentions_session(child) for child in ast.iter_child_nodes(ann))

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            all_args = [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]
            for arg in all_args:
                if _annotation_mentions_session(arg.annotation):
                    session_vars.add(arg.arg)
        elif isinstance(node, ast.AnnAssign):
            if _annotation_mentions_session(node.annotation):
                if isinstance(node.target, ast.Name):
                    session_vars.add(node.target.id)
                elif isinstance(node.target, ast.Attribute):
                    session_attrs.add(node.target.attr)
        elif isinstance(node, ast.Assign) and (
            isinstance(node.value, (ast.Set, ast.SetComp))
            or (isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Name) and node.value.func.id == "set")
        ):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    non_session_vars.add(target.id)

    return session_vars - non_session_vars, session_attrs


def _extract_session_call_receiver_label(
    receiver: ast.AST,
    session_var_names: set[str],
    session_attr_names: set[str],
) -> str | None:
    """若调用接收者为数据库会话变量或属性链（如 db / self.db / ctx.session），返回其可读标签。"""
    if isinstance(receiver, ast.Name) and receiver.id in session_var_names:
        return receiver.id
    if isinstance(receiver, ast.Attribute) and receiver.attr in session_attr_names:
        chain = _resolve_dotted_attr_chain(receiver)
        return ".".join(chain) if chain else f"*.{receiver.attr}"
    return None


def analyze_orm_write_operations(
    file_label: str,
    source: str,
    *,
    model_to_table: Mapping[str, str] = ORM_MODEL_TO_TABLE,
) -> OrmWriteAuditResult:
    """基于 AST 深度扫描单文件内的 ORM 写表、DML .values() 列写、实例属性/setattr 修改、会话写入与原始 SQL DML。"""
    tree = ast.parse(source, filename=file_label)
    base_model_aliases, model_module_aliases, dml_func_aliases, text_func_aliases = _collect_import_aliases(tree, model_to_table)
    local_model_aliases = _collect_table_ref_aliases(tree, base_model_aliases, model_module_aliases, model_to_table)
    var_tables = _collect_var_table_bindings(tree, local_model_aliases, model_module_aliases, model_to_table)
    session_var_names, session_attr_names = _collect_session_var_and_attr_names(tree)

    written_tables: set[str] = set()
    attr_mutated_tables: set[str] = set()
    dml_column_writes: set[tuple[str, str]] = set()
    typed_attr_writes: set[tuple[str, str]] = set()
    untyped_protected_attr_writes: set[str] = set()
    session_mutations: list[str] = []
    readonly_orm_attr_writes: list[str] = []
    raw_sql_dml_calls: list[str] = []
    opaque_values_calls: list[str] = []
    dynamic_setattr_calls: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            ctor_table = _resolve_model_table_expr(node.func, base_model_aliases, model_module_aliases, model_to_table)
            if ctor_table is not None:
                written_tables.add(ctor_table)

            if _is_dml_call(node, dml_func_aliases):
                if node.args:
                    dml_table = _resolve_model_table_expr(node.args[0], local_model_aliases, model_module_aliases, model_to_table)
                    if dml_table is not None:
                        written_tables.add(dml_table)
                if isinstance(node.func, ast.Attribute) and node.func.attr in DML_CALL_NAMES:
                    method_table = _resolve_model_table_expr(node.func.value, local_model_aliases, model_module_aliases, model_to_table)
                    if method_table is not None:
                        written_tables.add(method_table)

            is_text_call = (isinstance(node.func, ast.Name) and node.func.id in text_func_aliases) or (
                isinstance(node.func, ast.Attribute) and node.func.attr == "text"
            )
            if is_text_call:
                sql_arg: ast.AST | None = node.args[0] if node.args else None
                if sql_arg is None:
                    for kw in node.keywords:
                        if kw.arg in {"text", "stmt"}:
                            sql_arg = kw.value
                            break
                if sql_arg is not None:
                    if isinstance(sql_arg, ast.Constant) and isinstance(sql_arg.value, str):
                        if RAW_SQL_DML_PATTERN.search(sql_arg.value):
                            raw_sql_dml_calls.append(f"{file_label}:{node.lineno} 检测到原始 SQL 写入语句 text(...)")
                    else:
                        raw_sql_dml_calls.append(f"{file_label}:{node.lineno} 禁止使用动态/非常量原始 SQL text(...)")

            if isinstance(node.func, ast.Attribute) and node.func.attr == "values":
                root_table = _extract_root_dml_table(
                    node.func.value,
                    local_model_aliases,
                    model_module_aliases,
                    model_to_table,
                    dml_func_aliases,
                )
                if root_table is not None:
                    written_tables.add(root_table)
                    col_writes, extra_tables, is_opaque = _analyze_values_call(
                        node,
                        root_table,
                        local_model_aliases,
                        model_module_aliases,
                        model_to_table,
                    )
                    dml_column_writes.update(col_writes)
                    written_tables.update(extra_tables)
                    if is_opaque:
                        opaque_values_calls.append(f"{file_label}:{node.lineno} 禁止在 {root_table} 的 .values(...) 中使用不透明字典或 **解包传参")

            is_setattr_call = (isinstance(node.func, ast.Name) and node.func.id == "setattr") or (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "builtins"
                and node.func.attr == "setattr"
            )
            if is_setattr_call and len(node.args) >= 2:
                obj_arg, name_arg = node.args[0], node.args[1]
                if not (isinstance(obj_arg, ast.Name) and obj_arg.id in {"self", "cls"}):
                    inferred_tables = var_tables.get(obj_arg.id, set()) if isinstance(obj_arg, ast.Name) else set()
                    if isinstance(name_arg, ast.Constant) and isinstance(name_arg.value, str):
                        attr_name = name_arg.value
                        if inferred_tables:
                            for table_name in inferred_tables:
                                typed_attr_writes.add((table_name, attr_name))
                                attr_mutated_tables.add(table_name)
                        elif attr_name in PROTECTED_COLUMN_NAMES:
                            untyped_protected_attr_writes.add(attr_name)
                        if inferred_tables or attr_name in ORM_ALL_COLUMN_NAMES:
                            readonly_orm_attr_writes.append(f"{file_label}:{node.lineno} 禁止通过 setattr 修改 ORM 属性 .{attr_name}")
                    else:
                        dynamic_setattr_calls.append(f"{file_label}:{node.lineno} 禁止使用动态 setattr(...) 绕过受控列审计")

            if isinstance(node.func, ast.Attribute) and node.func.attr in SESSION_MUTATION_METHODS:
                receiver_label = _extract_session_call_receiver_label(node.func.value, session_var_names, session_attr_names)
                if receiver_label is not None:
                    session_mutations.append(f"{file_label}:{node.lineno} 禁止调用会话写入方法 {receiver_label}.{node.func.attr}()")
                    for arg in node.args:
                        if isinstance(arg, ast.Name):
                            written_tables.update(var_tables.get(arg.id, set()))
                        elif isinstance(arg, (ast.List, ast.Tuple)):
                            for elt in arg.elts:
                                if isinstance(elt, ast.Name):
                                    written_tables.update(var_tables.get(elt.id, set()))

        elif isinstance(node, (ast.Assign, ast.AugAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if not isinstance(target, ast.Attribute):
                    continue
                if isinstance(target.value, ast.Name) and target.value.id in {"self", "cls"}:
                    continue

                attr_name = target.attr
                inferred_tables = var_tables.get(target.value.id, set()) if isinstance(target.value, ast.Name) else set()

                if inferred_tables:
                    for table_name in inferred_tables:
                        typed_attr_writes.add((table_name, attr_name))
                        attr_mutated_tables.add(table_name)
                elif attr_name in PROTECTED_COLUMN_NAMES:
                    untyped_protected_attr_writes.add(attr_name)

                if inferred_tables or attr_name in ORM_ALL_COLUMN_NAMES:
                    readonly_orm_attr_writes.append(f"{file_label}:{node.lineno} 只读域禁止修改 ORM 实体属性 .{attr_name}")

    return OrmWriteAuditResult(
        written_tables=frozenset(written_tables),
        attr_mutated_tables=frozenset(attr_mutated_tables),
        dml_column_writes=frozenset(dml_column_writes),
        typed_attr_writes=frozenset(typed_attr_writes),
        untyped_protected_attr_writes=frozenset(untyped_protected_attr_writes),
        session_mutations=tuple(session_mutations),
        readonly_orm_attr_writes=tuple(readonly_orm_attr_writes),
        raw_sql_dml_calls=tuple(raw_sql_dml_calls),
        opaque_values_calls=tuple(opaque_values_calls),
        dynamic_setattr_calls=tuple(dynamic_setattr_calls),
    )


def check_orm_write_ownership(file_label: str, module_name: str, source: str) -> list[str]:
    """校验单个模块的 ORM 写表、受控列修改与绕过用例的直接 DAO/会话写入是否遵守九大业务域独占写入权与存量债上限。"""
    audit = analyze_orm_write_operations(file_label=file_label, source=source)

    violations: list[str] = []
    # 任何文件一律禁止原始 SQL DML 或动态 text(...) 与动态 setattr(...)
    violations.extend(audit.raw_sql_dml_calls)
    violations.extend(audit.dynamic_setattr_calls)

    parts = module_name.split(".")
    is_domain_service = len(parts) >= 4 and parts[0] == "app" and parts[1] == "services" and parts[2] in CANONICAL_DOMAIN_NAMES
    if is_domain_service:
        domain_name = parts[2]
        domain_spec = next(spec for spec in DOMAIN_SPECS.values() if spec.domain.value == domain_name)

        violations.extend(audit.opaque_values_calls)

        if domain_spec.read_only:
            violations.extend(audit.session_mutations)
            violations.extend(audit.readonly_orm_attr_writes)

        for table_name in sorted(audit.written_tables | audit.attr_mutated_tables):
            owner = ALL_TABLE_OWNERSHIP.get(table_name)
            if owner is None or owner.value != domain_name:
                violations.append(
                    f"{file_label} 属于业务域 {domain_name}，禁止写入非本域独占数据表 {table_name} (归属: {owner.value if owner else '未登记'})",
                )

        exact_col_writes = audit.dml_column_writes | audit.typed_attr_writes
        for table_name, col_name in sorted(exact_col_writes):
            allowed_domains = PROTECTED_ENTITY_COLUMN_OWNERS.get((table_name, col_name))
            if allowed_domains is not None and domain_name not in allowed_domains:
                violations.append(
                    f"{file_label} 属于业务域 {domain_name}，禁止修改受控列 {table_name}.{col_name} (允许域: {sorted(allowed_domains)})",
                )

        for attr_name in sorted(audit.untyped_protected_attr_writes):
            owner_sets = PROTECTED_COLUMN_OWNER_SETS.get(attr_name, set())
            if len(owner_sets) > 1:
                violations.append(
                    f"{file_label} 属于业务域 {domain_name}，受控列 .{attr_name} 归属多个实体表，必须通过显式模型类型或 update(Model).values() 写入",
                )
            else:
                allowed_domains = next(iter(owner_sets), frozenset())
                if domain_name not in allowed_domains:
                    violations.append(
                        f"{file_label} 属于业务域 {domain_name}，禁止直接修改受控状态属性 .{attr_name} (允许域: {sorted(allowed_domains)})",
                    )

        return violations

    if file_label not in LEGACY_PRE_REFACTOR_OPAQUE_VALUES_ALLOWLIST:
        violations.extend(audit.opaque_values_calls)

    allowed_legacy_tables = LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST.get(file_label, frozenset())
    extra_tables = sorted(audit.written_tables - allowed_legacy_tables)
    if extra_tables:
        violations.append(
            f"{file_label} 存在未获授权的 ORM 写表操作: {extra_tables} (允许存量上限: {sorted(allowed_legacy_tables)})",
        )

    allowed_attr_tables = allowed_legacy_tables | LEGACY_PRE_REFACTOR_ATTR_TABLE_ALLOWLIST.get(file_label, frozenset())
    extra_attr_tables = sorted(audit.attr_mutated_tables - allowed_attr_tables)
    if extra_attr_tables:
        violations.append(
            f"{file_label} 存在未获授权的 ORM 实例属性跨表修改: {extra_attr_tables} (允许存量上限: {sorted(allowed_attr_tables)})",
        )

    allowed_legacy_cols = LEGACY_PRE_REFACTOR_PROTECTED_COLUMN_ALLOWLIST.get(file_label, frozenset())
    allowed_legacy_col_names = {col for _, col in allowed_legacy_cols}

    exact_protected_writes = {pair for pair in (audit.dml_column_writes | audit.typed_attr_writes) if pair in PROTECTED_ENTITY_COLUMN_OWNERS}
    extra_exact_cols = sorted(exact_protected_writes - allowed_legacy_cols)
    if extra_exact_cols:
        violations.append(
            f"{file_label} 存在未获授权的受控列写入: {extra_exact_cols} (允许存量上限: {sorted(allowed_legacy_cols)})",
        )

    extra_untyped_cols = sorted(audit.untyped_protected_attr_writes - allowed_legacy_col_names)
    if extra_untyped_cols:
        violations.append(
            f"{file_label} 存在未获授权的受控状态列直接赋值: {extra_untyped_cols} (允许存量上限: {sorted(allowed_legacy_col_names)})",
        )

    if file_label not in LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST and file_label not in SESSION_INFRA_ALLOWLIST:
        if file_label in LEGACY_PRE_REFACTOR_SESSION_COMMIT_ALLOWLIST:
            violations.extend(f"{item}（存量编排文件仅允许外层 commit，禁止新增直接会话写入）" for item in audit.session_mutations if ".commit()" not in item)
        else:
            violations.extend(f"{item}（禁止绕过领域用例直接执行 DAO/会话写入）" for item in audit.session_mutations)

    return violations


def test_import_linter_all_contracts_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 pyproject.toml 中声明的全部 import-linter 契约均完整存在且 100% 通过。"""
    pyproject_path = REPO_ROOT / "pyproject.toml"
    pyproject_data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    contracts = pyproject_data.get("tool", {}).get("importlinter", {}).get("contracts", [])
    assert len(contracts) >= 8, f"预期至少 8 条 import-linter 架构契约，实际仅配置 {len(contracts)} 条"

    monkeypatch.chdir(REPO_ROOT)
    exit_code = importlinter_cli.lint_imports(
        config_filename=str(pyproject_path),
        no_cache=True,
        no_logo=True,
    )
    assert exit_code == 0, "import-linter 架构契约校验失败，请检查跨层依赖违规"


def test_package_dependency_allowlist_top_and_lazy() -> None:
    """验证 app 下全部模块（含顶层与延迟导入）严格遵循 15 包依赖白名单及组合根隔离规则。"""
    violations: list[str] = []
    lifespan_importers: set[str] = set()

    for file_path in _iter_app_python_files():
        module_name = _path_to_module(file_path)
        source = file_path.read_text(encoding="utf-8")
        violations.extend(check_module_package_allowlist(module_name=module_name, source=source, filename=str(file_path)))

        records = _extract_imports(source=source, current_module=module_name, filename=str(file_path))
        if module_name != "app.core.lifespan" and any(_references_lifespan(record) for record in records):
            lifespan_importers.add(module_name)

    assert not violations, "包依赖白名单违规:\n" + "\n".join(violations)
    assert lifespan_importers == {"app.main"}, f"app.core.lifespan 仅允许由 app.main 导入，实际导入方: {sorted(lifespan_importers)}"


def test_module_and_package_import_graph_is_strictly_acyclic() -> None:
    """验证 app 的模块级有向依赖图（含延迟导入）与包级有向依赖图均为严格无环图（DAG）。"""
    module_sources = {_path_to_module(file_path): file_path.read_text(encoding="utf-8") for file_path in _iter_app_python_files()}
    module_graph, package_graph = build_import_graphs(module_sources)

    module_cycles = find_directed_cycles(module_graph)
    package_cycles = find_directed_cycles(package_graph)

    assert not module_cycles, f"检测到模块级循环依赖: {module_cycles}"
    assert not package_cycles, f"检测到包级循环依赖: {package_cycles}"


def test_lazy_imports_require_explicit_rationale_comment() -> None:
    """验证 app 中所有非顶层延迟导入均在前两行附带 `# 延迟导入：` 原因注释。"""
    violations: list[str] = []

    for file_path in _iter_app_python_files():
        rel_path = file_path.relative_to(REPO_ROOT).as_posix()
        source = file_path.read_text(encoding="utf-8")
        violations.extend(find_undocumented_lazy_imports(file_label=rel_path, source=source))

    assert not violations, "发现缺少说明注释的延迟导入:\n" + "\n".join(violations)


def test_api_v1_routes_forbid_transactions_and_direct_orm_queries() -> None:
    """验证 app/api 全部路由层文件（含 v1 及未来 mcp 等子包）严禁直接调用事务、执行查询或导入 ORM 模型。"""
    violations: list[str] = []

    for file_path in sorted(path for path in API_ROOT.rglob("*.py") if "__pycache__" not in path.parts):
        rel_path = file_path.relative_to(REPO_ROOT).as_posix()
        source = file_path.read_text(encoding="utf-8")
        violations.extend(find_api_persistence_violations(file_label=rel_path, source=source))

    assert not violations, "API 路由层持久层边界违规:\n" + "\n".join(violations)


def test_non_api_packages_forbid_fastapi_and_starlette_request() -> None:
    """验证 13 个非 API 业务与基础设施子包严禁导入 fastapi 或 starlette.requests。"""
    violations: list[str] = []

    for package_name in NON_API_PACKAGES:
        package_dir = APP_ROOT / package_name
        assert package_dir.is_dir(), f"预期非 API 子包目录不存在: {package_dir}"
        for file_path in sorted(path for path in package_dir.rglob("*.py") if "__pycache__" not in path.parts):
            rel_path = file_path.relative_to(REPO_ROOT).as_posix()
            source = file_path.read_text(encoding="utf-8")
            violations.extend(find_non_api_framework_violations(file_label=rel_path, source=source))

    assert not violations, "非 API 子包框架隔离违规:\n" + "\n".join(violations)


def test_orm_models_zero_foreign_keys_and_chinese_comments() -> None:
    """验证全部 ORM 模型至少包含 15 张 kb_* 表、零物理外键且表与字段均有中文注释。"""
    all_tables = CustomBaseModel.metadata.tables
    kb_tables = {name: table for name, table in all_tables.items() if name.startswith("kb_")}
    assert len(kb_tables) >= 15, f"预期至少注册 15 张 kb_* 表，实际仅 {len(kb_tables)} 张"

    violations: list[str] = []
    for table_name in sorted(all_tables.keys()):
        table = all_tables[table_name]
        if table.foreign_keys:
            violations.append(f"数据表 {table_name} 不应声明数据库级外键约束 ({len(table.foreign_keys)} 个)")
        if not table.comment or not CHINESE_CHAR_PATTERN.search(table.comment):
            violations.append(f"数据表 {table_name} 缺少中文表注释")
        violations.extend(
            f"数据表 {table_name}.{column.name} 缺少中文列注释"
            for column in table.columns
            if not column.comment or not CHINESE_CHAR_PATTERN.search(column.comment)
        )

    assert not violations, "ORM 模型元数据规范违规:\n" + "\n".join(violations)


def test_app_code_hygiene_utf8_header_no_print_no_assert() -> None:
    """验证 app 下全部 Python 文件均具备标准 UTF-8 文件头且不含 assert 与 print() 语句。"""
    violations: list[str] = []

    for file_path in _iter_app_python_files():
        rel_path = file_path.relative_to(REPO_ROOT).as_posix()
        source = file_path.read_text(encoding="utf-8")
        violations.extend(find_code_hygiene_violations(file_label=rel_path, source=source))

    assert not violations, "app 代码卫生检查违规:\n" + "\n".join(violations)


def test_domain_agnostic_general_kb_platform_and_detector_self_test() -> None:
    """验证通用知识库平台零行业耦合词，并对四大架构检测器执行合成违规用例自测。"""
    forbidden_pattern = build_forbidden_domain_pattern()
    domain_hits: list[str] = []

    for target_dir_name in ("app", "pipelines", "tests"):
        target_dir = REPO_ROOT / target_dir_name
        if not target_dir.exists():
            continue
        for file_path in sorted(target_dir.rglob("*")):
            if not file_path.is_file() or "__pycache__" in file_path.parts:
                continue
            if file_path.suffix.lower() in BINARY_FILE_SUFFIXES:
                continue
            rel_path = file_path.relative_to(REPO_ROOT).as_posix()
            content = file_path.read_text(encoding="utf-8", errors="ignore")
            domain_hits.extend(find_forbidden_domain_terms(file_label=rel_path, content=content, pattern=forbidden_pattern))

    assert not domain_hits, "检测到通用知识库平台禁用行业词:\n" + "\n".join(domain_hits)

    # 检测器自测 1：合成双节点循环依赖 a -> b -> a，确认图构建与 Tarjan 检测可捕获。
    synthetic_cycle_sources = {
        "app.alpha": "import app.beta\n",
        "app.beta": "from app import alpha\n",
    }
    synthetic_module_graph, _ = build_import_graphs(synthetic_cycle_sources)
    detected_cycles = find_directed_cycles(synthetic_module_graph)
    assert detected_cycles == [["app.alpha", "app.beta"]], f"循环依赖检测器未捕获合成环: {detected_cycles}"

    # 检测器自测 1b：合成经由隐式父包 __init__.py 触发的循环依赖 app.alpha -> app.beta.worker -> app.alpha.leaf (隐含 app.alpha)
    implicit_init_cycle_sources = {
        "app.alpha": "from app.beta import worker\n",
        "app.alpha.leaf": "VALUE = 1\n",
        "app.beta": "",
        "app.beta.worker": "from app.alpha.leaf import VALUE\n",
    }
    implicit_graph, _ = build_import_graphs(implicit_init_cycle_sources)
    implicit_cycles = find_directed_cycles(implicit_graph)
    assert implicit_cycles == [["app.alpha", "app.beta.worker"]], f"隐式父包 __init__.py 循环依赖未被捕获: {implicit_cycles}"

    # 检测器自测 2：合成缺少 `# 延迟导入：` 注释的函数内延迟导入，确认可被拦截且补全注释后放行。
    undocumented_lazy_src = "def _load() -> None:\n    from app.db import session\n    _ = session\n"
    documented_lazy_src = "def _load() -> None:\n    # 延迟导入：按需加载会话模块。\n    from app.db import session\n    _ = session\n"
    assert find_undocumented_lazy_imports("app/synthetic_lazy.py", undocumented_lazy_src), "延迟导入检测器未捕获无注释延迟导入"
    assert not find_undocumented_lazy_imports("app/synthetic_lazy.py", documented_lazy_src), "带合规注释的延迟导入不应误报"

    # 检测器自测 3：合成路由函数中的 await db.commit()（覆盖 v1 及未来 mcp 子包），确认 API 边界检测器可捕获。
    bad_route_src = "async def create_item(db) -> None:\n    await db.commit()\n"
    route_violations = find_api_persistence_violations("app/api/mcp/routes.py", bad_route_src)
    assert any(".commit()" in item for item in route_violations), f"路由事务检测器未捕获 .commit(): {route_violations}"

    # 检测器自测 4：合成 app.services -> app.tasks 逆向导入，确认包依赖白名单检测器可捕获。
    reverse_import_src = "from app.tasks import ingest_tasks\n"
    allowlist_violations = check_module_package_allowlist("app.services.synthetic_service", reverse_import_src)
    assert any("app.tasks" in item for item in allowlist_violations), f"白名单检测器未捕获逆向依赖: {allowlist_violations}"

    # 检测器自测 5：合成禁用行业词片段，确认通用域扫描正则有效。
    synthetic_domain_text = f"desc = '{''.join(chr(code) for code in _FORBIDDEN_DOMAIN_CODEPOINTS[0])}'\n"
    assert find_forbidden_domain_terms("synthetic.py", synthetic_domain_text, forbidden_pattern), "行业词扫描器未捕获合成禁用词"


def test_all_orm_kb_tables_assigned_to_single_canonical_domain() -> None:
    """验证全部 ORM kb_* 表均在 DOMAIN_SPECS 中登记了唯一规范业务域归属，零遗漏且零重叠。"""
    kb_tables = {name for name in CustomBaseModel.metadata.tables if name.startswith("kb_")}
    seen_tables: dict[str, str] = {}
    duplicates: list[str] = []

    for domain, spec in DOMAIN_SPECS.items():
        for table_name in spec.owned_current_tables:
            if table_name in seen_tables:
                duplicates.append(f"{table_name}: {seen_tables[table_name]} 与 {domain.value}")
            seen_tables[table_name] = domain.value

    assert not duplicates, f"检测到重复归属的 ORM 数据表: {duplicates}"
    assert set(CURRENT_TABLE_OWNERSHIP.keys()) == kb_tables, (
        f"CURRENT_TABLE_OWNERSHIP 与 ORM 元数据不一致: 缺失={sorted(kb_tables - set(CURRENT_TABLE_OWNERSHIP.keys()))}, "
        f"冗余={sorted(set(CURRENT_TABLE_OWNERSHIP.keys()) - kb_tables)}"
    )


def test_domain_subpackages_follow_canonical_nine_domains_and_isolation() -> None:
    """验证 services/models/schemas 下的领域子包命名合规性、跨领域隔离及检测器自测。"""
    violations: list[str] = []
    scanned_subpackage_files: set[Path] = set()

    for root_pkg in DOMAIN_SCOPED_ROOT_PACKAGES:
        root_dir = APP_ROOT / root_pkg
        if not root_dir.is_dir():
            continue
        for child in sorted(root_dir.iterdir()):
            if not child.is_dir() or child.name == "__pycache__":
                continue
            if child.name not in CANONICAL_DOMAIN_NAMES:
                violations.append(f"app/{root_pkg}/{child.name} 非规范业务域目录名，仅允许: {sorted(CANONICAL_DOMAIN_NAMES)}")
                continue
            for file_path in sorted(path for path in child.rglob("*.py") if "__pycache__" not in path.parts):
                scanned_subpackage_files.add(file_path)
                module_name = _path_to_module(file_path)
                source = file_path.read_text(encoding="utf-8")
                violations.extend(find_domain_subpackage_violations(module_name=module_name, source=source))

    # 全仓扫描其余 app/**/*.py，确保任何入口或存量扁平文件均不得跨业务域导入或通过模块别名访问他域私有符号。
    for file_path in _iter_app_python_files():
        if file_path in scanned_subpackage_files:
            continue
        module_name = _path_to_module(file_path)
        source = file_path.read_text(encoding="utf-8")
        violations.extend(find_cross_domain_private_access_violations(module_name=module_name, source=source))

    assert not violations, "业务域子包边界违规:\n" + "\n".join(violations)

    # 检测器自测 A：非规范业务域目录名必须被拦截。
    bad_domain_hits = find_domain_subpackage_violations("app.services.chat.session_service", "VALUE = 1\n")
    assert any("chat" in item for item in bad_domain_hits), f"领域包命名检测器未捕获非法目录: {bad_domain_hits}"

    # 检测器自测 B：models/schemas 兄弟业务域直接导入、父包导入（from app.models import ingestion）与相对导入必须被拦截。
    bad_model_peer = find_domain_subpackage_violations(
        "app.models.documents.version",
        "from app.models.ingestion.run import KbIngestRun\n",
    )
    bad_model_from_parent = find_domain_subpackage_violations(
        "app.models.documents.version",
        "from app.models import ingestion\n",
    )
    bad_schema_from_parent = find_domain_subpackage_violations(
        "app.schemas.documents.detail",
        "from app.schemas import catalog as cat\n",
    )
    bad_model_relative = find_domain_subpackage_violations(
        "app.models.documents.version",
        "from ..ingestion import run\n",
    )
    assert bad_model_peer, "模型层兄弟领域隔离检测器未捕获绝对跨领域导入"
    assert bad_model_from_parent, "模型层兄弟领域隔离检测器未捕获 `from app.models import ingestion`"
    assert bad_schema_from_parent, "契约层兄弟领域隔离检测器未捕获 `from app.schemas import catalog as cat`"
    assert bad_model_relative, "模型层兄弟领域隔离检测器未捕获相对跨领域导入 `from ..ingestion import run`"

    # 检测器自测 C：services 兄弟域导入私有模块/私有符号（含别名、模块别名属性访问与 getattr）必须被拦截，公开用例导入允许通过。
    bad_svc_private_mod = find_domain_subpackage_violations(
        "app.services.ingestion.accept",
        "from app.services.documents._internal import mutate\n",
    )
    bad_svc_private_import = find_domain_subpackage_violations(
        "app.services.ingestion.accept",
        "from app.services.documents import _internal\n",
    )
    bad_svc_private_symbol = find_domain_subpackage_violations(
        "app.services.ingestion.accept",
        "from app.services.documents.use_cases import _helper as public_alias\n",
    )
    bad_svc_alias_attr = find_domain_subpackage_violations(
        "app.services.ingestion.accept",
        "import app.services.documents.use_cases as doc_uc\ndef bad():\n    return doc_uc._private_mutate()\n",
    )
    bad_flat_alias_attr = find_cross_domain_private_access_violations(
        "app.services.legacy_helper",
        "from app.services.documents import use_cases as doc_uc\ndef bad():\n    return getattr(doc_uc, '_private_mutate')\n",
    )
    ok_svc_public = find_domain_subpackage_violations(
        "app.services.ingestion.accept",
        "from app.services.documents.use_cases import register_source_version\n",
    )
    assert bad_svc_private_mod, "服务层未捕获私有子模块导入"
    assert bad_svc_private_import, "服务层未捕获 `from app.services.documents import _internal`"
    assert bad_svc_private_symbol, "服务层未捕获私有符号重命名导入 `_helper as public_alias`"
    assert bad_svc_alias_attr, "服务层未捕获经模块别名访问他域私有属性 `doc_uc._private_mutate()`"
    assert bad_flat_alias_attr, "全仓扫描未捕获存量文件经 getattr 访问他域私有符号"
    assert not ok_svc_public, f"服务层跨领域公开用例导入不应误报: {ok_svc_public}"


def test_orm_write_locations_and_legacy_coupling_ceiling() -> None:
    """验证全仓 ORM 写表与受控列修改严格受限于单域所有权或冻结存量债上限，并覆盖全部 12 类绕过自测。"""
    violations: list[str] = []

    for file_path in _iter_app_python_files():
        rel_path = file_path.relative_to(REPO_ROOT).as_posix()
        module_name = _path_to_module(file_path)
        source = file_path.read_text(encoding="utf-8")
        violations.extend(check_orm_write_ownership(file_label=rel_path, module_name=module_name, source=source))

    assert not violations, "ORM 写入权与存量上限守卫违规:\n" + "\n".join(violations)

    # 自测 1：别名导入 `from app.models.document import KbDocument as Doc; update(Doc)`。
    alias_dml_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "from sqlalchemy import update\nfrom app.models.document import KbDocument as Doc\ndef bad():\n    return update(Doc)\n",
    )
    assert any("kb_documents" in item for item in alias_dml_hits), f"未拦截别名模型 update(Doc): {alias_dml_hits}"

    # 自测 2：模块限定 `import app.models as models; update(models.KbDocument)`。
    qualified_dml_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "import sqlalchemy as sa\nimport app.models as models\ndef bad():\n    return sa.update(models.KbDocument)\n",
    )
    assert any("kb_documents" in item for item in qualified_dml_hits), f"未拦截模块限定 sa.update(models.KbDocument): {qualified_dml_hits}"

    # 自测 3：`KbDocument.__table__` 与 `sa_update` 别名。
    table_dml_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "from sqlalchemy import update as sa_update\nfrom app.models.document import KbDocument\ndef bad():\n    return sa_update(KbDocument.__table__)\n",
    )
    assert any("kb_documents" in item for item in table_dml_hits), f"未拦截 sa_update(KbDocument.__table__): {table_dml_hits}"

    # 自测 4：只读域调用 `session.delete(doc)` 必须被拦截。
    readonly_delete_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "from app.models.document import KbDocument\nasync def bad(session, doc: KbDocument):\n    await session.delete(doc)\n",
    )
    assert any(".delete()" in item for item in readonly_delete_hits), f"未拦截只读域 session.delete(doc): {readonly_delete_hits}"
    assert any("kb_documents" in item for item in readonly_delete_hits), f"未追踪 session.delete(doc) 目标表: {readonly_delete_hits}"

    # 自测 5：只读域修改非状态普通列 `doc.title = "modified"` 必须被拦截。
    readonly_title_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "def bad(doc):\n    doc.title = 'modified'\n",
    )
    assert any(".title" in item for item in readonly_title_hits), f"未拦截只读域 doc.title 赋值: {readonly_title_hits}"

    # 自测 6/7/8：documents 域通过 update().values(...) 三种传参形式修改 publication 专属列 active_build_uid 必须全部拦截。
    for label, values_expr in (
        ("kwarg", "update(KbDocument).where(KbDocument.doc_uid == '1').values(active_build_uid='b2')"),
        ("str_dict", "update(KbDocument).values({'active_build_uid': 'b2'})"),
        ("col_dict", "update(KbDocument).values({KbDocument.active_build_uid: 'b2'})"),
    ):
        src = f"from sqlalchemy import update\nfrom app.models.document import KbDocument\ndef bad():\n    return {values_expr}\n"
        hits = check_orm_write_ownership("app/services/documents/lifecycle.py", "app.services.documents.lifecycle", src)
        assert any("active_build_uid" in item for item in hits), f"未拦截 .values() ({label}) 修改受控列: {hits}"

    # 自测 9：存量文件 fencing_service.py 在已允许的 kb_documents 表上私自新增 lifecycle_status 写入必须被拦截。
    fencing_drift_src = (
        "from sqlalchemy import update\n"
        "from app.models.document import KbDocument\n"
        "def bad():\n"
        "    return update(KbDocument).values(lifecycle_status='DELETED')\n"
    )
    fencing_hits = check_orm_write_ownership("app/services/fencing_service.py", "app.services.fencing_service", fencing_drift_src)
    assert any("lifecycle_status" in item for item in fencing_hits), f"未拦截存量文件扩展受控列写入: {fencing_hits}"

    # 自测 10：catalog 域禁止修改 KbBinding.revision 或无类型歧义 .revision，但允许修改 KbCatalog.revision。
    catalog_binding_hits = check_orm_write_ownership(
        "app/services/catalog/ops.py",
        "app.services.catalog.ops",
        "from app.models.release import KbBinding\ndef bad(binding: KbBinding):\n    binding.revision = 2\n",
    )
    catalog_untyped_hits = check_orm_write_ownership(
        "app/services/catalog/ops.py",
        "app.services.catalog.ops",
        "def bad(obj):\n    obj.revision = 2\n",
    )
    catalog_valid_hits = check_orm_write_ownership(
        "app/services/catalog/ops.py",
        "app.services.catalog.ops",
        "def ok(cat: KbCatalog):\n    cat.revision = 2\n",
    )
    assert any("kb_bindings.revision" in item for item in catalog_binding_hits), f"未拦截 catalog 修改 KbBinding.revision: {catalog_binding_hits}"
    assert any("revision" in item for item in catalog_untyped_hits), f"未拦截歧义无类型 .revision 写入: {catalog_untyped_hits}"
    assert not catalog_valid_hits, f"catalog 域合法修改 KbCatalog.revision 不应误报: {catalog_valid_hits}"

    # 自测 11：evidence 域修改 build_status / run_epoch 必须被拦截。
    evidence_state_hits = check_orm_write_ownership(
        "app/services/evidence/query.py",
        "app.services.evidence.query",
        "def bad(build, run):\n    build.build_status = 'PUBLISHED'\n    run.run_epoch = 9\n",
    )
    assert any("build_status" in item for item in evidence_state_hits), f"未拦截 build_status 修改: {evidence_state_hits}"
    assert any("run_epoch" in item for item in evidence_state_hits), f"未拦截 run_epoch 修改: {evidence_state_hits}"

    # 自测 12：documents 域合法修改自身独占表与 lifecycle_status 必须放行；只读域 set.add() 不应误报。
    valid_doc_src = (
        "from sqlalchemy import update\n"
        "from app.models.document import KbDocument\n"
        "def ok(doc: KbDocument):\n"
        "    doc.lifecycle_status = 'DELETED'\n"
        "    return update(KbDocument).values(lifecycle_status='DELETED')\n"
    )
    valid_violations = check_orm_write_ownership(
        "app/services/documents/lifecycle.py",
        "app.services.documents.lifecycle",
        valid_doc_src,
    )
    assert not valid_violations, f"同域合法写入不应误报: {valid_violations}"

    evidence_set_ok = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "def ok(items):\n    seen = set()\n    seen.add('c1')\n    return seen\n",
    )
    assert not evidence_set_ok, f"只读域使用普通 set.add() 不应误报: {evidence_set_ok}"

    # 自测 13：绕过领域用例的 DAO 直接写入（app/db/document_dao.py 调用 db.add / db.commit / raw SQL DML）必须被拦截。
    dao_bypass_src = (
        "from sqlalchemy import text\n"
        "from sqlalchemy.ext.asyncio import AsyncSession\n"
        "async def rogue_dao(db: AsyncSession, row):\n"
        "    db.add(row)\n"
        "    await db.execute(text('UPDATE kb_documents SET lifecycle_status = \"DELETED\"'))\n"
        "    await db.commit()\n"
    )
    dao_hits = check_orm_write_ownership("app/db/document_dao.py", "app.db.document_dao", dao_bypass_src)
    assert any("db.add()" in item for item in dao_hits), f"未拦截绕过用例的 DAO db.add(): {dao_hits}"
    assert any("db.commit()" in item for item in dao_hits), f"未拦截绕过用例的 DAO db.commit(): {dao_hits}"
    assert any("text(...)" in item for item in dao_hits), f"未拦截绕过用例的原始 SQL DML: {dao_hits}"

    # 自测 14：每一项存量写表例外都必须登记明确的退出 PR 节点。
    assert set(LEGACY_PRE_REFACTOR_EXIT_PR.keys()) == set(LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST.keys())
    assert set(LEGACY_PRE_REFACTOR_PROTECTED_COLUMN_ALLOWLIST.keys()).issubset(set(LEGACY_PRE_REFACTOR_WRITE_ALLOWLIST.keys()))

    # 自测 15（审计反例 1）：setattr 写入受控列与动态 setattr 均必须拦截。
    setattr_const_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "def bad(doc):\n    setattr(doc, 'lifecycle_status', 'DELETED')\n",
    )
    setattr_dyn_hits = check_orm_write_ownership(
        "app/services/catalog/ops.py",
        "app.services.catalog.ops",
        "def bad(doc, col):\n    setattr(doc, col, 'DELETED')\n",
    )
    assert any("lifecycle_status" in item for item in setattr_const_hits), f"未拦截 setattr 受控列写入: {setattr_const_hits}"
    assert any("setattr" in item for item in setattr_dyn_hits), f"未拦截动态 setattr: {setattr_dyn_hits}"

    # 自测 16（审计反例 2）：方法式 Model.__table__.update() 与变量别名 tbl.update().values(...) 必须拦截。
    table_method_hits = check_orm_write_ownership(
        "app/services/evidence/search.py",
        "app.services.evidence.search",
        "from app.models.document import KbDocument\ndef bad():\n    tbl = KbDocument.__table__\n    return tbl.update().values(lifecycle_status='DELETED')\n",
    )
    assert any("kb_documents" in item for item in table_method_hits), f"未拦截方法式 __table__.update(): {table_method_hits}"
    assert any("lifecycle_status" in item for item in table_method_hits), f"未拦截方法式 __table__.update().values() 受控列: {table_method_hits}"

    # 自测 17（审计反例 3）：属性链会话写入（self.db.add / self.session.commit / ctx.db.delete）必须拦截。
    attr_session_hits = check_orm_write_ownership(
        "app/db/custom_repo.py",
        "app.db.custom_repo",
        "class Repo:\n    async def bad(self, row):\n        self.db.add(row)\n        await self.session.commit()\n",
    )
    assert any("self.db.add()" in item for item in attr_session_hits), f"未拦截 self.db.add(): {attr_session_hits}"
    assert any("self.session.commit()" in item for item in attr_session_hits), f"未拦截 self.session.commit(): {attr_session_hits}"

    # 自测 18（审计反例 4）：非只读域原始 SQL DML、带引号表名 UPDATE "kb_documents" SET、别名 sql_text 与动态 f-string text(...) 必须全拦截。
    raw_sql_catalog_hits = check_orm_write_ownership(
        "app/services/catalog/ops.py",
        "app.services.catalog.ops",
        'from sqlalchemy import text as sql_text\ndef bad():\n    return sql_text(\'UPDATE "kb_documents" SET lifecycle_status = "DELETED"\')\n',
    )
    raw_sql_fstring_hits = check_orm_write_ownership(
        "app/services/documents/ops.py",
        "app.services.documents.ops",
        "from sqlalchemy import text\ndef bad(tbl):\n    return text(f'DELETE FROM {tbl}')\n",
    )
    assert any("text(...)" in item for item in raw_sql_catalog_hits), f"未拦截非只读域别名带引号原始 SQL DML: {raw_sql_catalog_hits}"
    assert any("动态" in item for item in raw_sql_fstring_hits), f"未拦截动态 f-string text(...): {raw_sql_fstring_hits}"

    # 自测 19（审计反例 5 & 6）：不透明 .values(**payload) / .values(payload) 及跨表字典键 .values({KbIngestRun.run_status: ...}) 必须拦截。
    opaque_kwargs_hits = check_orm_write_ownership(
        "app/services/documents/ops.py",
        "app.services.documents.ops",
        "from sqlalchemy import update\nfrom app.models.document import KbDocument\ndef bad(payload):\n    return update(KbDocument).values(**payload)\n",
    )
    opaque_pos_hits = check_orm_write_ownership(
        "app/services/documents/ops.py",
        "app.services.documents.ops",
        "from sqlalchemy import update\nfrom app.models.document import KbDocument\ndef bad(payload):\n    return update(KbDocument).values(payload)\n",
    )
    cross_table_key_hits = check_orm_write_ownership(
        "app/services/documents/ops.py",
        "app.services.documents.ops",
        "from sqlalchemy import update\nfrom app.models.document import KbDocument, KbIngestRun\n"
        "def bad():\n    return update(KbDocument).values({KbIngestRun.run_status: 'FAILED'})\n",
    )
    assert any("不透明" in item for item in opaque_kwargs_hits), f"未拦截 .values(**payload): {opaque_kwargs_hits}"
    assert any("不透明" in item for item in opaque_pos_hits), f"未拦截 .values(payload): {opaque_pos_hits}"
    assert any("kb_ingest_runs" in item for item in cross_table_key_hits), f"未拦截跨表键 .values({{KbIngestRun.run_status: ...}}): {cross_table_key_hits}"

    # 自测 20（审计反例 7）：catalog 域跨表修改非受控普通列 doc.title 与未注册 review_status（KbConcept.review_status）必须拦截。
    cross_table_title_hits = check_orm_write_ownership(
        "app/services/catalog/ops.py",
        "app.services.catalog.ops",
        "from app.models.document import KbDocument\ndef bad(doc: KbDocument):\n    doc.title = 'tampered'\n",
    )
    concept_review_hits = check_orm_write_ownership(
        "app/services/documents/ops.py",
        "app.services.documents.ops",
        "from app.models.ontology import KbConcept\ndef bad(concept: KbConcept):\n    concept.review_status = 'APPROVED'\n",
    )
    assert any("kb_documents" in item for item in cross_table_title_hits), f"未拦截跨表普通属性赋值 doc.title: {cross_table_title_hits}"
    assert any("kb_concepts.review_status" in item for item in concept_review_hits), f"未拦截 KbConcept.review_status 跨域写入: {concept_review_hits}"

    # 自测 21（审计反例 9）：动态 importlib.import_module('app.tasks.ingest_tasks') 与非常量 import_module(name) 必须被白名单与路由守卫拦截。
    dyn_reverse_hits = check_module_package_allowlist(
        "app.services.synthetic_service",
        "import importlib\ndef bad():\n    return importlib.import_module('app.tasks.ingest_tasks')\n",
    )
    dyn_var_hits = check_module_package_allowlist(
        "app.services.synthetic_service",
        "from importlib import import_module\ndef bad(mod_name):\n    return import_module(mod_name)\n",
    )
    dyn_route_hits = find_api_persistence_violations(
        "app/api/v1/routes/synthetic.py",
        "import importlib\ndef bad():\n    return importlib.import_module('app.models.document')\n",
    )
    assert any("app.tasks" in item for item in dyn_reverse_hits), f"未拦截 importlib.import_module('app.tasks.ingest_tasks'): {dyn_reverse_hits}"
    assert any("非字面量动态导入" in item for item in dyn_var_hits), f"未拦截非字面量 import_module(mod_name): {dyn_var_hits}"
    assert any("app.models.document" in item for item in dyn_route_hits), f"路由守卫未拦截动态导入 ORM 模型: {dyn_route_hits}"
