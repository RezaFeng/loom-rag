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

import app.models  # noqa: F401 - 确保全部 ORM 模型元数据注册至 CustomBaseModel.metadata。
from app.models.base import CustomBaseModel

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = REPO_ROOT / "app"
API_ROOT = APP_ROOT / "api"
API_V1_ROOT = API_ROOT / "v1"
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


def _extract_imports(source: str, current_module: str, filename: str = "<memory>") -> list[ImportRecord]:
    """解析源码中全部顶层与嵌套延迟导入记录。"""
    tree = ast.parse(source, filename=filename)
    top_level_nodes = set(tree.body)
    records: list[ImportRecord] = []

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
    records = _extract_imports(source=source, current_module=module_name, filename=filename)

    if module_name not in COMPOSITION_ROOTS:
        violations.extend(f"{module_name}:{record.lineno} 禁止导入组合根 app.core.lifespan" for record in records if _references_lifespan(record))

    if module_name in COMPOSITION_ROOTS:
        return violations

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
    """检测 app/api 路由层源码中的直接事务调用、ORM 查询调用或非法持久层导入。"""
    tree = ast.parse(source, filename=file_label)
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in FORBIDDEN_ROUTE_METHODS:
                violations.append(f"{file_label}:{node.lineno} 路由层禁止直接调用 .{node.func.attr}()")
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


find_api_v1_persistence_violations = find_api_persistence_violations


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
