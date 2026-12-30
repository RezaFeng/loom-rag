# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:18:00
# @Author  : yangyuexiong
# @File    : packages.py
"""知识库可配置标签体系、模板继承、YAML/CSV 词包原子导入导出与智能体馆藏标签地图服务。"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import yaml
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, DocumentLifecycleStatus, OntologyReviewStatus
from app.documents.precheck import spec_diff_veto
from app.documents.tagging import TaxonomyTagSpec
from app.models.catalog import KbCatalog
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocument
from app.models.ontology import KbConcept, KbOntologyModule
from app.models.release import KbBinding
from app.services.access import record_audit_log
from app.services.vocabulary.tags import make_tag_concept_code
from app.utils.uuid_tools import generate_uuid7

TAXONOMY_MODULE_CODE = "taxonomy"
_LEXICON_SYNONYM_DIMENSION = "lexicon_synonym"
_NON_TAXONOMY_DIMENSIONS: frozenset[str] = frozenset({"lexicon_term", "lexicon_synonym"})
_CERTIFIED_STATUSES: tuple[str, ...] = (
    OntologyReviewStatus.ENFORCED.value,
    OntologyReviewStatus.APPROVED.value,
)
_CSV_LIST_SPLIT_PATTERN = re.compile(r"[|;；]+")
_CSV_COLUMNS: tuple[str, ...] = ("dimension", "canonical_name", "aliases", "description", "match_hints", "parent")


class _LineTrackingSafeLoader(yaml.SafeLoader):
    """在安全加载 YAML 时为每个映射节点记录 1-based 起始行号。"""


def _construct_mapping_with_line(
    loader: _LineTrackingSafeLoader,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict[Any, Any]:
    """构造映射字典并附加 ``__yaml_line__`` 行号元数据供逐行诊断使用。"""
    mapping = loader.construct_mapping(node, deep=deep)
    mapping["__yaml_line__"] = int(node.start_mark.line) + 1
    return mapping


_LineTrackingSafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_mapping_with_line,
)


@dataclass(slots=True)
class _ParsedPackageEntry:
    """词包解析后的单条规范化标签或同义词条目。"""

    line: int
    dimension: str
    canonical_name: str
    aliases: list[str]
    description: str
    match_hints: list[str]
    parent: str | None


async def resolve_kb_inherited_ids(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> list[str]:
    """读取知识库在 ``KbOntologyModule`` 中声明的同租户只读继承基础库标识列表。"""
    modules = list(
        (
            await db.execute(
                select(KbOntologyModule)
                .where(
                    KbOntologyModule.tenant_id == tenant_id,
                    KbOntologyModule.kb_id == kb_id,
                    or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                )
                .order_by(KbOntologyModule.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    ordered_modules = sorted(
        modules,
        key=lambda mod: (0 if mod.module_code == TAXONOMY_MODULE_CODE else 1, int(mod.id or 0)),
    )
    inherited: list[str] = []
    for mod in ordered_modules:
        for raw_id in mod.inherited_kb_ids_json or []:
            cleaned = str(raw_id).strip()
            if cleaned and cleaned != kb_id and cleaned not in inherited:
                inherited.append(cleaned)
    return inherited


async def _validate_inherited_kb_ids(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    inherited_kb_ids: Sequence[str],
) -> list[str]:
    """校验继承知识库列表：阻断自继承、直接环继承与跨租户引用。"""
    cleaned_ids: list[str] = []
    for raw_id in inherited_kb_ids:
        cleaned = str(raw_id).strip()
        if not cleaned:
            continue
        if cleaned == kb_id:
            raise CustomException(
                status_code=422,
                detail=f"知识库不能继承自身: kb_id={kb_id}",
                custom_code=42216,
            )
        if cleaned not in cleaned_ids:
            cleaned_ids.append(cleaned)

    for base_kb_id in cleaned_ids:
        same_tenant_catalog = (
            await db.execute(
                select(KbCatalog.id)
                .where(
                    KbCatalog.tenant_id == tenant_id,
                    KbCatalog.kb_id == base_kb_id,
                    or_(KbCatalog.is_deleted.is_(None), KbCatalog.is_deleted == 0),
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        same_tenant_concept = (
            await db.execute(
                select(KbConcept.id)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == base_kb_id,
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        same_tenant_module = (
            await db.execute(
                select(KbOntologyModule.id)
                .where(
                    KbOntologyModule.tenant_id == tenant_id,
                    KbOntologyModule.kb_id == base_kb_id,
                    or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        exists_in_same_tenant = any(val is not None for val in (same_tenant_catalog, same_tenant_concept, same_tenant_module))

        if not exists_in_same_tenant:
            other_tenant_catalog = (
                await db.execute(
                    select(KbCatalog.id)
                    .where(
                        KbCatalog.tenant_id != tenant_id,
                        KbCatalog.kb_id == base_kb_id,
                        or_(KbCatalog.is_deleted.is_(None), KbCatalog.is_deleted == 0),
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()
            other_tenant_concept = (
                await db.execute(
                    select(KbConcept.id)
                    .where(
                        KbConcept.tenant_id != tenant_id,
                        KbConcept.kb_id == base_kb_id,
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()
            other_tenant_module = (
                await db.execute(
                    select(KbOntologyModule.id)
                    .where(
                        KbOntologyModule.tenant_id != tenant_id,
                        KbOntologyModule.kb_id == base_kb_id,
                        or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                    )
                    .limit(1),
                )
            ).scalar_one_or_none()
            if any(val is not None for val in (other_tenant_catalog, other_tenant_concept, other_tenant_module)):
                raise CustomException(
                    status_code=403,
                    detail=f"禁止跨租户继承知识库模板: {base_kb_id}",
                    custom_code=40301,
                )

        base_parents = await resolve_kb_inherited_ids(db, tenant_id=tenant_id, kb_id=base_kb_id)
        if kb_id in base_parents:
            raise CustomException(
                status_code=422,
                detail=f"检测到循环模板继承: {kb_id} <-> {base_kb_id}",
                custom_code=42216,
            )

    return cleaned_ids


async def _upsert_taxonomy_module_inheritance(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    cleaned_ids: list[str],
) -> tuple[KbOntologyModule, list[str]]:
    """在当前事务内幂等更新或创建 ``module_code='taxonomy'`` 的继承配置记录。"""
    existing = (
        await db.execute(
            select(KbOntologyModule).where(
                KbOntologyModule.tenant_id == tenant_id,
                KbOntologyModule.kb_id == kb_id,
                KbOntologyModule.module_code == TAXONOMY_MODULE_CODE,
            ),
        )
    ).scalar_one_or_none()

    if existing is None:
        before_ids: list[str] = []
        mod = KbOntologyModule(
            module_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            module_code=TAXONOMY_MODULE_CODE,
            name="Taxonomy & Lexicon Module",
            description="知识库分类标签体系与受控词库只读继承配置",
            inherited_kb_ids_json=list(cleaned_ids),
            review_status=OntologyReviewStatus.ENFORCED.value,
            revision=1,
            is_deleted=0,
            status=1,
        )
        db.add(mod)
        await db.flush()
        return (mod, before_ids)

    before_ids = [str(item).strip() for item in (existing.inherited_kb_ids_json or []) if str(item).strip()]
    existing.inherited_kb_ids_json = list(cleaned_ids)
    existing.review_status = OntologyReviewStatus.ENFORCED.value
    existing.is_deleted = 0
    existing.status = 1
    existing.revision = int(existing.revision or 1) + 1
    existing.touch()
    await db.flush()
    return (existing, before_ids)


async def set_kb_inherited_ids(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    inherited_kb_ids: Sequence[str],
    actor: str = "admin",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """设置知识库的同租户公共基础模板库只读继承列表（拒绝自继承与跨租户引用并记审计）。"""
    cleaned_ids = await _validate_inherited_kb_ids(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        inherited_kb_ids=inherited_kb_ids,
    )
    mod, before_ids = await _upsert_taxonomy_module_inheritance(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        cleaned_ids=cleaned_ids,
    )
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command="set_kb_inherited_ids",
        actor=actor,
        resource_type="ontology_module",
        resource_uid=mod.module_uid,
        before_state={"inherited_kb_ids": before_ids},
        after_state={"inherited_kb_ids": cleaned_ids},
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "module_code": TAXONOMY_MODULE_CODE,
        "inherited_kb_ids": cleaned_ids,
        "revision": int(mod.revision),
    }


async def load_effective_taxonomy_pool(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> list[TaxonomyTagSpec]:
    """合并只读继承公共模板库与本库已生效（ENFORCED/APPROVED）标签定义（本库同名覆盖公共库）。"""
    inherited_ids = await resolve_kb_inherited_ids(db, tenant_id=tenant_id, kb_id=kb_id)
    ordered_kbs = [*inherited_ids, kb_id]
    merged: dict[tuple[str, str], TaxonomyTagSpec] = {}

    for source_kb_id in ordered_kbs:
        rows = list(
            (
                await db.execute(
                    select(KbConcept)
                    .where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == source_kb_id,
                        KbConcept.dimension.is_not(None),
                        KbConcept.dimension.not_in(sorted(_NON_TAXONOMY_DIMENSIONS)),
                        KbConcept.review_status.in_(_CERTIFIED_STATUSES),
                        KbConcept.merged_into_concept_uid.is_(None),
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                        or_(KbConcept.status.is_(None), KbConcept.status == 1),
                    )
                    .order_by(KbConcept.id.asc()),
                )
            )
            .scalars()
            .all(),
        )
        for row in rows:
            dim = str(row.dimension or "").strip()
            canonical = str(row.canonical_label or "").strip()
            if not dim or not canonical:
                continue
            attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
            aliases = tuple(dict.fromkeys(str(a).strip() for a in (row.aliases_json or []) if str(a).strip() and str(a).strip() != canonical))
            raw_hints = attrs.get("match_hints")
            match_hints = tuple(dict.fromkeys(str(h).strip() for h in raw_hints if str(h).strip())) if isinstance(raw_hints, list) else ()
            description = str(attrs.get("description") or "").strip()
            merged[(dim, canonical)] = TaxonomyTagSpec(
                dimension=dim,
                canonical_name=canonical,
                aliases=aliases,
                match_hints=match_hints,
                description=description,
            )

    return [merged[key] for key in sorted(merged.keys())]


def _parse_str_list_field(
    raw_value: Any,
    *,
    line: int,
    field: str,
    errors: list[dict[str, Any]],
) -> list[str]:
    """解析 YAML/CSV 中的列表字段并校验类型合法性。"""
    if raw_value is None or raw_value == "":
        return []
    if isinstance(raw_value, list):
        result: list[str] = []
        for item in raw_value:
            if not isinstance(item, (str, int, float)):
                errors.append({"line": line, "field": field, "reason": "列表元素必须为字符串"})
                continue
            cleaned = str(item).strip()
            if cleaned and cleaned not in result:
                result.append(cleaned)
        return result
    if isinstance(raw_value, str):
        return list(dict.fromkeys(part.strip() for part in _CSV_LIST_SPLIT_PATTERN.split(raw_value) if part.strip()))
    errors.append({"line": line, "field": field, "reason": f"{field} 必须为字符串列表或以 '|' 分隔的字符串"})
    return []


def _parse_yaml_package(
    content: str,
) -> tuple[list[_ParsedPackageEntry], list[str] | None, list[dict[str, Any]]]:
    """解析 YAML 格式词包并收集全部语法与结构诊断错误。"""
    errors: list[dict[str, Any]] = []
    entries: list[_ParsedPackageEntry] = []
    pkg_inherited: list[str] | None = None

    try:
        parsed = yaml.load(content, Loader=_LineTrackingSafeLoader)  # noqa: S506
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        line_no = int(mark.line) + 1 if mark is not None else 1
        errors.append({"line": line_no, "field": "yaml", "reason": f"YAML 语法解析失败: {exc}"})
        return (entries, pkg_inherited, errors)

    if not isinstance(parsed, dict):
        errors.append({"line": 1, "field": "root", "reason": "YAML 词包根节点必须为映射对象"})
        return (entries, pkg_inherited, errors)

    root_line = int(parsed.pop("__yaml_line__", 1) or 1)
    if "inherited_kb_ids" in parsed and parsed["inherited_kb_ids"] is not None:
        raw_inherited = parsed["inherited_kb_ids"]
        if not isinstance(raw_inherited, list):
            errors.append({"line": root_line, "field": "inherited_kb_ids", "reason": "inherited_kb_ids 必须为字符串数组"})
        else:
            pkg_inherited = [str(item).strip() for item in raw_inherited if str(item).strip()]

    def _consume_tag_item(raw_item: Any, *, default_dimension: str = "", section_field: str = "tags") -> None:
        if not isinstance(raw_item, dict):
            errors.append({"line": root_line, "field": section_field, "reason": "词条定义必须为映射对象"})
            return
        item = dict(raw_item)
        line = int(item.pop("__yaml_line__", root_line) or root_line)
        dim = str(item.get("dimension") or default_dimension or "").strip()
        canonical = str(item.get("canonical_name") or item.get("term") or item.get("name") or "").strip()
        aliases = _parse_str_list_field(item.get("aliases"), line=line, field="aliases", errors=errors)
        match_hints = _parse_str_list_field(item.get("match_hints"), line=line, field="match_hints", errors=errors)
        description = str(item.get("description") or "").strip() if item.get("description") is not None else ""
        raw_parent = item.get("parent")
        parent = str(raw_parent).strip() if raw_parent is not None and str(raw_parent).strip() else None
        entries.append(
            _ParsedPackageEntry(
                line=line,
                dimension=dim,
                canonical_name=canonical,
                aliases=aliases,
                description=description,
                match_hints=match_hints,
                parent=parent,
            ),
        )

    for key in ("tags", "concepts"):
        raw_section = parsed.get(key)
        if raw_section is None:
            continue
        if not isinstance(raw_section, list):
            errors.append({"line": root_line, "field": key, "reason": f"{key} 必须为对象数组"})
            continue
        for raw_item in raw_section:
            _consume_tag_item(raw_item, section_field=key)

    raw_dimensions = parsed.get("dimensions")
    if raw_dimensions is not None:
        if isinstance(raw_dimensions, dict):
            dims_copy = dict(raw_dimensions)
            dims_line = int(dims_copy.pop("__yaml_line__", root_line) or root_line)
            for dim_key, dim_items in dims_copy.items():
                if not isinstance(dim_items, list):
                    errors.append({"line": dims_line, "field": f"dimensions.{dim_key}", "reason": "维度下条目必须为数组"})
                    continue
                for raw_item in dim_items:
                    if isinstance(raw_item, str):
                        entries.append(
                            _ParsedPackageEntry(
                                line=dims_line,
                                dimension=str(dim_key).strip(),
                                canonical_name=raw_item.strip(),
                                aliases=[],
                                description="",
                                match_hints=[],
                                parent=None,
                            ),
                        )
                    else:
                        _consume_tag_item(raw_item, default_dimension=str(dim_key).strip(), section_field=f"dimensions.{dim_key}")
        elif isinstance(raw_dimensions, list):
            for raw_dim_block in raw_dimensions:
                if not isinstance(raw_dim_block, dict):
                    errors.append({"line": root_line, "field": "dimensions", "reason": "dimensions 数组元素必须为对象"})
                    continue
                block = dict(raw_dim_block)
                block_line = int(block.pop("__yaml_line__", root_line) or root_line)
                dim_name = str(block.get("dimension") or block.get("name") or "").strip()
                values = block.get("values") or block.get("tags") or block.get("items")
                if not isinstance(values, list):
                    errors.append({"line": block_line, "field": "dimensions", "reason": "维度块缺少 values/tags 数组"})
                    continue
                for raw_item in values:
                    if isinstance(raw_item, str):
                        entries.append(
                            _ParsedPackageEntry(
                                line=block_line,
                                dimension=dim_name,
                                canonical_name=raw_item.strip(),
                                aliases=[],
                                description="",
                                match_hints=[],
                                parent=None,
                            ),
                        )
                    else:
                        _consume_tag_item(raw_item, default_dimension=dim_name, section_field="dimensions")
        else:
            errors.append({"line": root_line, "field": "dimensions", "reason": "dimensions 必须为映射或数组"})

    raw_synonyms = parsed.get("synonyms")
    if raw_synonyms is not None:
        if not isinstance(raw_synonyms, list):
            errors.append({"line": root_line, "field": "synonyms", "reason": "synonyms 必须为对象数组"})
        else:
            for raw_item in raw_synonyms:
                _consume_tag_item(raw_item, default_dimension=_LEXICON_SYNONYM_DIMENSION, section_field="synonyms")

    return (entries, pkg_inherited, errors)


def _parse_csv_package(content: str) -> tuple[list[_ParsedPackageEntry], list[dict[str, Any]]]:
    """解析 CSV 格式词包并收集全部表头与逐行格式错误。"""
    errors: list[dict[str, Any]] = []
    entries: list[_ParsedPackageEntry] = []

    cleaned_content = content.lstrip("\ufeff")
    if not cleaned_content.strip():
        errors.append({"line": 1, "field": "csv", "reason": "CSV 内容不能为空"})
        return (entries, errors)

    reader = csv.DictReader(io.StringIO(cleaned_content))
    fieldnames = [str(col).strip() for col in (reader.fieldnames or []) if col is not None]
    if "dimension" not in fieldnames or "canonical_name" not in fieldnames:
        errors.append(
            {
                "line": 1,
                "field": "header",
                "reason": "CSV 表头必须包含 dimension 与 canonical_name 列",
            },
        )
        return (entries, errors)

    for line_no, raw_row in enumerate(reader, start=2):
        if raw_row is None:
            continue
        if None in raw_row:
            errors.append({"line": line_no, "field": "row", "reason": "该行列数超过表头定义"})
            continue
        normalized_row = {str(k).strip(): ("" if v is None else str(v).strip()) for k, v in raw_row.items() if k is not None}
        if not any(normalized_row.values()):
            continue

        dim = normalized_row.get("dimension", "")
        canonical = normalized_row.get("canonical_name", "")
        aliases = _parse_str_list_field(normalized_row.get("aliases", ""), line=line_no, field="aliases", errors=errors)
        match_hints = _parse_str_list_field(normalized_row.get("match_hints", ""), line=line_no, field="match_hints", errors=errors)
        description = normalized_row.get("description", "")
        parent_val = normalized_row.get("parent", "")
        entries.append(
            _ParsedPackageEntry(
                line=line_no,
                dimension=dim,
                canonical_name=canonical,
                aliases=aliases,
                description=description,
                match_hints=match_hints,
                parent=parent_val or None,
            ),
        )

    return (entries, errors)


def _validate_package_entries(
    entries: Sequence[_ParsedPackageEntry],
    errors: list[dict[str, Any]],
) -> None:
    """在写入任何数据库行之前全量校验词包字段完整性与 Spec-Diff Veto 护栏。"""
    for entry in entries:
        if not entry.dimension:
            errors.append({"line": entry.line, "field": "dimension", "reason": "dimension 不能为空"})
        elif len(entry.dimension) > 32:
            errors.append({"line": entry.line, "field": "dimension", "reason": "dimension 长度不能超过 32 字符"})

        if not entry.canonical_name:
            errors.append({"line": entry.line, "field": "canonical_name", "reason": "canonical_name 不能为空"})
        elif len(entry.canonical_name) > 128:
            errors.append({"line": entry.line, "field": "canonical_name", "reason": "canonical_name 长度不能超过 128 字符"})

        for alias in entry.aliases:
            if len(alias) > 128:
                errors.append({"line": entry.line, "field": "aliases", "reason": f"别名长度超过 128 字符: {alias[:32]}"})
                continue
            if entry.canonical_name and spec_diff_veto(entry.canonical_name, alias):
                errors.append(
                    {
                        "line": entry.line,
                        "field": "aliases",
                        "reason": f"Spec-Diff Veto 拒绝冲突别名: '{entry.canonical_name}' vs '{alias}'",
                    },
                )


def _deduplicate_entries(entries: Sequence[_ParsedPackageEntry]) -> list[_ParsedPackageEntry]:
    """合并同一词包内重复出现的 (dimension, canonical_name) 定义，保持确定性顺序。"""
    by_key: dict[tuple[str, str], _ParsedPackageEntry] = {}
    ordered_keys: list[tuple[str, str]] = []
    for entry in entries:
        key = (entry.dimension, entry.canonical_name)
        clean_aliases = list(dict.fromkeys(a for a in entry.aliases if a and a != entry.canonical_name))
        clean_hints = list(dict.fromkeys(h for h in entry.match_hints if h))
        existing = by_key.get(key)
        if existing is None:
            by_key[key] = _ParsedPackageEntry(
                line=entry.line,
                dimension=entry.dimension,
                canonical_name=entry.canonical_name,
                aliases=clean_aliases,
                description=entry.description,
                match_hints=clean_hints,
                parent=entry.parent,
            )
            ordered_keys.append(key)
        else:
            existing.aliases = list(dict.fromkeys([*existing.aliases, *clean_aliases]))
            existing.match_hints = list(dict.fromkeys([*existing.match_hints, *clean_hints]))
            if entry.description:
                existing.description = entry.description
            if entry.parent:
                existing.parent = entry.parent
    return [by_key[key] for key in ordered_keys]


async def import_lexicon_package(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    fmt: str,
    content: str,
    inherited_kb_ids: Sequence[str] | None = None,
    actor: str = "admin",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """以全量校验与原子事务方式幂等导入 YAML 或 CSV 分类标签与同义词词包。

    任意行存在格式错误或违反 ``spec_diff_veto`` 时，零写入回滚并抛出 422（``custom_code=42215``），
    在 ``data.errors`` 中逐行返回 ``{line, field, reason}`` 诊断明细。
    """
    fmt_norm = fmt.strip().lower()
    if fmt_norm not in {"yaml", "yml", "csv"}:
        raise CustomException(
            status_code=422,
            detail=f"不支持的词包格式: {fmt}（仅支持 yaml / csv）",
            custom_code=42215,
            data={"errors": [{"line": 1, "field": "format", "reason": f"不支持的词包格式: {fmt}"}]},
        )

    pkg_inherited: list[str] | None = None
    if fmt_norm in {"yaml", "yml"}:
        parsed_entries, pkg_inherited, errors = _parse_yaml_package(content)
        canonical_fmt = "yaml"
    else:
        parsed_entries, errors = _parse_csv_package(content)
        canonical_fmt = "csv"

    _validate_package_entries(parsed_entries, errors)

    effective_inherited_input: Sequence[str] | None = inherited_kb_ids if inherited_kb_ids is not None else pkg_inherited
    if effective_inherited_input is not None:
        for raw_id in effective_inherited_input:
            if str(raw_id).strip() == kb_id:
                errors.append({"line": 1, "field": "inherited_kb_ids", "reason": f"知识库不能继承自身: {kb_id}"})

    if errors:
        await db.rollback()
        raise CustomException(
            status_code=422,
            detail=f"词包校验失败，共 {len(errors)} 处错误，整批已原子回滚",
            custom_code=42215,
            data={"errors": errors},
        )

    validated_inherited_ids: list[str] | None = None
    if effective_inherited_input is not None:
        validated_inherited_ids = await _validate_inherited_kb_ids(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            inherited_kb_ids=effective_inherited_input,
        )

    deduped_entries = _deduplicate_entries(parsed_entries)

    existing_rows = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    by_dim_label: dict[tuple[str, str], KbConcept] = {(str(row.dimension or ""), row.canonical_label): row for row in existing_rows}
    by_code: dict[str, KbConcept] = {row.concept_code: row for row in existing_rows}

    created = 0
    updated = 0
    unchanged = 0
    touched_rows: list[tuple[_ParsedPackageEntry, KbConcept]] = []

    for entry in deduped_entries:
        concept_code = make_tag_concept_code(entry.dimension, entry.canonical_name)
        existing = by_dim_label.get((entry.dimension, entry.canonical_name)) or by_code.get(concept_code)

        target_attrs: dict[str, Any] = {}
        if existing is not None and isinstance(existing.attributes_schema_json, dict):
            target_attrs = dict(existing.attributes_schema_json)
        if entry.description:
            target_attrs["description"] = entry.description
        elif "description" in target_attrs and not entry.description:
            target_attrs.pop("description", None)
        if entry.match_hints:
            target_attrs["match_hints"] = list(entry.match_hints)
        elif "match_hints" in target_attrs and not entry.match_hints:
            target_attrs.pop("match_hints", None)

        if existing is None:
            row = KbConcept(
                concept_uid=generate_uuid7(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                concept_code=concept_code,
                canonical_label=entry.canonical_name,
                dimension=entry.dimension,
                aliases_json=list(entry.aliases),
                doc_freq=1,
                module_code=TAXONOMY_MODULE_CODE if entry.dimension != _LEXICON_SYNONYM_DIMENSION else "lexicon",
                relation_kind=ConceptRelationType.IS_A.value,
                attributes_schema_json=target_attrs,
                review_status=OntologyReviewStatus.ENFORCED.value,
                is_deleted=0,
                status=1,
            )
            db.add(row)
            by_dim_label[(entry.dimension, entry.canonical_name)] = row
            by_code[concept_code] = row
            touched_rows.append((entry, row))
            created += 1
        else:
            changed = False
            if existing.canonical_label != entry.canonical_name:
                existing.canonical_label = entry.canonical_name
                changed = True
            if existing.dimension != entry.dimension:
                existing.dimension = entry.dimension
                changed = True
            if list(existing.aliases_json or []) != list(entry.aliases):
                existing.aliases_json = list(entry.aliases)
                changed = True
            if dict(existing.attributes_schema_json or {}) != target_attrs:
                existing.attributes_schema_json = target_attrs
                changed = True
            if existing.review_status != OntologyReviewStatus.ENFORCED.value:
                existing.review_status = OntologyReviewStatus.ENFORCED.value
                changed = True
            if existing.merged_into_concept_uid is not None:
                existing.merged_into_concept_uid = None
                changed = True
            if existing.is_deleted not in (None, 0):
                existing.is_deleted = 0
                changed = True
            if existing.status not in (None, 1):
                existing.status = 1
                changed = True

            if changed:
                existing.touch()
                updated += 1
            else:
                unchanged += 1
            touched_rows.append((entry, existing))

    await db.flush()

    # 第二遍解析同维度 parent 引用
    for entry, row in touched_rows:
        target_parent_uid: str | None = None
        if entry.parent:
            parent_row = by_dim_label.get((entry.dimension, entry.parent))
            if parent_row is not None and parent_row.concept_uid != row.concept_uid:
                target_parent_uid = parent_row.concept_uid
        if row.parent_concept_uid != target_parent_uid:
            row.parent_concept_uid = target_parent_uid
            row.touch()

    if validated_inherited_ids is not None:
        await _upsert_taxonomy_module_inheritance(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            cleaned_ids=validated_inherited_ids,
        )
        final_inherited_ids = list(validated_inherited_ids)
    else:
        final_inherited_ids = await resolve_kb_inherited_ids(db, tenant_id=tenant_id, kb_id=kb_id)

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command="import_lexicon_package",
        actor=actor,
        resource_type="lexicon_package",
        resource_uid=f"{tenant_id}:{kb_id}",
        after_state={
            "format": canonical_fmt,
            "created": created,
            "updated": updated,
            "unchanged": unchanged,
            "total": len(deduped_entries),
            "inherited_kb_ids": final_inherited_ids,
        },
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "format": canonical_fmt,
        "created": created,
        "updated": updated,
        "unchanged": unchanged,
        "total": len(deduped_entries),
        "inherited_kb_ids": final_inherited_ids,
    }


async def export_lexicon_package(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    fmt: str = "yaml",
    include_inherited: bool = False,
) -> dict[str, Any]:
    """将知识库已生效（ENFORCED/APPROVED）分类标签与受控同义词确定性导出为 YAML 或 CSV。"""
    fmt_norm = fmt.strip().lower()
    if fmt_norm not in {"yaml", "yml", "csv"}:
        raise CustomException(
            status_code=422,
            detail=f"不支持的导出格式: {fmt}（仅支持 yaml / csv）",
            custom_code=42215,
        )

    inherited_ids = await resolve_kb_inherited_ids(db, tenant_id=tenant_id, kb_id=kb_id)
    source_kbs = [*inherited_ids, kb_id] if include_inherited else [kb_id]

    uid_to_label: dict[str, str] = {}
    merged: dict[tuple[str, str], dict[str, Any]] = {}

    for source_kb_id in source_kbs:
        rows = list(
            (
                await db.execute(
                    select(KbConcept)
                    .where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == source_kb_id,
                        KbConcept.dimension.is_not(None),
                        KbConcept.dimension != "lexicon_term",
                        KbConcept.review_status.in_(_CERTIFIED_STATUSES),
                        KbConcept.merged_into_concept_uid.is_(None),
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                        or_(KbConcept.status.is_(None), KbConcept.status == 1),
                    )
                    .order_by(KbConcept.id.asc()),
                )
            )
            .scalars()
            .all(),
        )
        for row in rows:
            uid_to_label[row.concept_uid] = row.canonical_label
        for row in rows:
            dim = str(row.dimension or "").strip()
            canonical = str(row.canonical_label or "").strip()
            if not dim or not canonical:
                continue
            attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
            aliases = list(dict.fromkeys(str(a).strip() for a in (row.aliases_json or []) if str(a).strip() and str(a).strip() != canonical))
            raw_hints = attrs.get("match_hints")
            match_hints = list(dict.fromkeys(str(h).strip() for h in raw_hints if str(h).strip())) if isinstance(raw_hints, list) else []
            description = str(attrs.get("description") or "").strip()
            merged[(dim, canonical)] = {
                "dimension": dim,
                "canonical_name": canonical,
                "aliases": aliases,
                "description": description,
                "match_hints": match_hints,
                "parent_uid": row.parent_concept_uid,
            }

    ordered_items: list[dict[str, Any]] = []
    for key in sorted(merged.keys()):
        item = merged[key]
        parent_uid = item.pop("parent_uid", None)
        item["parent"] = uid_to_label.get(str(parent_uid)) if parent_uid else None
        ordered_items.append(item)

    tag_items = [item for item in ordered_items if item["dimension"] != _LEXICON_SYNONYM_DIMENSION]
    synonym_items = [item for item in ordered_items if item["dimension"] == _LEXICON_SYNONYM_DIMENSION]

    if fmt_norm == "csv":
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(_CSV_COLUMNS), lineterminator="\n")
        writer.writeheader()
        for item in [*tag_items, *synonym_items]:
            writer.writerow(
                {
                    "dimension": item["dimension"],
                    "canonical_name": item["canonical_name"],
                    "aliases": "|".join(item["aliases"]),
                    "description": item["description"],
                    "match_hints": "|".join(item["match_hints"]),
                    "parent": item["parent"] or "",
                },
            )
        rendered = buf.getvalue()
        canonical_fmt = "csv"
    else:
        payload: dict[str, Any] = {
            "version": 1,
            "inherited_kb_ids": inherited_ids,
            "tags": [
                {
                    "dimension": item["dimension"],
                    "canonical_name": item["canonical_name"],
                    "aliases": item["aliases"],
                    "description": item["description"],
                    "match_hints": item["match_hints"],
                    "parent": item["parent"],
                }
                for item in tag_items
            ],
            "synonyms": [
                {
                    "canonical_name": item["canonical_name"],
                    "aliases": item["aliases"],
                    "description": item["description"],
                }
                for item in synonym_items
            ],
        }
        rendered = yaml.safe_dump(payload, allow_unicode=True, sort_keys=False)
        canonical_fmt = "yaml"

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "format": canonical_fmt,
        "include_inherited": bool(include_inherited),
        "inherited_kb_ids": inherited_ids,
        "tag_count": len(tag_items),
        "synonym_count": len(synonym_items),
        "content": rendered,
    }


async def build_kb_taxonomy_summary(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    top_values_per_dim: int = 10,
    max_dimensions: int = 12,
) -> dict[str, Any]:
    """构建知识库有界『馆藏标签地图』摘要（严格按当前生效可见文档计数并截断溢出）。"""
    safe_top_values = max(1, int(top_values_per_dim))
    safe_max_dims = max(1, int(max_dimensions))

    active_generation = (
        await db.execute(
            select(KbBinding.active_generation).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
                or_(KbBinding.is_deleted.is_(None), KbBinding.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()

    ptr_stmt = (
        select(
            KbActivePointer.doc_uid,
            KbActivePointer.active_build_uid,
            KbActivePointer.generation,
        )
        .join(
            KbDocument,
            (KbDocument.tenant_id == KbActivePointer.tenant_id) & (KbDocument.kb_id == KbActivePointer.kb_id) & (KbDocument.doc_uid == KbActivePointer.doc_uid),
        )
        .where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
            KbDocument.active_version > 0,
            or_(KbDocument.is_deleted.is_(None), KbDocument.is_deleted == 0),
            or_(KbActivePointer.is_deleted.is_(None), KbActivePointer.is_deleted == 0),
        )
    )
    if active_generation is not None:
        ptr_stmt = ptr_stmt.where(KbActivePointer.generation == int(active_generation))
    else:
        ptr_stmt = ptr_stmt.order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())

    active_doc_builds: dict[str, str] = {}
    for doc_uid, active_build_uid, _gen in (await db.execute(ptr_stmt)).all():
        d_uid = str(doc_uid)
        b_uid = str(active_build_uid or "").strip()
        if d_uid not in active_doc_builds and b_uid:
            active_doc_builds[d_uid] = b_uid

    active_doc_count = len(active_doc_builds)
    dim_value_docs: dict[str, dict[str, set[str]]] = {}

    if active_doc_builds:
        active_build_uids = sorted(set(active_doc_builds.values()))
        evidence_rows = (
            await db.execute(
                select(KbChunkEvidence.doc_uid, KbChunkEvidence.build_uid, KbChunkEvidence.tag_facets_json).where(
                    KbChunkEvidence.tenant_id == tenant_id,
                    KbChunkEvidence.kb_id == kb_id,
                    KbChunkEvidence.build_uid.in_(active_build_uids),
                ),
            )
        ).all()
        for doc_uid, build_uid, raw_facets in evidence_rows:
            d_uid = str(doc_uid)
            if active_doc_builds.get(d_uid) != str(build_uid):
                continue
            if not isinstance(raw_facets, list):
                continue
            for raw_facet in raw_facets:
                cleaned = str(raw_facet).strip()
                if ":" not in cleaned:
                    continue
                dim, val = cleaned.split(":", 1)
                clean_dim = dim.strip()
                clean_val = val.strip()
                if not clean_dim or not clean_val:
                    continue
                dim_value_docs.setdefault(clean_dim, {}).setdefault(clean_val, set()).add(d_uid)

    configured_pool = await load_effective_taxonomy_pool(db, tenant_id=tenant_id, kb_id=kb_id)
    for spec in configured_pool:
        dim_value_docs.setdefault(spec.dimension, {}).setdefault(spec.canonical_name, set())

    ranked_dims: list[tuple[int, int, str, list[tuple[str, int]]]] = []
    for dim_name, val_map in dim_value_docs.items():
        value_counts = sorted(
            ((val_name, len(doc_set)) for val_name, doc_set in val_map.items()),
            key=lambda pair: (-pair[1], pair[0]),
        )
        dim_doc_union: set[str] = set()
        for doc_set in val_map.values():
            dim_doc_union.update(doc_set)
        ranked_dims.append((len(dim_doc_union), len(value_counts), dim_name, value_counts))

    ranked_dims.sort(key=lambda item: (-item[0], -item[1], item[2]))
    total_dimensions = len(ranked_dims)
    kept_dims = ranked_dims[:safe_max_dims]
    overflow_dimension_count = max(0, total_dimensions - len(kept_dims))

    dimensions_out: list[dict[str, Any]] = []
    for _cov, total_values, dim_name, value_counts in kept_dims:
        kept_values = value_counts[:safe_top_values]
        overflow_value_count = max(0, total_values - len(kept_values))
        dimensions_out.append(
            {
                "dimension": dim_name,
                "total_values": total_values,
                "overflow_value_count": overflow_value_count,
                "values": [
                    {
                        "value": val_name,
                        "facet": f"{dim_name}:{val_name}",
                        "doc_count": doc_cnt,
                    }
                    for val_name, doc_cnt in kept_values
                ],
            },
        )

    return {
        "kb_id": kb_id,
        "active_doc_count": active_doc_count,
        "total_dimensions": total_dimensions,
        "overflow_dimension_count": overflow_dimension_count,
        "dimensions": dimensions_out,
    }


__all__ = [
    "TAXONOMY_MODULE_CODE",
    "build_kb_taxonomy_summary",
    "export_lexicon_package",
    "import_lexicon_package",
    "load_effective_taxonomy_pool",
    "resolve_kb_inherited_ids",
    "set_kb_inherited_ids",
]
