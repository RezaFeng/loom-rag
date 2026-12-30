# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:18:00
# @Author  : yangyuexiong
# @File    : packages.py
"""知识库可配置标签体系、模板继承、YAML/CSV 词包原子导入导出与智能体馆藏标签地图服务。"""

from __future__ import annotations

import asyncio
import csv
import io
import re
import time
from collections import OrderedDict, defaultdict, deque
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

import yaml
from sqlalchemy import and_, func, insert, or_, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, DocumentLifecycleStatus, OntologyReviewStatus
from app.documents.precheck import spec_diff_veto
from app.documents.tagging import TaxonomyTagSpec
from app.models.base import shanghai_now
from app.models.catalog import KbCatalog
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocBuild, KbDocument
from app.models.ontology import KbConcept, KbOntologyModule
from app.models.release import KbBinding
from app.ontology.hierarchy import VALID_HIERARCHY_RELATIONS, ConceptNode
from app.services.access import record_audit_log
from app.services.vocabulary.tags import make_tag_concept_code
from app.utils.uuid_tools import generate_uuid7

TAXONOMY_MODULE_CODE = "taxonomy"
_LEXICON_SYNONYM_DIMENSION = "lexicon_synonym"
_LEXICON_TERM_DIMENSION = "lexicon_term"
_NON_TAXONOMY_DIMENSIONS: frozenset[str] = frozenset({"lexicon_term", "lexicon_synonym"})
_CERTIFIED_STATUSES: tuple[str, ...] = (
    OntologyReviewStatus.ENFORCED.value,
    OntologyReviewStatus.APPROVED.value,
)
_ADVISORY_STATUSES: tuple[str, ...] = (
    OntologyReviewStatus.ENFORCED.value,
    OntologyReviewStatus.APPROVED.value,
    OntologyReviewStatus.ADVISORY.value,
)
_CSV_LIST_SPLIT_PATTERN = re.compile(r"[|;；]+")
_CSV_COLUMNS: tuple[str, ...] = ("dimension", "canonical_name", "aliases", "description", "match_hints", "parent")

_VOCAB_CACHE_MAX_SIZE = 256


def _is_ascii_alnum(ch: str) -> bool:
    """判断单个字符是否为 ASCII 小写字母或数字（用于纯英文术语词边界判定）。"""
    return ("a" <= ch <= "z") or ("0" <= ch <= "9")


class AhoCorasickAutomaton[T]:
    """轻量级纯 Python Aho-Corasick 多模式匹配自动机（支持 Unicode/CJK 与可选 ASCII 词边界）。"""

    __slots__ = ("_built", "_fail", "_next", "_out")

    def __init__(self) -> None:
        """初始化空的 Aho-Corasick 字典树与失配链接表。"""
        self._next: list[dict[str, int]] = [{}]
        self._fail: list[int] = [0]
        self._out: list[list[tuple[str, bool, T]]] = [[]]
        self._built: bool = False

    def add_pattern(self, pattern: str, payload: T) -> None:
        """向字典树追加一条模式串及其关联载荷（内部按小写存储）。"""
        needle = pattern.strip().lower()
        if not needle:
            return
        state = 0
        for ch in needle:
            nxt = self._next[state].get(ch)
            if nxt is None:
                nxt = len(self._next)
                self._next[state][ch] = nxt
                self._next.append({})
                self._fail.append(0)
                self._out.append([])
            state = nxt
        is_ascii_word = needle.isascii() and needle.isalnum()
        self._out[state].append((needle, is_ascii_word, payload))
        self._built = False

    def build(self) -> None:
        """通过 BFS 构建失配转移链接并合并输出表。"""
        if self._built:
            return
        queue: deque[int] = deque()
        for child in self._next[0].values():
            self._fail[child] = 0
            queue.append(child)
        while queue:
            curr = queue.popleft()
            for ch, nxt in self._next[curr].items():
                queue.append(nxt)
                fail_state = self._fail[curr]
                while fail_state != 0 and ch not in self._next[fail_state]:
                    fail_state = self._fail[fail_state]
                target = self._next[fail_state].get(ch, 0)
                self._fail[nxt] = target
                if self._out[target]:
                    self._out[nxt].extend(self._out[target])
        self._built = True

    def iter_matches(
        self,
        text_lower: str,
        *,
        ascii_word_boundary: bool = False,
    ) -> Iterator[tuple[int, int, str, T]]:
        """在已小写化的文本上单遍扫描所有命中项，产出 (start, end, pattern_lower, payload)。"""
        if not self._built:
            self.build()
        if not text_lower or not self._next[0]:
            return
        text_len = len(text_lower)
        state = 0
        next_table = self._next
        fail_table = self._fail
        out_table = self._out
        for idx, ch in enumerate(text_lower):
            while state != 0 and ch not in next_table[state]:
                state = fail_table[state]
            state = next_table[state].get(ch, 0)
            outputs = out_table[state]
            if not outputs:
                continue
            end = idx + 1
            for needle, is_ascii_word, payload in outputs:
                start = end - len(needle)
                if ascii_word_boundary and is_ascii_word:
                    if start > 0 and _is_ascii_alnum(text_lower[start - 1]):
                        continue
                    if end < text_len and _is_ascii_alnum(text_lower[end]):
                        continue
                yield (start, end, needle, payload)


@dataclass(frozen=True, slots=True)
class CompiledConceptEntry:
    """不可变概念词条快照（脱离数据库会话，安全驻留水位缓存）。"""

    id: int
    concept_uid: str
    kb_id: str
    concept_code: str
    canonical_label: str
    parent_concept_uid: str | None
    relation_kind: str
    dimension: str | None
    aliases: tuple[str, ...]
    merged_into_concept_uid: str | None
    review_status: str
    doc_freq: int
    description: str
    definition: str
    match_hints: tuple[str, ...]
    source_doc_uid: str | None


@dataclass(frozen=True, slots=True)
class CompiledVocabulary:
    """按 (tenant_id, kb_id) 水位校验缓存的编译期词库与概念层级快照。"""

    tenant_id: str
    kb_id: str
    target_kb_ids: tuple[str, ...]
    include_advisory: bool
    watermark: tuple[int, str | None, int]
    concepts: tuple[CompiledConceptEntry, ...]
    concept_nodes: tuple[ConceptNode, ...]
    parent_map: dict[str, str | None]
    children_map: dict[str, tuple[str, ...]]
    merged_lexicon_entries: tuple[CompiledConceptEntry, ...]
    synonym_map: dict[str, tuple[str, ...]]
    certified_terms: tuple[dict[str, Any], ...]
    certified_term_automaton: AhoCorasickAutomaton[tuple[int, str]]
    taxonomy_pool: tuple[TaxonomyTagSpec, ...]


_INHERITED_KB_CACHE: OrderedDict[tuple[int, str, str], tuple[tuple[int, str | None, int], tuple[str, ...]]] = OrderedDict()
_COMPILED_VOCAB_CACHE: OrderedDict[tuple[int, str, str, tuple[str, ...], bool], CompiledVocabulary] = OrderedDict()


def _session_engine_key(db: AsyncSession) -> int:
    """返回当前会话底层数据库引擎的对象标识，隔离不同测试库与生产连接池缓存。"""
    bind = db.get_bind()
    engine = getattr(bind, "engine", bind)
    return id(engine)


def _watermark_str(value: Any) -> str | None:
    """将聚合查询返回的 MAX(update_time) 规范化为稳定字符串以便精确比较。"""
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return str(value.isoformat())
    return str(value)


def _lru_put(cache: OrderedDict[Any, Any], key: Any, value: Any) -> None:
    """向有界 OrderedDict LRU 缓存写入并淘汰最久未访问条目。"""
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > _VOCAB_CACHE_MAX_SIZE:
        cache.popitem(last=False)


def _compile_vocabulary_snapshot(
    *,
    tenant_id: str,
    kb_id: str,
    target_kb_ids: tuple[str, ...],
    include_advisory: bool,
    watermark: tuple[int, str | None, int],
    rows: Sequence[KbConcept],
) -> CompiledVocabulary:
    """在纯内存中构建概念层级父子映射、预否决同义词图、受控术语自动机与有效分类标签池。"""
    kb_rank = {kid: idx for idx, kid in enumerate(target_kb_ids)}
    allowed_lex_statuses = set(_ADVISORY_STATUSES if include_advisory else _CERTIFIED_STATUSES)
    certified_status_set = set(_CERTIFIED_STATUSES)

    entries_by_kb: dict[str, list[CompiledConceptEntry]] = {kid: [] for kid in target_kb_ids}
    local_concepts: list[CompiledConceptEntry] = []

    for row in rows:
        attrs = row.attributes_schema_json if isinstance(row.attributes_schema_json, dict) else {}
        aliases = tuple(str(a).strip() for a in (row.aliases_json or []) if str(a).strip())
        raw_hints = attrs.get("match_hints")
        match_hints = tuple(dict.fromkeys(str(h).strip() for h in raw_hints if str(h).strip())) if isinstance(raw_hints, list) else ()
        entry = CompiledConceptEntry(
            id=int(row.id),
            concept_uid=str(row.concept_uid),
            kb_id=str(row.kb_id),
            concept_code=str(row.concept_code),
            canonical_label=str(row.canonical_label or "").strip(),
            parent_concept_uid=row.parent_concept_uid,
            relation_kind=str(row.relation_kind),
            dimension=str(row.dimension).strip() if row.dimension is not None and str(row.dimension).strip() else None,
            aliases=aliases,
            merged_into_concept_uid=row.merged_into_concept_uid,
            review_status=str(row.review_status or ""),
            doc_freq=int(row.doc_freq or 0),
            description=str(attrs.get("description") or "").strip(),
            definition=str(attrs.get("description") or attrs.get("definition") or "").strip(),
            match_hints=match_hints,
            source_doc_uid=row.source_doc_uid,
        )
        if entry.kb_id in entries_by_kb:
            entries_by_kb[entry.kb_id].append(entry)
        if entry.kb_id == kb_id:
            local_concepts.append(entry)

    # 1. 本地概念层级父子映射（O(N)）
    concept_nodes = tuple(
        ConceptNode(
            concept_uid=item.concept_uid,
            name=item.canonical_label,
            parent_concept_uid=item.parent_concept_uid,
            relation_kind=item.relation_kind,
        )
        for item in local_concepts
    )
    parent_map: dict[str, str | None] = {}
    children_lists: dict[str, list[str]] = defaultdict(list)
    seen_edges: set[tuple[str, str]] = set()
    for node in concept_nodes:
        if node.relation_kind in VALID_HIERARCHY_RELATIONS:
            parent_map[node.concept_uid] = node.parent_concept_uid
            if node.parent_concept_uid is not None:
                edge = (node.parent_concept_uid, node.concept_uid)
                if edge not in seen_edges:
                    seen_edges.add(edge)
                    children_lists[node.parent_concept_uid].append(node.concept_uid)
        else:
            parent_map.setdefault(node.concept_uid, None)
    children_map: dict[str, tuple[str, ...]] = {uid: tuple(kids) for uid, kids in children_lists.items()}

    # 2. 按 base -> local 顺序合并受控词库与有效分类标签池
    merged_lexicon: dict[tuple[str, str], CompiledConceptEntry] = {}
    merged_taxonomy: dict[tuple[str, str], TaxonomyTagSpec] = {}
    active_status_by_id = {int(row.id): (row.status is None or row.status == 1) for row in rows}

    for target_kb in sorted(target_kb_ids, key=lambda kid: kb_rank[kid]):
        kb_entries = entries_by_kb.get(target_kb, [])
        lex_ordered = sorted(kb_entries, key=lambda item: (-item.doc_freq, item.id))
        for item in lex_ordered:
            if not active_status_by_id.get(item.id, True):
                continue
            if item.dimension is None or not item.canonical_label:
                continue
            if item.review_status in allowed_lex_statuses:
                merged_lexicon[(item.dimension, item.canonical_label)] = item

        for item in kb_entries:
            if not active_status_by_id.get(item.id, True):
                continue
            if (
                item.dimension is not None
                and item.dimension not in _NON_TAXONOMY_DIMENSIONS
                and item.review_status in certified_status_set
                and item.merged_into_concept_uid is None
                and item.canonical_label
            ):
                clean_aliases = tuple(dict.fromkeys(a for a in item.aliases if a and a != item.canonical_label))
                merged_taxonomy[(item.dimension, item.canonical_label)] = TaxonomyTagSpec(
                    dimension=item.dimension,
                    canonical_name=item.canonical_label,
                    aliases=clean_aliases,
                    match_hints=item.match_hints,
                    description=item.description,
                )

    merged_entries = tuple(merged_lexicon.values())

    # 3. 预构建经 spec_diff_veto 校验的双向同义词映射表
    by_uid: dict[str, CompiledConceptEntry] = {item.concept_uid: item for item in merged_entries}
    syn_lists: dict[str, list[str]] = {}
    for item in merged_entries:
        canonical = item.canonical_label
        if not canonical:
            continue
        group_terms: list[str] = [canonical]
        for alias in item.aliases:
            if alias and alias not in group_terms and not spec_diff_veto(canonical, alias):
                group_terms.append(alias)
        if item.merged_into_concept_uid is not None:
            target_entry = by_uid.get(item.merged_into_concept_uid)
            if target_entry is not None:
                target_name = target_entry.canonical_label
                if target_name and target_name not in group_terms and not spec_diff_veto(canonical, target_name):
                    group_terms.append(target_name)
        if len(group_terms) < 2:
            continue
        for src in group_terms:
            for dst in group_terms:
                if src != dst and not spec_diff_veto(src, dst):
                    bucket = syn_lists.setdefault(src, [])
                    if dst not in bucket:
                        bucket.append(dst)
    synonym_map: dict[str, tuple[str, ...]] = {src: tuple(dsts) for src, dsts in syn_lists.items()}

    # 4. 预构建受控术语表与 Aho-Corasick 自动机（用于查询期 O(|query|) 术语匹配）
    certified_terms_list: list[dict[str, Any]] = []
    certified_automaton: AhoCorasickAutomaton[tuple[int, str]] = AhoCorasickAutomaton()
    seen_canonical: set[str] = set()
    for item in merged_entries:
        if item.review_status not in certified_status_set:
            continue
        canonical = item.canonical_label
        if not canonical or canonical in seen_canonical:
            continue
        term_aliases = [a for a in item.aliases if a and a != canonical]
        if not term_aliases and not item.definition and item.dimension == _LEXICON_TERM_DIMENSION:
            continue
        seen_canonical.add(canonical)
        term_idx = len(certified_terms_list)
        certified_terms_list.append(
            {
                "concept_uid": item.concept_uid,
                "canonical_name": canonical,
                "aliases": term_aliases,
                "dimension": str(item.dimension or ""),
                "definition": item.definition,
                "source_kb_id": item.kb_id,
            },
        )
        for token in (canonical, *term_aliases):
            certified_automaton.add_pattern(token, (term_idx, token))
    certified_automaton.build()

    taxonomy_pool = tuple(merged_taxonomy[key] for key in sorted(merged_taxonomy.keys()))

    return CompiledVocabulary(
        tenant_id=tenant_id,
        kb_id=kb_id,
        target_kb_ids=target_kb_ids,
        include_advisory=include_advisory,
        watermark=watermark,
        concepts=tuple(local_concepts),
        concept_nodes=concept_nodes,
        parent_map=parent_map,
        children_map=children_map,
        merged_lexicon_entries=merged_entries,
        synonym_map=synonym_map,
        certified_terms=tuple(certified_terms_list),
        certified_term_automaton=certified_automaton,
        taxonomy_pool=taxonomy_pool,
    )


async def get_compiled_vocabulary(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    inherited_kb_ids: Sequence[str] | None = None,
    include_advisory: bool = False,
) -> CompiledVocabulary:
    """获取按 (tenant_id, kb_id) 水位 (COUNT(*), MAX(update_time), MAX(id)) 校验的编译期词库快照。"""
    resolved_inherited = (
        await resolve_kb_inherited_ids(db, tenant_id=tenant_id, kb_id=kb_id)
        if inherited_kb_ids is None
        else [str(kid).strip() for kid in inherited_kb_ids if str(kid).strip() and str(kid).strip() != kb_id]
    )
    target_kb_ids = tuple(dict.fromkeys([*resolved_inherited, kb_id]))

    wm_row = (
        await db.execute(
            select(
                func.count(KbConcept.id),
                func.max(KbConcept.update_time),
                func.coalesce(func.max(KbConcept.id), 0),
            ).where(
                KbConcept.tenant_id == tenant_id,
                KbConcept.kb_id.in_(list(target_kb_ids)),
            ),
        )
    ).one()
    watermark = (int(wm_row[0] or 0), _watermark_str(wm_row[1]), int(wm_row[2] or 0))

    cache_key = (_session_engine_key(db), tenant_id, kb_id, target_kb_ids, bool(include_advisory))
    cached = _COMPILED_VOCAB_CACHE.get(cache_key)
    if cached is not None and cached.watermark == watermark:
        _COMPILED_VOCAB_CACHE.move_to_end(cache_key)
        return cached

    rows = list(
        (
            await db.execute(
                select(KbConcept)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id.in_(list(target_kb_ids)),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                )
                .order_by(KbConcept.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    compiled = _compile_vocabulary_snapshot(
        tenant_id=tenant_id,
        kb_id=kb_id,
        target_kb_ids=target_kb_ids,
        include_advisory=bool(include_advisory),
        watermark=watermark,
        rows=rows,
    )
    _lru_put(_COMPILED_VOCAB_CACHE, cache_key, compiled)
    return compiled


_BASE_YAML_LOADER: Any = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


class _LineTrackingSafeLoader(_BASE_YAML_LOADER):
    """在安全加载 YAML 时基于 libyaml CSafeLoader 为每个映射节点记录 1-based 起始行号。"""


def _construct_mapping_with_line(
    loader: _LineTrackingSafeLoader,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict[Any, Any]:
    """构造映射字典并附加 ``__yaml_line__`` 行号元数据供逐行诊断使用。"""
    mapping: dict[Any, Any] = loader.construct_mapping(node, deep=deep)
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
    """读取知识库在 ``KbOntologyModule`` 中声明的同租户只读继承基础库标识列表（带水位校验缓存）。"""
    mod_wm_row = (
        await db.execute(
            select(
                func.count(KbOntologyModule.id),
                func.max(KbOntologyModule.update_time),
                func.coalesce(func.max(KbOntologyModule.id), 0),
            ).where(
                KbOntologyModule.tenant_id == tenant_id,
                KbOntologyModule.kb_id == kb_id,
            ),
        )
    ).one()
    mod_wm = (int(mod_wm_row[0] or 0), _watermark_str(mod_wm_row[1]), int(mod_wm_row[2] or 0))
    cache_key = (_session_engine_key(db), tenant_id, kb_id)
    cached = _INHERITED_KB_CACHE.get(cache_key)
    if cached is not None and cached[0] == mod_wm:
        _INHERITED_KB_CACHE.move_to_end(cache_key)
        return list(cached[1])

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
    _lru_put(_INHERITED_KB_CACHE, cache_key, (mod_wm, tuple(inherited)))
    return inherited


async def _validate_inherited_kb_ids(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    inherited_kb_ids: Sequence[str],
) -> list[str]:
    """校验继承知识库列表：批量核验同租户归属，阻断自继承、直接环继承与跨租户引用。"""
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

    if not cleaned_ids:
        return []

    same_tenant_kbs: set[str] = set()
    same_tenant_kbs.update(
        str(k)
        for k in (
            await db.execute(
                select(KbCatalog.kb_id)
                .where(
                    KbCatalog.tenant_id == tenant_id,
                    KbCatalog.kb_id.in_(cleaned_ids),
                    or_(KbCatalog.is_deleted.is_(None), KbCatalog.is_deleted == 0),
                )
                .distinct(),
            )
        )
        .scalars()
        .all()
    )
    unresolved = [kid for kid in cleaned_ids if kid not in same_tenant_kbs]
    if unresolved:
        same_tenant_kbs.update(
            str(k)
            for k in (
                await db.execute(
                    select(KbConcept.kb_id)
                    .where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id.in_(unresolved),
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    )
                    .distinct(),
                )
            )
            .scalars()
            .all()
        )
        unresolved = [kid for kid in unresolved if kid not in same_tenant_kbs]
    if unresolved:
        same_tenant_kbs.update(
            str(k)
            for k in (
                await db.execute(
                    select(KbOntologyModule.kb_id)
                    .where(
                        KbOntologyModule.tenant_id == tenant_id,
                        KbOntologyModule.kb_id.in_(unresolved),
                        or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                    )
                    .distinct(),
                )
            )
            .scalars()
            .all()
        )
        unresolved = [kid for kid in unresolved if kid not in same_tenant_kbs]

    if unresolved:
        other_tenant_kbs: set[str] = set()
        for model_cls in (KbCatalog, KbConcept, KbOntologyModule):
            other_tenant_kbs.update(
                str(k)
                for k in (
                    await db.execute(
                        select(model_cls.kb_id)
                        .where(
                            model_cls.tenant_id != tenant_id,
                            model_cls.kb_id.in_(unresolved),
                            or_(model_cls.is_deleted.is_(None), model_cls.is_deleted == 0),
                        )
                        .distinct(),
                    )
                )
                .scalars()
                .all()
            )
        for base_kb_id in unresolved:
            if base_kb_id in other_tenant_kbs:
                raise CustomException(
                    status_code=403,
                    detail=f"禁止跨租户继承知识库模板: {base_kb_id}",
                    custom_code=40301,
                )

    base_module_rows = list(
        (
            await db.execute(
                select(KbOntologyModule.kb_id, KbOntologyModule.inherited_kb_ids_json).where(
                    KbOntologyModule.tenant_id == tenant_id,
                    KbOntologyModule.kb_id.in_(cleaned_ids),
                    or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                ),
            )
        ).all(),
    )
    parents_by_base: dict[str, set[str]] = {}
    for base_kb_id, raw_parents in base_module_rows:
        parents_by_base.setdefault(str(base_kb_id), set()).update(str(p).strip() for p in (raw_parents or []) if str(p).strip())
    for base_kb_id in cleaned_ids:
        if kb_id in parents_by_base.get(base_kb_id, set()):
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
    """合并只读继承公共模板库与本库已生效（ENFORCED/APPROVED）标签定义（经水位校验缓存复用）。"""
    compiled = await get_compiled_vocabulary(db, tenant_id=tenant_id, kb_id=kb_id)
    return list(compiled.taxonomy_pool)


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
        parsed_entries, pkg_inherited, errors = await asyncio.to_thread(_parse_yaml_package, content)
        canonical_fmt = "yaml"
    else:
        parsed_entries, errors = await asyncio.to_thread(_parse_csv_package, content)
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

    # 第一遍：在内存中预分配新建 concept_uid 并构建 (dimension, canonical_name) -> concept_uid 索引
    uid_by_dim_label: dict[tuple[str, str], str] = {key: row.concept_uid for key, row in by_dim_label.items()}
    planned_entries: list[tuple[_ParsedPackageEntry, str, KbConcept | None, str]] = []
    for entry in deduped_entries:
        concept_code = make_tag_concept_code(entry.dimension, entry.canonical_name)
        existing = by_dim_label.get((entry.dimension, entry.canonical_name)) or by_code.get(concept_code)
        resolved_uid = existing.concept_uid if existing is not None else generate_uuid7()
        uid_by_dim_label[(entry.dimension, entry.canonical_name)] = resolved_uid
        planned_entries.append((entry, concept_code, existing, resolved_uid))

    # 第二遍：预解析 parent_concept_uid 并构造批量 INSERT / 仅脏行 UPDATE 参数集
    now_dt = shanghai_now(naive=True)
    now_ts = int(time.time())
    insert_payloads: list[dict[str, Any]] = []
    update_payloads: list[dict[str, Any]] = []
    created = 0
    updated = 0
    unchanged = 0

    for entry, concept_code, existing, resolved_uid in planned_entries:
        target_parent_uid: str | None = None
        if entry.parent:
            candidate_parent_uid = uid_by_dim_label.get((entry.dimension, entry.parent))
            if candidate_parent_uid is not None and candidate_parent_uid != resolved_uid:
                target_parent_uid = candidate_parent_uid

        target_attrs: dict[str, Any] = {}
        if existing is not None and isinstance(existing.attributes_schema_json, dict):
            target_attrs = dict(existing.attributes_schema_json)
        if entry.description:
            target_attrs["description"] = entry.description
        elif "description" in target_attrs:
            target_attrs.pop("description", None)
        if entry.match_hints:
            target_attrs["match_hints"] = list(entry.match_hints)
        elif "match_hints" in target_attrs:
            target_attrs.pop("match_hints", None)

        if existing is None:
            insert_payloads.append(
                {
                    "concept_uid": resolved_uid,
                    "tenant_id": tenant_id,
                    "kb_id": kb_id,
                    "concept_code": concept_code,
                    "canonical_label": entry.canonical_name,
                    "parent_concept_uid": target_parent_uid,
                    "dimension": entry.dimension,
                    "aliases_json": list(entry.aliases),
                    "doc_freq": 1,
                    "module_code": TAXONOMY_MODULE_CODE if entry.dimension != _LEXICON_SYNONYM_DIMENSION else "lexicon",
                    "relation_kind": ConceptRelationType.IS_A.value,
                    "attributes_schema_json": target_attrs,
                    "review_status": OntologyReviewStatus.ENFORCED.value,
                    "create_time": now_dt,
                    "update_time": now_dt,
                    "create_timestamp": now_ts,
                    "update_timestamp": now_ts,
                    "is_deleted": 0,
                    "status": 1,
                },
            )
            created += 1
        else:
            changed = (
                existing.canonical_label != entry.canonical_name
                or existing.dimension != entry.dimension
                or existing.parent_concept_uid != target_parent_uid
                or list(existing.aliases_json or []) != list(entry.aliases)
                or dict(existing.attributes_schema_json or {}) != target_attrs
                or existing.review_status != OntologyReviewStatus.ENFORCED.value
                or existing.merged_into_concept_uid is not None
                or existing.is_deleted not in (None, 0)
                or existing.status not in (None, 1)
            )
            if changed:
                update_payloads.append(
                    {
                        "id": int(existing.id),
                        "canonical_label": entry.canonical_name,
                        "dimension": entry.dimension,
                        "parent_concept_uid": target_parent_uid,
                        "aliases_json": list(entry.aliases),
                        "attributes_schema_json": target_attrs,
                        "review_status": OntologyReviewStatus.ENFORCED.value,
                        "merged_into_concept_uid": None,
                        "is_deleted": 0,
                        "status": 1,
                        "update_time": now_dt,
                        "update_timestamp": now_ts,
                    },
                )
                updated += 1
            else:
                unchanged += 1

    if insert_payloads:
        for start in range(0, len(insert_payloads), 500):
            await db.execute(insert(KbConcept), insert_payloads[start : start + 500])
    if update_payloads:
        for start in range(0, len(update_payloads), 500):
            await db.execute(
                update(KbConcept).execution_options(synchronize_session=None),
                update_payloads[start : start + 500],
            )
    await db.flush()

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
    source_kbs = list(dict.fromkeys([*inherited_ids, kb_id])) if include_inherited else [kb_id]

    all_rows = list(
        (
            await db.execute(
                select(KbConcept)
                .where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id.in_(source_kbs),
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
    rows_by_kb: dict[str, list[KbConcept]] = {kid: [] for kid in source_kbs}
    for row in all_rows:
        rows_by_kb.setdefault(str(row.kb_id), []).append(row)

    uid_to_label: dict[str, str] = {}
    merged: dict[tuple[str, str], dict[str, Any]] = {}

    for source_kb_id in source_kbs:
        rows = rows_by_kb.get(source_kb_id, [])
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
    """构建知识库有界『馆藏标签地图』摘要（按生效指针 SQL 文档级聚合，避免加载全量切块行）。"""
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

    bind = db.get_bind()
    is_pg = bind is not None and bind.dialect.name == "postgresql"

    dim_value_counts: dict[str, dict[str, int]] = {}
    dim_doc_coverage: dict[str, int] = {}
    active_doc_count = 0

    if is_pg and active_generation is not None:
        # PostgreSQL 路径：按生效代际指针直连 chunk_index=0（或构建 manifest_json）完成 SQL 侧分面聚合
        active_doc_count = int(
            (
                await db.execute(
                    select(func.count(func.distinct(KbActivePointer.doc_uid)))
                    .select_from(KbActivePointer)
                    .join(
                        KbDocument,
                        and_(
                            KbDocument.tenant_id == KbActivePointer.tenant_id,
                            KbDocument.kb_id == KbActivePointer.kb_id,
                            KbDocument.doc_uid == KbActivePointer.doc_uid,
                        ),
                    )
                    .where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.generation == int(active_generation),
                        KbActivePointer.active_build_uid != "",
                        KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                        KbDocument.active_version > 0,
                        or_(KbDocument.is_deleted.is_(None), KbDocument.is_deleted == 0),
                        or_(KbActivePointer.is_deleted.is_(None), KbActivePointer.is_deleted == 0),
                    ),
                )
            ).scalar_one()
            or 0,
        )
        if active_doc_count > 0:
            pg_facet_rows = (
                await db.execute(
                    text(
                        """
                        WITH active_docs AS (
                            SELECT p.doc_uid, p.active_build_uid,
                                   COALESCE(
                                       e.tag_facets_json,
                                       b.manifest_json -> 'normalized_facets',
                                       '[]'::jsonb
                                   ) AS facets_json
                            FROM kb_active_pointers p
                            JOIN kb_documents d
                              ON d.tenant_id = p.tenant_id
                             AND d.kb_id = p.kb_id
                             AND d.doc_uid = p.doc_uid
                            LEFT JOIN kb_chunk_evidences e
                              ON e.tenant_id = p.tenant_id
                             AND e.kb_id = p.kb_id
                             AND e.build_uid = p.active_build_uid
                             AND e.chunk_index = 0
                            LEFT JOIN kb_doc_builds b
                              ON b.build_uid = p.active_build_uid
                            WHERE p.tenant_id = :tenant_id
                              AND p.kb_id = :kb_id
                              AND p.generation = :generation
                              AND p.active_build_uid <> ''
                              AND d.lifecycle_status = :active_status
                              AND d.active_version > 0
                              AND (d.is_deleted IS NULL OR d.is_deleted = 0)
                              AND (p.is_deleted IS NULL OR p.is_deleted = 0)
                        ),
                        doc_facets AS (
                            SELECT DISTINCT
                                ad.doc_uid,
                                btrim(split_part(f.val, ':', 1)) AS dim_name,
                                btrim(substring(f.val FROM position(':' IN f.val) + 1)) AS val_name
                            FROM active_docs ad
                            CROSS JOIN LATERAL jsonb_array_elements_text(
                                CASE WHEN jsonb_typeof(ad.facets_json) = 'array' THEN ad.facets_json ELSE '[]'::jsonb END
                            ) AS f(val)
                            WHERE position(':' IN f.val) > 0
                        )
                        SELECT dim_name, val_name, COUNT(DISTINCT doc_uid) AS doc_cnt
                        FROM doc_facets
                        WHERE dim_name <> '' AND val_name <> ''
                        GROUP BY dim_name, val_name
                        """,
                    ),
                    {
                        "tenant_id": tenant_id,
                        "kb_id": kb_id,
                        "generation": int(active_generation),
                        "active_status": DocumentLifecycleStatus.ACTIVE.value,
                    },
                )
            ).all()
            pg_dim_cov_rows = (
                await db.execute(
                    text(
                        """
                        WITH active_docs AS (
                            SELECT p.doc_uid,
                                   COALESCE(
                                       e.tag_facets_json,
                                       b.manifest_json -> 'normalized_facets',
                                       '[]'::jsonb
                                   ) AS facets_json
                            FROM kb_active_pointers p
                            JOIN kb_documents d
                              ON d.tenant_id = p.tenant_id
                             AND d.kb_id = p.kb_id
                             AND d.doc_uid = p.doc_uid
                            LEFT JOIN kb_chunk_evidences e
                              ON e.tenant_id = p.tenant_id
                             AND e.kb_id = p.kb_id
                             AND e.build_uid = p.active_build_uid
                             AND e.chunk_index = 0
                            LEFT JOIN kb_doc_builds b
                              ON b.build_uid = p.active_build_uid
                            WHERE p.tenant_id = :tenant_id
                              AND p.kb_id = :kb_id
                              AND p.generation = :generation
                              AND p.active_build_uid <> ''
                              AND d.lifecycle_status = :active_status
                              AND d.active_version > 0
                              AND (d.is_deleted IS NULL OR d.is_deleted = 0)
                              AND (p.is_deleted IS NULL OR p.is_deleted = 0)
                        )
                        SELECT btrim(split_part(f.val, ':', 1)) AS dim_name, COUNT(DISTINCT ad.doc_uid) AS doc_cov
                        FROM active_docs ad
                        CROSS JOIN LATERAL jsonb_array_elements_text(
                            CASE WHEN jsonb_typeof(ad.facets_json) = 'array' THEN ad.facets_json ELSE '[]'::jsonb END
                        ) AS f(val)
                        WHERE position(':' IN f.val) > 0
                          AND btrim(split_part(f.val, ':', 1)) <> ''
                          AND btrim(substring(f.val FROM position(':' IN f.val) + 1)) <> ''
                        GROUP BY dim_name
                        """,
                    ),
                    {
                        "tenant_id": tenant_id,
                        "kb_id": kb_id,
                        "generation": int(active_generation),
                        "active_status": DocumentLifecycleStatus.ACTIVE.value,
                    },
                )
            ).all()
            for dim_name, val_name, doc_cnt in pg_facet_rows:
                dim_value_counts.setdefault(str(dim_name), {})[str(val_name)] = int(doc_cnt or 0)
            for dim_name, doc_cov in pg_dim_cov_rows:
                dim_doc_coverage[str(dim_name)] = int(doc_cov or 0)
    else:
        # 通用/SQLite 路径：JOIN KbActivePointer + chunk_index==0 / KbDocBuild.manifest_json，每文档最多 1 行
        doc_facets_stmt = (
            select(
                KbActivePointer.doc_uid,
                KbActivePointer.active_build_uid,
                KbActivePointer.generation,
                KbChunkEvidence.tag_facets_json,
                KbDocBuild.manifest_json,
            )
            .select_from(KbActivePointer)
            .join(
                KbDocument,
                and_(
                    KbDocument.tenant_id == KbActivePointer.tenant_id,
                    KbDocument.kb_id == KbActivePointer.kb_id,
                    KbDocument.doc_uid == KbActivePointer.doc_uid,
                ),
            )
            .outerjoin(
                KbChunkEvidence,
                and_(
                    KbChunkEvidence.tenant_id == KbActivePointer.tenant_id,
                    KbChunkEvidence.kb_id == KbActivePointer.kb_id,
                    KbChunkEvidence.build_uid == KbActivePointer.active_build_uid,
                    KbChunkEvidence.chunk_index == 0,
                ),
            )
            .outerjoin(
                KbDocBuild,
                KbDocBuild.build_uid == KbActivePointer.active_build_uid,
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
            doc_facets_stmt = doc_facets_stmt.where(KbActivePointer.generation == int(active_generation))
        else:
            doc_facets_stmt = doc_facets_stmt.order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())

        seen_docs: set[str] = set()
        dim_value_docs: dict[str, dict[str, set[str]]] = {}
        for doc_uid, active_build_uid, _gen, chunk0_facets, manifest_json in (await db.execute(doc_facets_stmt)).all():
            d_uid = str(doc_uid)
            b_uid = str(active_build_uid or "").strip()
            if not b_uid or d_uid in seen_docs:
                continue
            seen_docs.add(d_uid)

            raw_facets: Any = chunk0_facets
            if raw_facets is None and isinstance(manifest_json, dict):
                raw_facets = manifest_json.get("normalized_facets")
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

        active_doc_count = len(seen_docs)
        for dim_name, val_map in dim_value_docs.items():
            dim_value_counts[dim_name] = {val_name: len(doc_set) for val_name, doc_set in val_map.items()}
            union_docs: set[str] = set()
            for doc_set in val_map.values():
                union_docs.update(doc_set)
            dim_doc_coverage[dim_name] = len(union_docs)

    configured_pool = await load_effective_taxonomy_pool(db, tenant_id=tenant_id, kb_id=kb_id)
    for spec in configured_pool:
        dim_value_counts.setdefault(spec.dimension, {}).setdefault(spec.canonical_name, 0)
        dim_doc_coverage.setdefault(spec.dimension, 0)

    ranked_dims: list[tuple[int, int, str, list[tuple[str, int]]]] = []
    for dim_name, val_count_map in dim_value_counts.items():
        value_counts = sorted(
            val_count_map.items(),
            key=lambda pair: (-pair[1], pair[0]),
        )
        ranked_dims.append((dim_doc_coverage.get(dim_name, 0), len(value_counts), dim_name, value_counts))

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
    "AhoCorasickAutomaton",
    "CompiledConceptEntry",
    "CompiledVocabulary",
    "build_kb_taxonomy_summary",
    "export_lexicon_package",
    "get_compiled_vocabulary",
    "import_lexicon_package",
    "load_effective_taxonomy_pool",
    "resolve_kb_inherited_ids",
    "set_kb_inherited_ids",
]
