# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:25:00
# @Author  : yangyuexiong
# @File    : ontology.py
"""版本化领域本体入库增强与检索适用性算子规格与可执行处理句柄集合（6 个标准本体算子）。"""

import inspect
import re
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime
from functools import lru_cache
from typing import Any

from app.ontology.applicability import (
    ClauseApplicabilityRule,
    evaluate_clauses_with_isolation,
)
from app.ontology.bitemporal import (
    compute_supersession_window,
    is_bitemporal_visible,
)
from app.ontology.hierarchy import ConceptHierarchyIndex, ConceptNode, build_concept_hierarchy_index
from app.ontology.validator import validate_assertion_payload
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.pipelines.registry import OperatorResourceBudget, OperatorSpec

OntologyLinkPort = Callable[
    [list[ChunkRecord], dict[str, Any]],
    Awaitable[list[ChunkRecord] | Mapping[str, Mapping[str, list[str]]]],
]
OntologyExtractPort = Callable[
    [list[ChunkRecord], dict[str, Any]],
    Awaitable[list[dict[str, Any]]],
]
OntologyValidatePort = Callable[
    [list[dict[str, Any]], dict[str, Any]],
    Awaitable[list[dict[str, Any]]],
]
OntologyResolvePort = Callable[
    [list[ChunkRecord], list[dict[str, Any]], dict[str, Any]],
    Awaitable[dict[str, Any]],
]
ConceptRecallPort = Callable[
    [QueryPlan, list[str], dict[str, Any]],
    Awaitable[list[RecallHit]],
]
ApplicabilityRulesPort = Callable[
    [list[RecallHit], dict[str, Any]],
    Awaitable[Sequence[ClauseApplicabilityRule | Mapping[str, Any]] | Mapping[str, Sequence[ClauseApplicabilityRule | Mapping[str, Any]]]],
]

_VALID_EXPAND_DIRECTIONS: list[str] = [
    "ancestors",
    "descendants",
    "both",
    "self",
]
_KV_PAIR_PATTERN = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]{1,48})\s*=\s*([A-Za-z0-9_.-]+)")
_EXCEPT_CLAUSE_PATTERN = re.compile(
    r"(?:except_if|except\s+when|unless|除外)\s*[:：]?\s*([A-Za-z_][A-Za-z0-9_]{1,48})\s*=\s*([A-Za-z0-9_.-]+)",
    re.IGNORECASE,
)


ONTOLOGY_OPERATOR_SPECS: tuple[OperatorSpec, ...] = (
    OperatorSpec(
        op_id="ontology.link@1.0.0",
        kind="ingest",
        input_types=("chunk_set/v1",),
        output_type="chunk_set/v1",
        description="将文档切块与 DOM 提及链接至受控本体概念与资产实体（无 Port 时优雅降级为直通）",
        default_params={
            "case_sensitive": False,
            "max_concepts_per_chunk": 32,
        },
        allowed_params=(
            "case_sensitive",
            "max_concepts_per_chunk",
        ),
        param_schema={
            "case_sensitive": {
                "type": "bool",
            },
            "max_concepts_per_chunk": {
                "type": "int",
                "min": 1,
                "max": 256,
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=5_000,
            max_timeout_ms=30_000,
            max_concurrency=4,
        ),
    ),
    OperatorSpec(
        op_id="ontology.extract@1.0.0",
        kind="ingest",
        input_types=("chunk_set/v1",),
        output_type="chunk_set/v1",
        description="从文档切块中抽取候选条件断言（支持外部 Port 回调与确定性规则抽取）",
        default_params={
            "default_predicate": "APPLIES_TO",
            "max_assertions_per_chunk": 16,
        },
        allowed_params=(
            "default_predicate",
            "max_assertions_per_chunk",
        ),
        param_schema={
            "default_predicate": {
                "type": "str",
            },
            "max_assertions_per_chunk": {
                "type": "int",
                "min": 1,
                "max": 128,
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=10_000,
            max_timeout_ms=60_000,
            max_concurrency=4,
        ),
    ),
    OperatorSpec(
        op_id="ontology.validate@1.0.0",
        kind="ingest",
        input_types=("chunk_set/v1",),
        output_type="chunk_set/v1",
        description="按受控属性 Schema 与定义域概念继承约束校验候选断言载荷",
        default_params={
            "drop_invalid": False,
        },
        allowed_params=("drop_invalid",),
        param_schema={
            "drop_invalid": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=5_000,
            max_timeout_ms=30_000,
            max_concurrency=8,
        ),
    ),
    OperatorSpec(
        op_id="ontology.resolve@1.0.0",
        kind="ingest",
        input_types=("chunk_set/v1",),
        output_type="chunk_set/v1",
        description="执行实体别名归一与双时态版本冲突消解（支持外部 Port 回调）",
        default_params={
            "resolve_aliases": True,
            "check_bitemporal": True,
        },
        allowed_params=(
            "resolve_aliases",
            "check_bitemporal",
        ),
        param_schema={
            "resolve_aliases": {
                "type": "bool",
            },
            "check_bitemporal": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=5_000,
            max_timeout_ms=30_000,
            max_concurrency=4,
        ),
    ),
    OperatorSpec(
        op_id="recall.concept@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="基于本体概念层级闭包扩展并经由 Port 回调执行受控概念召回（兼容 skip 降级）",
        default_params={
            "limit": 40,
            "expand_direction": "both",
            "include_self": True,
        },
        allowed_params=(
            "limit",
            "expand_direction",
            "include_self",
        ),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 200,
            },
            "expand_direction": {
                "type": "str",
                "enum": _VALID_EXPAND_DIRECTIONS,
            },
            "include_self": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=8,
        ),
    ),
    OperatorSpec(
        op_id="evidence.applicability@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="对召回候选证据执行开放世界多条款隔离适用性判定与可选过滤（兼容 fallback 降级）",
        default_params={
            "filter_excluded": False,
            "filter_mismatched": False,
        },
        allowed_params=(
            "filter_excluded",
            "filter_mismatched",
        ),
        param_schema={
            "filter_excluded": {
                "type": "bool",
            },
            "filter_mismatched": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=8,
        ),
    ),
)


def _get_metrics_bucket(context: dict[str, Any]) -> dict[str, Any]:
    """获取或初始化上下文中的 ``_ontology_metrics`` 指标字典。"""
    bucket = context.get("_ontology_metrics")
    if not isinstance(bucket, dict):
        bucket = {}
        context["_ontology_metrics"] = bucket
    return bucket


def _dedup_str_list(items: Sequence[str], *, limit: int | None = None) -> list[str]:
    """保序去重字符串列表并可选截断至最大长度。"""
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        cleaned = str(item).strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            result.append(cleaned)
            if limit is not None and len(result) >= limit:
                break
    return result


def _coerce_chunks(node_input: Any) -> list[ChunkRecord]:
    """将输入载荷规范化为 ``ChunkRecord`` 列表。"""
    if isinstance(node_input, list):
        return [item for item in node_input if isinstance(item, ChunkRecord)]
    return []


def _coerce_hits(node_input: Any) -> list[RecallHit]:
    """将输入载荷规范化为 ``RecallHit`` 列表。"""
    if isinstance(node_input, list):
        return [item for item in node_input if isinstance(item, RecallHit)]
    return []


class _ConceptNameAutomaton:
    """面向受控本体概念名的纯 Python Aho-Corasick 多模式匹配器（保序输出命中的概念索引）。"""

    __slots__ = ("_fail", "_goto", "_name_lower_to_indices", "_nodes", "_out", "_uid_lower_to_indices")

    def __init__(self, nodes: tuple[ConceptNode, ...], *, case_sensitive: bool) -> None:
        """从概念节点元组构建多模式自动机与小写名称/UID 哈希倒排表。"""
        self._nodes = nodes
        goto: list[dict[str, int]] = [{}]
        raw_out: list[list[int]] = [[]]
        name_lower_to_indices: dict[str, list[int]] = {}
        uid_lower_to_indices: dict[str, list[int]] = {}

        for node_idx, node in enumerate(nodes):
            name_lower = node.name.lower()
            uid_lower = node.concept_uid.lower()
            if name_lower:
                name_lower_to_indices.setdefault(name_lower, []).append(node_idx)
            if uid_lower:
                uid_lower_to_indices.setdefault(uid_lower, []).append(node_idx)

            needle = node.name if case_sensitive else name_lower
            if not needle:
                continue
            state = 0
            for ch in needle:
                nxt = goto[state].get(ch)
                if nxt is None:
                    nxt = len(goto)
                    goto[state][ch] = nxt
                    goto.append({})
                    raw_out.append([])
                state = nxt
            raw_out[state].append(node_idx)

        fail: list[int] = [0] * len(goto)
        queue: deque[int] = deque()
        for nxt in goto[0].values():
            fail[nxt] = 0
            queue.append(nxt)

        while queue:
            r = queue.popleft()
            for ch, u in goto[r].items():
                queue.append(u)
                state = fail[r]
                while state != 0 and ch not in goto[state]:
                    state = fail[state]
                fail_state = goto[state].get(ch, 0)
                fail[u] = fail_state
                if raw_out[fail_state]:
                    raw_out[u].extend(raw_out[fail_state])

        self._goto = goto
        self._fail = fail
        self._out: list[tuple[int, ...] | None] = [tuple(entries) if entries else None for entries in raw_out]
        self._name_lower_to_indices = name_lower_to_indices
        self._uid_lower_to_indices = uid_lower_to_indices

    def match_indices(self, text: str) -> set[int]:
        """单次线性扫描文本并返回所有命中概念在原始序列中的下标集合。"""
        if not text or not self._nodes:
            return set()
        goto = self._goto
        fail = self._fail
        out = self._out
        state = 0
        matched: set[int] = set()
        for ch in text:
            nxt = goto[state].get(ch)
            if nxt is None:
                while state != 0:
                    state = fail[state]
                    nxt = goto[state].get(ch)
                    if nxt is not None:
                        break
                if nxt is None:
                    state = 0
                    continue
            state = nxt
            outputs = out[state]
            if outputs is not None:
                matched.update(outputs)
        return matched

    def match_uids_ordered(self, text: str) -> list[str]:
        """按原始概念节点顺序返回文本中命中的 ``concept_uid`` 列表。"""
        indices = self.match_indices(text)
        if not indices:
            return []
        nodes = self._nodes
        return [nodes[idx].concept_uid for idx in sorted(indices)]

    def match_query_seed_uids(
        self,
        query_lower: str,
        term_set: set[str],
        tag_set: set[str],
    ) -> list[str]:
        """结合 Aho-Corasick 查询扫描与扩展词/标签精确哈希查找，保序返回种子概念 UID。"""
        matched = self.match_indices(query_lower)
        for term in term_set:
            if term in self._name_lower_to_indices:
                matched.update(self._name_lower_to_indices[term])
            if term in self._uid_lower_to_indices:
                matched.update(self._uid_lower_to_indices[term])
        for tag in tag_set:
            if tag in self._uid_lower_to_indices:
                matched.update(self._uid_lower_to_indices[tag])
        if not matched:
            return []
        nodes = self._nodes
        return [nodes[idx].concept_uid for idx in sorted(matched)]


@lru_cache(maxsize=64)
def _get_memoized_hierarchy_index(nodes: tuple[ConceptNode, ...]) -> ConceptHierarchyIndex:
    """按不可变概念节点元组缓存预编译概念层级父子索引。"""
    return build_concept_hierarchy_index(nodes)


@lru_cache(maxsize=64)
def _get_memoized_concept_automaton(nodes: tuple[ConceptNode, ...], case_sensitive: bool) -> _ConceptNameAutomaton:
    """按不可变概念节点元组与大小写开关缓存 Aho-Corasick 概念名称匹配器。"""
    return _ConceptNameAutomaton(nodes, case_sensitive=case_sensitive)


def _coerce_concept_nodes(raw_nodes: Any) -> list[ConceptNode]:
    """从上下文中安全解析 ``ConceptNode`` 列表。"""
    if not isinstance(raw_nodes, Sequence) or isinstance(raw_nodes, (str, bytes)):
        return []
    nodes: list[ConceptNode] = []
    for item in raw_nodes:
        if isinstance(item, ConceptNode):
            nodes.append(item)
        elif isinstance(item, Mapping) and item.get("concept_uid") and item.get("name"):
            nodes.append(
                ConceptNode(
                    concept_uid=str(item["concept_uid"]),
                    name=str(item["name"]),
                    parent_concept_uid=str(item["parent_concept_uid"]) if item.get("parent_concept_uid") is not None else None,
                    relation_kind=str(item.get("relation_kind") or "is_a"),
                ),
            )
    return nodes


async def _maybe_await(result: Any) -> Any:
    """统一支持异步与同步回调返回值。"""
    if inspect.isawaitable(result):
        return await result
    return result


def _coerce_scalar_value(raw_token: str) -> Any:
    """将规则抽取得到的字面量安全转换为布尔、数值或字符串。"""
    lowered = raw_token.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    try:
        if "." in raw_token:
            return float(raw_token)
        return int(raw_token)
    except ValueError:
        return raw_token


def _deterministic_extract_from_chunk(
    chunk: ChunkRecord,
    *,
    default_predicate: str,
    max_assertions: int,
) -> list[dict[str, Any]]:
    """基于领域无关键值与例外语句模式的确定性候选断言抽取器。"""
    text = chunk.raw_text or chunk.chunk_text or ""
    if not text.strip():
        return []

    except_conditions: list[dict[str, Any]] = []
    except_pairs: set[tuple[str, str]] = set()
    for match in _EXCEPT_CLAUSE_PATTERN.finditer(text):
        key, raw_val = match.group(1), match.group(2)
        except_pairs.add((key, raw_val))
        except_conditions.append(
            {
                "field": key,
                "op": "eq",
                "value": _coerce_scalar_value(raw_val),
            },
        )

    all_of_conditions: list[dict[str, Any]] = []
    seen_all_of: set[tuple[str, str]] = set()
    for match in _KV_PAIR_PATTERN.finditer(text):
        key, raw_val = match.group(1), match.group(2)
        if (key, raw_val) in except_pairs or (key, raw_val) in seen_all_of:
            continue
        seen_all_of.add((key, raw_val))
        all_of_conditions.append(
            {
                "field": key,
                "op": "eq",
                "value": _coerce_scalar_value(raw_val),
            },
        )

    if not all_of_conditions and not except_conditions:
        return []

    value_map = {cond["field"]: cond["value"] for cond in all_of_conditions}
    candidate: dict[str, Any] = {
        "clause_id": f"{chunk.chunk_uid}#a1",
        "chunk_uid": chunk.chunk_uid,
        "doc_uid": chunk.doc_uid,
        "node_id": chunk.node_id,
        "predicate": default_predicate,
        "subject_concept_uid": chunk.concept_uids[0] if chunk.concept_uids else None,
        "subject_entity_uid": chunk.entity_uids[0] if chunk.entity_uids else None,
        "all_of": all_of_conditions,
        "except_if": except_conditions,
        "value_json": value_map if value_map else {"excluded_count": len(except_conditions)},
        "evidence_refs": [chunk.chunk_uid],
    }
    return [candidate][:max_assertions]


def _extract_rule_binding(rule: ClauseApplicabilityRule | Mapping[str, Any]) -> tuple[str | None, str | None, str]:
    """提取适用性规则上的可选 ``(chunk_uid, doc_uid, clause_id)`` 绑定元信息。"""
    if isinstance(rule, ClauseApplicabilityRule):
        return (None, None, rule.clause_id)
    chunk_uid = str(rule["chunk_uid"]) if rule.get("chunk_uid") is not None else None
    doc_uid = str(rule["doc_uid"]) if rule.get("doc_uid") is not None else None
    clause_id = str(rule.get("clause_id") or rule.get("id") or "")
    return (chunk_uid, doc_uid, clause_id)


def _rule_dedup_key(rule: ClauseApplicabilityRule | Mapping[str, Any]) -> str:
    """为多条规则去重生成稳定键。"""
    chunk_uid, doc_uid, clause_id = _extract_rule_binding(rule)
    return f"{clause_id}|{chunk_uid or ''}|{doc_uid or ''}"


async def _handle_ontology_link(
    node_input: Any,
    params: dict[str, Any],
    context: dict[str, Any],
) -> list[ChunkRecord]:
    """执行 ``ontology.link@1.0.0``：经由 Port 回调或本地概念词表为切块附加概念与实体标识。"""
    chunks = _coerce_chunks(node_input)
    case_sensitive = bool(params.get("case_sensitive", False))
    max_concepts = int(params.get("max_concepts_per_chunk", 32))
    metrics = _get_metrics_bucket(context)

    link_port = context.get("ontology_link_port")
    port_used = callable(link_port)
    updated_chunks: list[ChunkRecord]

    if callable(link_port):
        port_result = await _maybe_await(link_port(chunks, context))
        if isinstance(port_result, list) and all(isinstance(item, ChunkRecord) for item in port_result):
            updated_chunks = list(port_result)
        elif isinstance(port_result, Mapping):
            updated_chunks = []
            for chunk in chunks:
                binding = port_result.get(chunk.chunk_uid)
                if isinstance(binding, Mapping):
                    merged_concepts = _dedup_str_list(
                        [*chunk.concept_uids, *(binding.get("concept_uids") or [])],
                        limit=max_concepts,
                    )
                    merged_entities = _dedup_str_list(
                        [*chunk.entity_uids, *(binding.get("entity_uids") or [])],
                    )
                    updated_chunks.append(
                        replace(
                            chunk,
                            concept_uids=merged_concepts,
                            entity_uids=merged_entities,
                        ),
                    )
                else:
                    updated_chunks.append(chunk)
        else:
            updated_chunks = list(chunks)
    else:
        concept_nodes = _coerce_concept_nodes(context.get("concept_nodes"))
        if concept_nodes:
            automaton = _get_memoized_concept_automaton(tuple(concept_nodes), case_sensitive)
            updated_chunks = []
            for chunk in chunks:
                haystack = f"{chunk.heading_path} {chunk.chunk_text}"
                if not case_sensitive:
                    haystack = haystack.lower()
                matched_uids: list[str] = list(chunk.concept_uids)
                matched_uids.extend(automaton.match_uids_ordered(haystack))
                deduped = _dedup_str_list(matched_uids, limit=max_concepts)
                if deduped != chunk.concept_uids:
                    updated_chunks.append(replace(chunk, concept_uids=deduped))
                else:
                    updated_chunks.append(chunk)
        else:
            updated_chunks = list(chunks)

    linked_chunks = sum(1 for chunk in updated_chunks if chunk.concept_uids or chunk.entity_uids)
    metrics["link"] = {
        "input_chunks": len(chunks),
        "linked_chunks": linked_chunks,
        "total_concept_links": sum(len(chunk.concept_uids) for chunk in updated_chunks),
        "total_entity_links": sum(len(chunk.entity_uids) for chunk in updated_chunks),
        "port_used": port_used,
    }
    return updated_chunks


async def _handle_ontology_extract(
    node_input: Any,
    params: dict[str, Any],
    context: dict[str, Any],
) -> list[ChunkRecord]:
    """执行 ``ontology.extract@1.0.0``：抽取候选断言并挂载至切块与上下文指标。"""
    chunks = _coerce_chunks(node_input)
    default_predicate = str(params.get("default_predicate") or "APPLIES_TO")
    max_assertions = int(params.get("max_assertions_per_chunk", 16))
    metrics = _get_metrics_bucket(context)

    extract_port = context.get("ontology_extract_port")
    port_used = callable(extract_port)
    extracted_all: list[dict[str, Any]] = []

    if callable(extract_port):
        raw_port_assertions = await _maybe_await(extract_port(chunks, context))
        if isinstance(raw_port_assertions, Sequence) and not isinstance(raw_port_assertions, (str, bytes)):
            extracted_all = [dict(item) for item in raw_port_assertions if isinstance(item, Mapping)]
    else:
        pre_supplied = context.get("candidate_assertions")
        if isinstance(pre_supplied, Sequence) and not isinstance(pre_supplied, (str, bytes)):
            extracted_all.extend(dict(item) for item in pre_supplied if isinstance(item, Mapping))
        for chunk in chunks:
            extracted_all.extend(
                _deterministic_extract_from_chunk(
                    chunk,
                    default_predicate=default_predicate,
                    max_assertions=max_assertions,
                ),
            )

    by_chunk_uid: dict[str, list[dict[str, Any]]] = {}
    for assertion in extracted_all:
        cid = str(assertion.get("chunk_uid") or "")
        if cid:
            by_chunk_uid.setdefault(cid, []).append(assertion)

    updated_chunks: list[ChunkRecord] = []
    for chunk in chunks:
        new_items = by_chunk_uid.get(chunk.chunk_uid, [])
        if new_items:
            merged = [*chunk.assertions, *new_items][:max_assertions]
            updated_chunks.append(replace(chunk, assertions=merged))
        else:
            updated_chunks.append(chunk)

    context["_ontology_assertions"] = extracted_all
    metrics["extract"] = {
        "input_chunks": len(chunks),
        "extracted_assertions": len(extracted_all),
        "port_used": port_used,
    }
    return updated_chunks


async def _handle_ontology_validate(
    node_input: Any,
    params: dict[str, Any],
    context: dict[str, Any],
) -> list[ChunkRecord]:
    """执行 ``ontology.validate@1.0.0``：调用纯校验引擎验证候选断言并记录结构化校验结果。"""
    chunks = _coerce_chunks(node_input)
    drop_invalid = bool(params.get("drop_invalid", False))
    metrics = _get_metrics_bucket(context)

    raw_schemas = context.get("property_schemas")
    property_schemas: Mapping[str, Any] = raw_schemas if isinstance(raw_schemas, Mapping) else {}
    concept_nodes = _coerce_concept_nodes(context.get("concept_nodes"))
    hierarchy_index = _get_memoized_hierarchy_index(tuple(concept_nodes)) if concept_nodes else None

    validate_port = context.get("ontology_validate_port")
    port_used = callable(validate_port)

    total_count = 0
    valid_count = 0
    invalid_count = 0
    dropped_count = 0
    all_issues: list[dict[str, Any]] = []
    all_validated_assertions: list[dict[str, Any]] = []

    def _validate_one(assertion: Mapping[str, Any], fallback_concept_uid: str | None) -> dict[str, Any]:
        nonlocal total_count, valid_count, invalid_count
        total_count += 1
        item = dict(assertion)
        predicate = str(item.get("predicate") or "")
        value_json = item.get("value_json")
        schema_candidate = item.get("property_schema")
        if not isinstance(schema_candidate, Mapping):
            schema_candidate = property_schemas.get(predicate)
        schema_arg = schema_candidate if isinstance(schema_candidate, Mapping) else None
        subject_concept_uid = str(item["subject_concept_uid"]) if item.get("subject_concept_uid") is not None else fallback_concept_uid
        raw_domains = item.get("allowed_domain_uids")
        allowed_domains = [str(uid) for uid in raw_domains] if isinstance(raw_domains, Sequence) and not isinstance(raw_domains, (str, bytes)) else None
        result = validate_assertion_payload(
            predicate=predicate,
            value_json=value_json,
            property_schema=schema_arg,
            subject_concept_uid=subject_concept_uid,
            allowed_domain_uids=allowed_domains,
            hierarchy_index=hierarchy_index,
        )
        item["validation"] = result.to_dict()
        if result.valid:
            valid_count += 1
        else:
            invalid_count += 1
            all_issues.extend(
                {
                    "clause_id": item.get("clause_id"),
                    "chunk_uid": item.get("chunk_uid"),
                    **issue.to_dict(),
                }
                for issue in result.issues
            )
        return item

    updated_chunks: list[ChunkRecord] = []
    seen_chunk_uids: set[str] = set()
    for chunk in chunks:
        seen_chunk_uids.add(chunk.chunk_uid)
        fallback_concept = chunk.concept_uids[0] if chunk.concept_uids else None
        validated_for_chunk: list[dict[str, Any]] = []
        for raw_assertion in chunk.assertions:
            if not isinstance(raw_assertion, Mapping):
                continue
            validated_item = _validate_one(raw_assertion, fallback_concept)
            all_validated_assertions.append(validated_item)
            if drop_invalid and not validated_item["validation"]["valid"]:
                dropped_count += 1
                continue
            validated_for_chunk.append(validated_item)
        updated_chunks.append(replace(chunk, assertions=validated_for_chunk))

    # 校验未挂载至特定切块的上下文孤立候选断言
    raw_context_assertions = context.get("_ontology_assertions")
    if isinstance(raw_context_assertions, list):
        for raw_assertion in raw_context_assertions:
            if not isinstance(raw_assertion, Mapping):
                continue
            cid = str(raw_assertion.get("chunk_uid") or "")
            if cid and cid in seen_chunk_uids:
                continue
            validated_item = _validate_one(raw_assertion, None)
            all_validated_assertions.append(validated_item)

    if callable(validate_port):
        port_result = await _maybe_await(validate_port(all_validated_assertions, context))
        if isinstance(port_result, list):
            all_validated_assertions = [dict(item) for item in port_result if isinstance(item, Mapping)]

    if drop_invalid:
        context["_ontology_assertions"] = [item for item in all_validated_assertions if item.get("validation", {}).get("valid", True)]
    else:
        context["_ontology_assertions"] = all_validated_assertions

    context["_ontology_validation_issues"] = all_issues
    metrics["validate"] = {
        "total": total_count,
        "valid": valid_count,
        "invalid": invalid_count,
        "dropped": dropped_count,
        "port_used": port_used,
    }
    return updated_chunks


async def _handle_ontology_resolve(
    node_input: Any,
    params: dict[str, Any],
    context: dict[str, Any],
) -> list[ChunkRecord]:
    """执行 ``ontology.resolve@1.0.0``：解析实体别名映射并检测双时态版本冲突。"""
    chunks = _coerce_chunks(node_input)
    resolve_aliases = bool(params.get("resolve_aliases", True))
    check_bitemporal = bool(params.get("check_bitemporal", True))
    metrics = _get_metrics_bucket(context)

    raw_aliases = context.get("entity_aliases")
    alias_map: dict[str, str] = {str(alias): str(canonical) for alias, canonical in raw_aliases.items()} if isinstance(raw_aliases, Mapping) else {}
    resolved_alias_count = 0

    def _canonicalize_entity(uid: str) -> str:
        nonlocal resolved_alias_count
        if resolve_aliases and uid in alias_map and alias_map[uid] != uid:
            resolved_alias_count += 1
            return alias_map[uid]
        return uid

    updated_chunks: list[ChunkRecord] = []
    all_assertions: list[dict[str, Any]] = []
    for chunk in chunks:
        canonical_entities = _dedup_str_list([_canonicalize_entity(uid) for uid in chunk.entity_uids])
        canonical_assertions: list[dict[str, Any]] = []
        for assertion in chunk.assertions:
            item = dict(assertion)
            for key in ("subject_entity_uid", "entity_uid"):
                raw_val = item.get(key)
                if isinstance(raw_val, str) and raw_val.strip():
                    item[key] = _canonicalize_entity(raw_val.strip())
            canonical_assertions.append(item)
            all_assertions.append(item)
        updated_chunks.append(
            replace(
                chunk,
                entity_uids=canonical_entities,
                assertions=canonical_assertions,
            ),
        )

    bitemporal_conflicts: list[dict[str, Any]] = []
    supersession_windows: list[dict[str, Any]] = []
    valid_at = context.get("valid_at")
    system_at = context.get("system_at")
    superseded_at = context.get("superseded_at")

    if check_bitemporal:
        grouped_open: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for item in all_assertions:
            v_from = item.get("valid_from") if isinstance(item.get("valid_from"), datetime) else None
            v_to = item.get("valid_to") if isinstance(item.get("valid_to"), datetime) else None
            s_from = item.get("system_from") if isinstance(item.get("system_from"), datetime) else None
            s_to = item.get("system_to") if isinstance(item.get("system_to"), datetime) else None

            if isinstance(valid_at, datetime) and isinstance(system_at, datetime):
                item["bitemporal_visible"] = is_bitemporal_visible(
                    valid_from=v_from,
                    valid_to=v_to,
                    system_from=s_from,
                    system_to=s_to,
                    valid_at=valid_at,
                    system_at=system_at,
                )

            if s_to is None:
                subject_key = str(item.get("subject_entity_uid") or item.get("subject_ref") or item.get("chunk_uid") or "")
                predicate_key = str(item.get("predicate") or "")
                if subject_key and predicate_key:
                    grouped_open.setdefault((subject_key, predicate_key), []).append(item)

        for (subject_key, predicate_key), group in grouped_open.items():
            if len(group) > 1:
                bitemporal_conflicts.append(
                    {
                        "subject": subject_key,
                        "predicate": predicate_key,
                        "count": len(group),
                        "clause_ids": [str(entry.get("clause_id") or "") for entry in group],
                    },
                )
                if isinstance(superseded_at, datetime):
                    first_s_from = group[0].get("system_from") if isinstance(group[0].get("system_from"), datetime) else None
                    closed_to, new_from = compute_supersession_window(
                        existing_system_from=first_s_from,
                        superseded_at=superseded_at,
                    )
                    supersession_windows.append(
                        {
                            "subject": subject_key,
                            "predicate": predicate_key,
                            "closed_system_to": closed_to.isoformat(),
                            "new_system_from": new_from.isoformat(),
                        },
                    )

    resolution_summary: dict[str, Any] = {
        "resolved_aliases": resolved_alias_count,
        "bitemporal_conflicts": bitemporal_conflicts,
        "supersession_windows": supersession_windows,
    }

    resolve_port = context.get("ontology_resolve_port")
    port_used = callable(resolve_port)
    if callable(resolve_port):
        port_output = await _maybe_await(resolve_port(updated_chunks, all_assertions, context))
        if isinstance(port_output, Mapping):
            resolution_summary["port_result"] = dict(port_output)

    context["_ontology_assertions"] = all_assertions
    context["_ontology_resolution"] = resolution_summary
    metrics["resolve"] = {
        "resolved_aliases": resolved_alias_count,
        "bitemporal_conflicts": len(bitemporal_conflicts),
        "port_used": port_used,
    }
    return updated_chunks


async def _handle_recall_concept(
    node_input: Any,
    params: dict[str, Any],
    context: dict[str, Any],
) -> list[RecallHit]:
    """执行 ``recall.concept@1.0.0``：扩展概念层级闭包并调用概念召回 Port。"""
    if not isinstance(node_input, QueryPlan):
        return []

    plan = node_input
    limit = int(params.get("limit", 40))
    expand_direction = str(params.get("expand_direction") or "both")
    include_self = bool(params.get("include_self", True))
    metrics = _get_metrics_bucket(context)

    concept_nodes = _coerce_concept_nodes(context.get("concept_nodes"))
    raw_seeds = context.get("seed_concept_uids")
    seed_uids: list[str] = []
    if isinstance(raw_seeds, Sequence) and not isinstance(raw_seeds, (str, bytes)):
        seed_uids.extend(str(uid) for uid in raw_seeds if str(uid).strip())

    concept_tuple = tuple(concept_nodes)
    if concept_tuple:
        query_lower = plan.raw_query.lower()
        term_set = {term.lower() for term in plan.expanded_terms if term}
        tag_set = {tag.lower() for tag in plan.detected_tags if tag}
        automaton = _get_memoized_concept_automaton(concept_tuple, False)
        seed_uids.extend(automaton.match_query_seed_uids(query_lower, term_set, tag_set))

    deduped_seeds = _dedup_str_list(seed_uids)
    if concept_tuple and deduped_seeds:
        hierarchy_index = _get_memoized_hierarchy_index(concept_tuple)
        expanded_uids = hierarchy_index.resolve_closure(
            deduped_seeds,
            direction=expand_direction,
        )
        if not include_self:
            seed_set = set(deduped_seeds)
            expanded_uids = [uid for uid in expanded_uids if uid not in seed_set]
    else:
        expanded_uids = list(deduped_seeds) if include_self else []

    context["_expanded_concept_uids"] = expanded_uids

    recall_port = context.get("concept_recall_port")
    port_used = callable(recall_port)
    hits: list[RecallHit] = []
    if callable(recall_port):
        raw_hits = await _maybe_await(recall_port(plan, expanded_uids, context))
        if isinstance(raw_hits, Sequence) and not isinstance(raw_hits, (str, bytes)):
            hits.extend(item for item in raw_hits if isinstance(item, RecallHit))

    limited = hits[: max(limit, 0)]
    for idx, hit in enumerate(limited, start=1):
        hit.channel = "concept"
        hit.channel_scores["concept"] = hit.score
        hit.rank = idx
        if expanded_uids and not hit.concept_uids:
            hit.concept_uids = list(expanded_uids)

    metrics["recall_concept"] = {
        "seed_count": len(deduped_seeds),
        "expanded_count": len(expanded_uids),
        "hit_count": len(limited),
        "port_used": port_used,
    }
    return limited


async def _handle_evidence_applicability(
    node_input: Any,
    params: dict[str, Any],
    context: dict[str, Any],
) -> list[RecallHit]:
    """执行 ``evidence.applicability@1.0.0``：对召回证据执行开放世界多条款隔离适用性标注与可选过滤。"""
    hits = _coerce_hits(node_input)
    filter_excluded = bool(params.get("filter_excluded", False))
    filter_mismatched = bool(params.get("filter_mismatched", False))
    metrics = _get_metrics_bucket(context)

    raw_facts = context.get("query_facts")
    facts: Mapping[str, Any] = raw_facts if isinstance(raw_facts, Mapping) else {}

    rules_port = context.get("applicability_rules_port")
    port_used = callable(rules_port)
    raw_rules: Any
    if callable(rules_port):
        raw_rules = await _maybe_await(rules_port(hits, context))
    else:
        raw_rules = context.get("applicability_rules")

    if raw_rules is None:
        empty_summary = evaluate_clauses_with_isolation([], facts)
        context["_applicability_summary"] = empty_summary
        metrics["applicability"] = {
            "input_hits": len(hits),
            "output_hits": len(hits),
            "rules_evaluated": 0,
            "overall_status": empty_summary["overall_status"],
            "port_used": port_used,
        }
        return hits

    per_hit_rules: dict[str, list[ClauseApplicabilityRule | Mapping[str, Any]]] = {}
    global_rules: list[ClauseApplicabilityRule | Mapping[str, Any]] = []

    if isinstance(raw_rules, Mapping):
        seen_keys: set[str] = set()
        for key, bucket in raw_rules.items():
            if not isinstance(bucket, Sequence) or isinstance(bucket, (str, bytes)):
                continue
            bucket_rules = [item for item in bucket if isinstance(item, (ClauseApplicabilityRule, Mapping))]
            per_hit_rules[str(key)] = bucket_rules
            for rule_item in bucket_rules:
                dedup_key = _rule_dedup_key(rule_item)
                if dedup_key not in seen_keys:
                    seen_keys.add(dedup_key)
                    global_rules.append(rule_item)
    elif isinstance(raw_rules, Sequence) and not isinstance(raw_rules, (str, bytes)):
        global_rules = [item for item in raw_rules if isinstance(item, (ClauseApplicabilityRule, Mapping))]

    overall_summary = evaluate_clauses_with_isolation(global_rules, facts)
    context["_applicability_summary"] = overall_summary

    rules_by_chunk_uid: dict[str, list[int]] = {}
    rules_by_doc_uid: dict[str, list[int]] = {}
    rules_by_clause_id: dict[str, list[int]] = {}
    has_any_scoped_rule = False
    if not per_hit_rules and global_rules:
        for rule_idx, rule_item in enumerate(global_rules):
            r_chunk_uid, r_doc_uid, r_clause_id = _extract_rule_binding(rule_item)
            if r_chunk_uid is not None:
                has_any_scoped_rule = True
                rules_by_chunk_uid.setdefault(r_chunk_uid, []).append(rule_idx)
            if r_doc_uid is not None:
                has_any_scoped_rule = True
                rules_by_doc_uid.setdefault(r_doc_uid, []).append(rule_idx)
            if r_clause_id:
                rules_by_clause_id.setdefault(r_clause_id, []).append(rule_idx)

    output_hits: list[RecallHit] = []
    filtered_count = 0
    for hit in hits:
        chunk = hit.chunk
        matched_rules: list[ClauseApplicabilityRule | Mapping[str, Any]] = []
        if per_hit_rules:
            if chunk.chunk_uid in per_hit_rules:
                matched_rules.extend(per_hit_rules[chunk.chunk_uid])
            elif chunk.doc_uid in per_hit_rules:
                matched_rules.extend(per_hit_rules[chunk.doc_uid])
        elif global_rules:
            matched_indices: set[int] = set()
            if chunk.chunk_uid in rules_by_chunk_uid:
                matched_indices.update(rules_by_chunk_uid[chunk.chunk_uid])
            if chunk.doc_uid in rules_by_doc_uid:
                matched_indices.update(rules_by_doc_uid[chunk.doc_uid])
            if chunk.node_id and chunk.node_id in rules_by_clause_id:
                matched_indices.update(rules_by_clause_id[chunk.node_id])
            if chunk.chunk_uid in rules_by_clause_id:
                matched_indices.update(rules_by_clause_id[chunk.chunk_uid])
            if matched_indices:
                matched_rules = [global_rules[idx] for idx in sorted(matched_indices)]
            elif not has_any_scoped_rule:
                matched_rules = list(global_rules)

        if matched_rules:
            hit_eval = evaluate_clauses_with_isolation(matched_rules, facts)
            hit.applicability = hit_eval
            hit_status = hit_eval["overall_status"]
            if (filter_excluded and hit_status == "excluded") or (filter_mismatched and hit_status == "mismatched"):
                filtered_count += 1
                continue

        output_hits.append(hit)

    for idx, hit in enumerate(output_hits, start=1):
        hit.rank = idx

    metrics["applicability"] = {
        "input_hits": len(hits),
        "output_hits": len(output_hits),
        "filtered_hits": filtered_count,
        "rules_evaluated": len(global_rules),
        "overall_status": overall_summary["overall_status"],
        "port_used": port_used,
    }
    return output_hits


def build_ontology_ingest_handlers() -> dict[str, Callable[..., Any]]:
    """构造全部 4 个领域本体入库增强算子的处理函数映射表。"""
    return {
        "ontology.link@1.0.0": _handle_ontology_link,
        "ontology.extract@1.0.0": _handle_ontology_extract,
        "ontology.validate@1.0.0": _handle_ontology_validate,
        "ontology.resolve@1.0.0": _handle_ontology_resolve,
    }


def build_ontology_retrieve_handlers() -> dict[str, Callable[..., Any]]:
    """构造全部 2 个领域本体在线检索算子的处理函数映射表。"""
    return {
        "recall.concept@1.0.0": _handle_recall_concept,
        "evidence.applicability@1.0.0": _handle_evidence_applicability,
    }


def build_ontology_handlers() -> dict[str, Callable[..., Any]]:
    """构造全部 6 个领域本体算子（入库 + 检索）的处理函数映射表。"""
    return {
        **build_ontology_ingest_handlers(),
        **build_ontology_retrieve_handlers(),
    }


__all__ = [
    "ONTOLOGY_OPERATOR_SPECS",
    "ApplicabilityRulesPort",
    "ConceptRecallPort",
    "OntologyExtractPort",
    "OntologyLinkPort",
    "OntologyResolvePort",
    "OntologyValidatePort",
    "build_ontology_handlers",
    "build_ontology_ingest_handlers",
    "build_ontology_retrieve_handlers",
]
