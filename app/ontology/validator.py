# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:20:00
# @Author  : yangyuexiong
# @File    : validator.py
"""领域本体断言载荷、定义域签名与属性 Schema 校验器。"""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.ontology.hierarchy import ConceptHierarchyIndex, ConceptNode, get_ancestor_uids

_SUPPORTED_VALUE_TYPES: frozenset[str] = frozenset(
    {
        "string",
        "number",
        "integer",
        "boolean",
        "enum",
        "entity_ref",
        "object",
    },
)


@dataclass(frozen=True, slots=True)
class ValidationIssue:
    """单条断言载荷校验问题明细。"""

    field: str
    code: str
    message: str

    def to_dict(self) -> dict[str, str]:
        """序列化为可 JSON 传输的问题明细字典。"""
        return {
            "field": self.field,
            "code": self.code,
            "message": self.message,
        }


@dataclass(frozen=True, slots=True)
class AssertionValidationResult:
    """断言载荷结构与语义约束校验结果。"""

    valid: bool
    issues: list[ValidationIssue] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """序列化为可 JSON 传输的校验结果字典。"""
        return {
            "valid": self.valid,
            "issues": [issue.to_dict() for issue in self.issues],
        }


def _is_empty_value(value: Any) -> bool:
    """判断值是否为空（None、空白字符串或空容器）。"""
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, dict, tuple, set)):
        return len(value) == 0
    return False


def _in_enum(value: Any, allowed_values: Sequence[Any]) -> bool:
    """执行布尔类型安全的枚举成员判断，避免 True == 1 误匹配。"""
    return any(value == option and isinstance(value, bool) is isinstance(option, bool) for option in allowed_values)


def _extract_allowed_units(schema: Mapping[str, Any]) -> list[str]:
    """从属性 Schema 提取允许的计量单位白名单列表。"""
    units: list[str] = []
    single_unit = schema.get("unit")
    if isinstance(single_unit, str) and single_unit.strip():
        units.append(single_unit.strip())
    for key in ("allowed_units", "units"):
        raw_units = schema.get(key)
        if isinstance(raw_units, Sequence) and not isinstance(raw_units, (str, bytes)):
            for item in raw_units:
                if isinstance(item, str) and item.strip() and item.strip() not in units:
                    units.append(item.strip())
    return units


def _validate_value_against_schema(
    value_json: Any,
    schema: Mapping[str, Any],
    *,
    field_prefix: str,
    issues: list[ValidationIssue],
) -> None:
    """按属性 Schema 校验单个值或嵌套对象的类型、枚举、数值范围、单位与必填字段。"""
    is_required = schema.get("required") is True
    nullable = bool(schema.get("nullable", False))
    expected_type_raw = schema.get("type")
    expected_type = str(expected_type_raw).strip().lower() if expected_type_raw is not None else None

    if value_json is None:
        if is_required or (expected_type is not None and not nullable):
            issues.append(
                ValidationIssue(
                    field=field_prefix,
                    code="REQUIRED_FIELD",
                    message=f"字段 {field_prefix} 不能为空",
                ),
            )
        return

    if is_required and _is_empty_value(value_json):
        issues.append(
            ValidationIssue(
                field=field_prefix,
                code="REQUIRED_FIELD",
                message=f"字段 {field_prefix} 不能为空值",
            ),
        )
        return

    raw_val: Any = value_json
    raw_unit: Any = None
    if isinstance(value_json, Mapping):
        if "unit" in value_json:
            raw_unit = value_json.get("unit")
        if expected_type in ("number", "integer", "string", "boolean", "enum") and "value" in value_json:
            raw_val = value_json.get("value")

    if expected_type is not None:
        if expected_type not in _SUPPORTED_VALUE_TYPES:
            issues.append(
                ValidationIssue(
                    field=f"{field_prefix}.type",
                    code="UNSUPPORTED_TYPE",
                    message=f"不支持的属性值类型声明: {expected_type}",
                ),
            )
        elif expected_type == "string":
            if not isinstance(raw_val, str):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="TYPE_MISMATCH",
                        message=f"字段 {field_prefix} 期望 string，实际为 {type(raw_val).__name__}",
                    ),
                )
            elif bool(schema.get("non_empty", False)) and not raw_val.strip():
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="REQUIRED_FIELD",
                        message=f"字段 {field_prefix} 不能为空白字符串",
                    ),
                )
        elif expected_type == "number":
            if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)) or not math.isfinite(float(raw_val)):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="TYPE_MISMATCH",
                        message=f"字段 {field_prefix} 期望有限数值 number，实际为 {raw_val!r}",
                    ),
                )
        elif expected_type == "integer":
            if isinstance(raw_val, bool) or not isinstance(raw_val, int):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="TYPE_MISMATCH",
                        message=f"字段 {field_prefix} 期望整数 integer，实际为 {type(raw_val).__name__}",
                    ),
                )
        elif expected_type == "boolean":
            if not isinstance(raw_val, bool):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="TYPE_MISMATCH",
                        message=f"字段 {field_prefix} 期望布尔值 boolean，实际为 {type(raw_val).__name__}",
                    ),
                )
        elif expected_type == "enum":
            allowed_enum = schema.get("enum") if "enum" in schema else schema.get("allowed_values")
            if not isinstance(allowed_enum, Sequence) or isinstance(allowed_enum, (str, bytes)) or not allowed_enum:
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="ENUM_SCHEMA_INVALID",
                        message=f"字段 {field_prefix} 声明为 enum 类型但未配置有效枚举候选集",
                    ),
                )
            elif not _in_enum(raw_val, allowed_enum):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="ENUM_MISMATCH",
                        message=f"字段 {field_prefix} 取值 {raw_val!r} 不在允许枚举值 {list(allowed_enum)} 内",
                    ),
                )
        elif expected_type == "entity_ref":
            valid_ref = False
            if isinstance(raw_val, str) and raw_val.strip():
                valid_ref = True
            elif isinstance(raw_val, Mapping):
                for ref_key in ("entity_uid", "uid", "ref"):
                    ref_candidate = raw_val.get(ref_key)
                    if isinstance(ref_candidate, str) and ref_candidate.strip():
                        valid_ref = True
                        break
            if not valid_ref:
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="INVALID_ENTITY_REF",
                        message=f"字段 {field_prefix} 必须为非空实体引用标识或包含 entity_uid 的映射对象",
                    ),
                )
        elif expected_type == "object" and not isinstance(raw_val, Mapping):
            issues.append(
                ValidationIssue(
                    field=field_prefix,
                    code="TYPE_MISMATCH",
                    message=f"字段 {field_prefix} 期望 object 映射对象，实际为 {type(raw_val).__name__}",
                ),
            )

    # 非 enum 类型上也可附加允许枚举约束
    if expected_type != "enum":
        extra_enum = schema.get("enum") if "enum" in schema else schema.get("allowed_values")
        if isinstance(extra_enum, Sequence) and not isinstance(extra_enum, (str, bytes)) and len(extra_enum) > 0 and not _in_enum(raw_val, extra_enum):
            issues.append(
                ValidationIssue(
                    field=field_prefix,
                    code="ENUM_MISMATCH",
                    message=f"字段 {field_prefix} 取值 {raw_val!r} 不在允许枚举值 {list(extra_enum)} 内",
                ),
            )

    # 数值上下界约束校验
    min_bound = schema.get("min") if "min" in schema else schema.get("minimum")
    max_bound = schema.get("max") if "max" in schema else schema.get("maximum")
    if (min_bound is not None or max_bound is not None) and not isinstance(raw_val, bool) and isinstance(raw_val, (int, float)):
        numeric_val = float(raw_val)
        if math.isfinite(numeric_val):
            if min_bound is not None and numeric_val < float(min_bound):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="RANGE_MIN",
                        message=f"字段 {field_prefix} 数值 {raw_val} 小于允许下限 {min_bound}",
                    ),
                )
            if max_bound is not None and numeric_val > float(max_bound):
                issues.append(
                    ValidationIssue(
                        field=field_prefix,
                        code="RANGE_MAX",
                        message=f"字段 {field_prefix} 数值 {raw_val} 大于允许上限 {max_bound}",
                    ),
                )

    # 计量单位兼容性校验
    allowed_units = _extract_allowed_units(schema)
    unit_required = bool(schema.get("unit_required", False))
    if allowed_units:
        if raw_unit is None:
            if unit_required or (isinstance(value_json, Mapping) and "unit" in value_json):
                issues.append(
                    ValidationIssue(
                        field=f"{field_prefix}.unit" if field_prefix != "value_json" else "unit",
                        code="UNIT_REQUIRED",
                        message=f"字段 {field_prefix} 缺少必填计量单位，允许单位: {allowed_units}",
                    ),
                )
        elif not isinstance(raw_unit, str) or raw_unit.strip() not in allowed_units:
            issues.append(
                ValidationIssue(
                    field=f"{field_prefix}.unit" if field_prefix != "value_json" else "unit",
                    code="UNIT_MISMATCH",
                    message=f"字段 {field_prefix} 单位 {raw_unit!r} 不兼容，允许单位: {allowed_units}",
                ),
            )
    elif unit_required and (not isinstance(raw_unit, str) or not raw_unit.strip()):
        issues.append(
            ValidationIssue(
                field=f"{field_prefix}.unit" if field_prefix != "value_json" else "unit",
                code="UNIT_REQUIRED",
                message=f"字段 {field_prefix} 缺少必填计量单位",
            ),
        )

    # 对象必填子字段与嵌套属性约束校验
    if isinstance(value_json, Mapping):
        raw_required_fields: Any = schema.get("required_fields")
        if raw_required_fields is None and isinstance(schema.get("required"), Sequence) and not isinstance(schema.get("required"), (str, bytes)):
            raw_required_fields = schema.get("required")

        if isinstance(raw_required_fields, Sequence) and not isinstance(raw_required_fields, (str, bytes)):
            for req_field in raw_required_fields:
                req_key = str(req_field)
                if req_key not in value_json or _is_empty_value(value_json.get(req_key)):
                    issues.append(
                        ValidationIssue(
                            field=req_key,
                            code="REQUIRED_FIELD",
                            message=f"缺少必填非空字段: {req_key}",
                        ),
                    )

        nested_properties = schema.get("properties")
        if isinstance(nested_properties, Mapping):
            for prop_name, prop_schema in nested_properties.items():
                if not isinstance(prop_schema, Mapping):
                    continue
                prop_key = str(prop_name)
                if prop_key in value_json:
                    _validate_value_against_schema(
                        value_json[prop_key],
                        prop_schema,
                        field_prefix=prop_key,
                        issues=issues,
                    )
                elif prop_schema.get("required") is True:
                    issues.append(
                        ValidationIssue(
                            field=prop_key,
                            code="REQUIRED_FIELD",
                            message=f"缺少必填非空字段: {prop_key}",
                        ),
                    )


def validate_assertion_payload(
    *,
    predicate: str,
    value_json: Any,
    property_schema: Mapping[str, Any] | None = None,
    subject_concept_uid: str | None = None,
    allowed_domain_uids: Sequence[str] | None = None,
    concept_nodes: Sequence[ConceptNode] | None = None,
    hierarchy_index: ConceptHierarchyIndex | None = None,
) -> AssertionValidationResult:
    """校验领域本体断言载荷的定义域概念成员资格与属性类型/范围/单位约束。

    Args:
        predicate: 断言谓词名称（非空字符串）。
        value_json: 断言载荷值（支持标量、带单位对象或结构化字典）。
        property_schema: 可选属性约束 Schema（支持 ``type``、``enum``、``min``/``max``、
            ``unit``/``allowed_units``、``required``/``required_fields``、``properties``）。
        subject_concept_uid: 可选断言主语所属受控概念标识。
        allowed_domain_uids: 可选谓词允许的定义域概念标识列表（或其已展开的层级闭包）。
        concept_nodes: 可选概念层级节点序列；提供时自动展开 ``subject_concept_uid`` 的祖先闭包进行定义域继承判定。
        hierarchy_index: 可选预编译概念层级索引；提供时复用已有父子映射避免重复建表。

    Returns:
        包含校验通过标记与结构化问题列表的 ``AssertionValidationResult``。
    """
    issues: list[ValidationIssue] = []

    if not isinstance(predicate, str) or not predicate.strip():
        issues.append(
            ValidationIssue(
                field="predicate",
                code="REQUIRED_FIELD",
                message="断言谓词不能为空",
            ),
        )

    effective_domain_uids: Sequence[str] | None = allowed_domain_uids
    if effective_domain_uids is None and property_schema is not None:
        schema_domains = property_schema.get("allowed_domain_uids")
        if schema_domains is None:
            schema_domains = property_schema.get("domain_uids")
        if isinstance(schema_domains, Sequence) and not isinstance(schema_domains, (str, bytes)):
            effective_domain_uids = [str(uid) for uid in schema_domains if str(uid).strip()]

    if effective_domain_uids is not None and len(effective_domain_uids) > 0:
        allowed_set = {str(uid) for uid in effective_domain_uids if str(uid).strip()}
        if not subject_concept_uid or not subject_concept_uid.strip():
            issues.append(
                ValidationIssue(
                    field="subject_concept_uid",
                    code="DOMAIN_REQUIRED",
                    message="缺少主语概念标识，无法满足谓词定义域约束",
                ),
            )
        else:
            if hierarchy_index is not None:
                subject_lineage = set(hierarchy_index.get_ancestor_uids(subject_concept_uid, include_self=True))
            elif concept_nodes is not None:
                subject_lineage = set(get_ancestor_uids(concept_nodes, subject_concept_uid, include_self=True))
            else:
                subject_lineage = {subject_concept_uid}
            if not (subject_lineage & allowed_set):
                issues.append(
                    ValidationIssue(
                        field="subject_concept_uid",
                        code="DOMAIN_MISMATCH",
                        message=f"主语概念 {subject_concept_uid} 不在允许的定义域概念集合 {sorted(allowed_set)} 内",
                    ),
                )

    if property_schema is not None:
        _validate_value_against_schema(
            value_json,
            property_schema,
            field_prefix="value_json",
            issues=issues,
        )

    return AssertionValidationResult(valid=len(issues) == 0, issues=issues)


__all__ = [
    "AssertionValidationResult",
    "ValidationIssue",
    "validate_assertion_payload",
]
