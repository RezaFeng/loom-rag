# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 02:35:00
# @Author  : yangyuexiong
# @File    : table.py
"""结构化表格目录查询与只读聚合 DSL 接口契约模型。"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

TableFilterOp = Literal["eq", "ne", "gt", "gte", "lt", "lte", "in", "contains"]
TableAggFunc = Literal["count", "sum", "avg", "min", "max"]
TableSortDirection = Literal["asc", "desc"]


class TableMetaOut(BaseModel):
    """结构化表格目录元数据响应模型。"""

    table_uid: str = Field(description="表格全局唯一标识")
    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    doc_uid: str = Field(description="所属文档唯一标识")
    doc_title: str = Field(description="所属文档标题")
    doc_version: int = Field(ge=1, description="所属文档版本号")
    build_uid: str = Field(description="所属构建唯一标识")
    table_title: str | None = Field(default=None, description="表格标题")
    kv_context: dict[str, Any] | None = Field(default=None, description="表格上方剥离的 KV 上下文")
    table_schema: dict[str, Any] = Field(default_factory=dict, description="列类型、单位映射与原始列名元数据")
    columns: list[str] = Field(default_factory=list, description="规范化后的白名单列名列表")
    row_count: int = Field(ge=0, description="有效数据行数")
    parquet_object_key: str = Field(description="列存压缩对象存储键")


class TableFilterIn(BaseModel):
    """单条结构化表格过滤条件契约。"""

    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1, max_length=256, description="目标列名")
    op: TableFilterOp = Field(description="过滤操作符（eq/ne/gt/gte/lt/lte/in/contains）")
    value: Any = Field(description="过滤比较值")


class TableAggregationIn(BaseModel):
    """单条结构化表格聚合计算规则契约。"""

    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1, max_length=256, description="聚合目标列名（count 支持 '*'）")
    func: TableAggFunc = Field(description="聚合函数（count/sum/avg/min/max）")
    alias: str | None = Field(default=None, min_length=1, max_length=256, description="可选输出列别名")


class TableOrderByIn(BaseModel):
    """单条结构化表格排序规则契约。"""

    model_config = ConfigDict(extra="forbid")

    column: str = Field(min_length=1, max_length=256, description="排序目标列名")
    direction: TableSortDirection = Field(default="asc", description="排序方向（asc/desc）")


class TableQueryIn(BaseModel):
    """结构化表格只读查询 DSL 请求契约（硬限 limit <= 50）。"""

    model_config = ConfigDict(extra="forbid")

    select: list[str] | None = Field(default=None, max_length=100, description="白名单投影列名列表")
    filters: list[TableFilterIn] = Field(default_factory=list, max_length=50, description="过滤条件列表")
    group_by: list[str] = Field(default_factory=list, max_length=20, description="分组列名列表")
    aggregations: list[TableAggregationIn] = Field(default_factory=list, max_length=30, description="聚合计算规则列表")
    order_by: list[TableOrderByIn] = Field(default_factory=list, max_length=10, description="多列排序规则列表")
    limit: int = Field(default=20, ge=1, le=50, description="返回行数上限（硬上限 50）")
    auto_correct_columns: bool = Field(default=False, description="是否对高置信度拼写偏差列名自动纠偏")


class ColumnNumericStatsOut(BaseModel):
    """单个数值列在全量过滤命中集上的统计摘要。"""

    count: int = Field(ge=0, description="非空数值条目数")
    min: float | None = Field(default=None, description="全量最小值")
    max: float | None = Field(default=None, description="全量最大值")
    sum: float | None = Field(default=None, description="全量总和")
    avg: float | None = Field(default=None, description="全量平均值")
    unit: str | None = Field(default=None, description="识别出的数值单位")


class TableSummaryStatsOut(BaseModel):
    """截断前全量命中数据集统计摘要响应模型。"""

    total_matched_rows: int = Field(ge=0, description="截断前过滤命中的总行数")
    returned_rows: int = Field(ge=0, description="本次实际返回的行数")
    truncated: bool = Field(default=False, description="是否触发 limit 截断")
    columns: dict[str, ColumnNumericStatsOut] = Field(default_factory=dict, description="各数值列全量统计摘要")


class TableQueryOut(BaseModel):
    """结构化表格只读查询响应模型。"""

    table_uid: str = Field(description="表格全局唯一标识")
    doc_uid: str = Field(description="所属文档唯一标识")
    doc_title: str = Field(description="所属文档标题")
    build_uid: str = Field(description="所属生效构建标识")
    table_title: str | None = Field(default=None, description="表格标题")
    columns: list[str] = Field(default_factory=list, description="输出列名顺序")
    column_types: dict[str, str] = Field(default_factory=dict, description="各输出列推导类型")
    column_units: dict[str, str | None] = Field(default_factory=dict, description="各输出列识别单位")
    rows: list[dict[str, Any]] = Field(default_factory=list, description="清洗后的结构化结果行（上限 50 行）")
    raw_rows: list[dict[str, str]] | None = Field(default=None, description="非聚合查询对应的原始展示文本行")
    total_matched_rows: int = Field(ge=0, description="全量命中行数")
    returned_rows: int = Field(ge=0, description="本次返回行数")
    truncated: bool = Field(default=False, description="是否触发 limit 截断")
    summary_stats: TableSummaryStatsOut = Field(description="截断前全量命中集数值统计摘要")
    column_corrections: dict[str, str] = Field(default_factory=dict, description="自动纠偏后的列名映射记录")


__all__ = [
    "ColumnNumericStatsOut",
    "TableAggFunc",
    "TableAggregationIn",
    "TableFilterIn",
    "TableFilterOp",
    "TableMetaOut",
    "TableOrderByIn",
    "TableQueryIn",
    "TableQueryOut",
    "TableSortDirection",
    "TableSummaryStatsOut",
]
