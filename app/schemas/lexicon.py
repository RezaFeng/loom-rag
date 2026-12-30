# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:32:00
# @Author  : yangyuexiong
# @File    : lexicon.py
"""受控词库冷启动、YAML/CSV 词包导入导出、馆藏标签地图与同义词审核契约模型。"""

from pydantic import BaseModel, Field


class LexiconBootstrapIn(BaseModel):
    """触发语料库词库冷启动扫描的可选参数契约。"""

    min_freq: int = Field(default=2, ge=1, le=100, description="高频词条最小出现频次阈值", examples=[2])
    max_terms: int = Field(default=500, ge=1, le=5000, description="单次最多提取的词条数量上限", examples=[500])
    min_term_len: int = Field(default=2, ge=2, le=16, description="中文领域词条最小字符长度", examples=[2])
    max_term_len: int = Field(default=8, ge=2, le=32, description="中文领域词条最大字符长度", examples=[8])


class LexiconBootstrapOut(BaseModel):
    """语料库词库冷启动执行统计响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    scanned_docs: int = Field(ge=0, description="扫描到的生效文档数量")
    scanned_chunks: int = Field(ge=0, description="扫描到的生效切块数量")
    extracted_terms: int = Field(ge=0, description="提取出的候选高频领域词条数")
    upserted_terms: int = Field(ge=0, description="成功写入或更新的词库词条数")
    created_terms: int = Field(ge=0, description="本次新建的词库词条数")
    updated_terms: int = Field(ge=0, description="本次更新频次或别名的词库词条数")
    extracted_synonyms: int = Field(ge=0, description="从语料中识别的同义词/简称组数")
    upserted_synonyms: int = Field(ge=0, description="成功写入或更新的同义词映射组数")
    sample_terms: list[str] = Field(default_factory=list, description="提取词条样例列表")


class SynonymEntryOut(BaseModel):
    """单条知识库同义词映射条目。"""

    id: int = Field(ge=1, description="词条主键 ID")
    concept_uid: str = Field(default="", description="概念全局唯一标识")
    term: str = Field(description="规范词条名称")
    aliases: list[str] = Field(default_factory=list, description="关联同义词或简称列表")
    dimension: str = Field(description="所属词库或标签维度")
    description: str = Field(default="", description="权威术语释义或业务说明")
    review_status: str = Field(default="ENFORCED", description="审核生效状态")
    doc_freq: int = Field(ge=0, description="语料文档频次")


class SynonymListOut(BaseModel):
    """知识库有效同义词列表与展开映射响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    total: int = Field(ge=0, description="有效同义词记录总数")
    synonyms: dict[str, list[str]] = Field(default_factory=dict, description="用于检索查询扩展的双向同义词映射表")
    items: list[SynonymEntryOut] = Field(default_factory=list, description="同义词明细列表")


class LexiconSynonymUpsertIn(BaseModel):
    """管理员手工新增或更新受控同义词的请求契约。"""

    canonical_name: str = Field(min_length=1, max_length=128, description="规范术语名称")
    aliases: list[str] = Field(default_factory=list, description="关联同义词或现场简称列表")
    description: str | None = Field(default=None, max_length=1024, description="权威术语释义")
    dimension: str = Field(default="lexicon_synonym", min_length=1, max_length=32, description="所属词库维度")


class LexiconPackageErrorItem(BaseModel):
    """词包批量导入单行校验失败诊断明细。"""

    line: int = Field(ge=1, description="错误所在 1-based 行号")
    field: str = Field(description="触发校验失败的字段名称")
    reason: str = Field(description="具体错误或护栏拒绝原因")


class LexiconPackageImportIn(BaseModel):
    """YAML 或 CSV 分类标签与同义词词包原子导入请求契约。"""

    format: str = Field(default="yaml", description="词包格式（yaml / csv）", examples=["yaml"])
    content: str = Field(min_length=1, max_length=10_485_760, description="YAML 或 CSV 原始文本内容")
    inherited_kb_ids: list[str] | None = Field(default=None, description="可选覆盖设置的同租户只读继承模板库标识列表")


class LexiconPackageImportOut(BaseModel):
    """词包原子导入统计响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    format: str = Field(description="规范化词包格式")
    created: int = Field(ge=0, description="本次新建的标签/同义词条数")
    updated: int = Field(ge=0, description="本次更新的标签/同义词条数")
    unchanged: int = Field(ge=0, description="幂等未变更的标签/同义词条数")
    total: int = Field(ge=0, description="本次词包去重后的总条目数")
    inherited_kb_ids: list[str] = Field(default_factory=list, description="当前生效的只读继承模板库标识列表")


class LexiconPackageExportOut(BaseModel):
    """词包确定性导出响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    format: str = Field(description="导出格式（yaml / csv）")
    include_inherited: bool = Field(description="是否包含只读继承的公共模板库定义")
    inherited_kb_ids: list[str] = Field(default_factory=list, description="关联的只读继承模板库标识列表")
    tag_count: int = Field(ge=0, description="导出的分类标签条目数")
    synonym_count: int = Field(ge=0, description="导出的受控同义词条目数")
    content: str = Field(description="导出生成的 YAML 或 CSV 文本")


class TaxonomyInheritanceIn(BaseModel):
    """配置知识库只读继承公共模板库的请求契约。"""

    inherited_kb_ids: list[str] = Field(default_factory=list, description="同租户公共基础模板库标识有序列表")


class TaxonomyInheritanceOut(BaseModel):
    """知识库模板继承配置响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    module_code: str = Field(description="本体/词库模块编码")
    inherited_kb_ids: list[str] = Field(default_factory=list, description="当前生效的只读继承模板库列表")
    revision: int = Field(ge=1, description="配置乐观锁修订号")


class TaxonomyValueCountOut(BaseModel):
    """单个标签值在当前生效文档集合中的统计项。"""

    value: str = Field(description="标签规范值")
    facet: str = Field(description="完整 dimension:value 分面过滤词元")
    doc_count: int = Field(ge=0, description="包含该标签的当前生效可见文档数")


class TaxonomyDimensionSummaryOut(BaseModel):
    """单个标签维度的有界 Top-N 分布与溢出计数。"""

    dimension: str = Field(description="标签维度名称")
    total_values: int = Field(ge=0, description="该维度下的标签值总数")
    overflow_value_count: int = Field(ge=0, description="因 Top-N 截断未展示的剩余标签值个数")
    values: list[TaxonomyValueCountOut] = Field(default_factory=list, description="按文档频次降序截断的标签值分布")


class TaxonomySummaryOut(BaseModel):
    """面向检索与上游智能体的知识库有界『馆藏标签地图』。"""

    kb_id: str = Field(description="知识库标识")
    active_doc_count: int = Field(ge=0, description="当前生效可见文档总数")
    total_dimensions: int = Field(ge=0, description="已配置或已使用的标签维度总数")
    overflow_dimension_count: int = Field(ge=0, description="因维度上限截断未展示的剩余维度数")
    dimensions: list[TaxonomyDimensionSummaryOut] = Field(default_factory=list, description="有界截断后的各维度标签分布列表")


class LexiconCandidateItemOut(BaseModel):
    """待审池中的单条候选同义词/概念条目。"""

    id: int = Field(ge=1, description="概念主键 ID")
    concept_uid: str = Field(description="概念全局唯一标识")
    dimension: str = Field(description="所属词库维度")
    canonical_name: str = Field(description="规范词条名称")
    aliases: list[str] = Field(default_factory=list, description="候选同义词或简称列表")
    description: str = Field(default="", description="抽取的术语释义或说明")
    review_status: str = Field(description="审核状态（ADVISORY/ENFORCED/REJECTED）")
    source_doc_uid: str | None = Field(default=None, description="来源文档唯一标识")
    doc_freq: int = Field(ge=0, description="语料文档频次")


class LexiconCandidateListOut(BaseModel):
    """待审候选词库分页/全量列表响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    review_status: str = Field(description="筛选的审核状态")
    total: int = Field(ge=0, description="匹配候选词条总数")
    items: list[LexiconCandidateItemOut] = Field(default_factory=list, description="候选词条明细列表")


class LexiconCandidateReviewIn(BaseModel):
    """审核候选同义词（转正 ENFORCED 或驳回写入负例指纹）的请求契约。"""

    action: str = Field(description="审核动作：APPROVE 或 REJECT", examples=["APPROVE"])
    canonical_name: str | None = Field(default=None, max_length=128, description="审核修订后的规范名称")
    aliases: list[str] | None = Field(default=None, description="审核修订后的同义词列表")
    description: str | None = Field(default=None, max_length=1024, description="审核修订后的权威术语释义")


class LexiconCandidateReviewOut(BaseModel):
    """候选同义词审核结果响应模型。"""

    id: int = Field(ge=1, description="概念主键 ID")
    concept_uid: str = Field(description="概念全局唯一标识")
    dimension: str = Field(description="所属词库维度")
    canonical_name: str = Field(description="生效规范名称")
    aliases: list[str] = Field(default_factory=list, description="生效同义词列表")
    description: str = Field(default="", description="生效术语释义")
    review_status: str = Field(description="审核后状态（ENFORCED 或 REJECTED）")
    action: str = Field(description="执行的审核动作")
    rejected_fingerprints: list[str] = Field(default_factory=list, description="已登记的驳回负例指纹列表")


__all__ = [
    "LexiconBootstrapIn",
    "LexiconBootstrapOut",
    "LexiconCandidateItemOut",
    "LexiconCandidateListOut",
    "LexiconCandidateReviewIn",
    "LexiconCandidateReviewOut",
    "LexiconPackageErrorItem",
    "LexiconPackageExportOut",
    "LexiconPackageImportIn",
    "LexiconPackageImportOut",
    "LexiconSynonymUpsertIn",
    "SynonymEntryOut",
    "SynonymListOut",
    "TaxonomyDimensionSummaryOut",
    "TaxonomyInheritanceIn",
    "TaxonomyInheritanceOut",
    "TaxonomySummaryOut",
    "TaxonomyValueCountOut",
]
