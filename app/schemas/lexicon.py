# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:38:00
# @Author  : yangyuexiong
# @File    : lexicon.py
"""语料词库冷启动、IK 扩展词典与同义词查询接口契约模型。"""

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
    term: str = Field(description="规范词条名称")
    aliases: list[str] = Field(default_factory=list, description="关联同义词或简称列表")
    dimension: str = Field(description="所属词库或标签维度")
    doc_freq: int = Field(ge=0, description="语料文档频次")


class SynonymListOut(BaseModel):
    """知识库有效同义词列表与展开映射响应模型。"""

    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    total: int = Field(ge=0, description="有效同义词记录总数")
    synonyms: dict[str, list[str]] = Field(default_factory=dict, description="用于检索查询扩展的双向同义词映射表")
    items: list[SynonymEntryOut] = Field(default_factory=list, description="同义词明细列表")


__all__ = [
    "LexiconBootstrapIn",
    "LexiconBootstrapOut",
    "SynonymEntryOut",
    "SynonymListOut",
]
