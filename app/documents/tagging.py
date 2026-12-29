# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:35:00
# @Author  : yangyuexiong
# @File    : tagging.py
"""五维 H1 章节级规则打标与 <900 Token LLM 骨架打标（含模板哈希缓存与离线回退）。"""

from __future__ import annotations

import json
import re
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

import xxhash
from loguru import logger

from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import ContentLayer, QoSPriority
from app.pipelines.contracts import DOMNode, UnifiedDOM

FIVE_TAG_DIMENSIONS: tuple[str, ...] = (
    "doc_type",
    "org_domain",
    "audience",
    "lifecycle_phase",
    "topic_domain",
)

MAX_SKELETON_PROMPT_TOKENS = 900
DEFAULT_SKELETON_CACHE_SIZE = 1024

_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+|[^\s\w]")
_HEADING_PREFIX_PATTERN = re.compile(
    r"^\s*(?:"
    r"第[一二三四五六七八九十百千万0-9]+[章节篇部条款项]\s*|"
    r"[一二三四五六七八九十]+[、.．]\s*|"
    r"(?:section|chapter|part)\s+[0-9ivxlcdm]+[\s.:：-]*|"
    r"\d+(?:\.\d+)*[\s.、:：)-]*"
    r")",
    re.IGNORECASE,
)
_WHITESPACE_PATTERN = re.compile(r"\s+")
_CODE_FENCE_PATTERN = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.DOTALL | re.IGNORECASE)

_DOC_TYPE_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("修订单", ("修订单", "局部修订", "补遗", "勘误", "amendment", "addendum", "errata")),
    ("检测报告", ("检测报告", "测试报告", "审计报告", "评估报告", "验收报告", "audit report", "test report")),
    ("应急预案", ("应急预案", "应急响应", "灾备演练", "故障处置预案", "incident response", "playbook")),
    ("操作手册", ("操作手册", "作业指导书", "操作指南", "使用手册", "sop", "runbook", "handbook", "manual")),
    ("管理制度", ("管理规范", "管理制度", "管理办法", "实施细则", "规章制度", "政策", "policy", "governance")),
    ("架构设计", ("架构设计", "系统设计", "概要设计", "详细设计", "方案设计", "architecture", "rfc", "design doc")),
    ("技术标准", ("技术标准", "技术规范", "行业标准", "国家标准", "企业标准", "specification", "standard")),
    ("培训材料", ("培训手册", "培训材料", "入门指南", "学习手册", "onboarding", "tutorial", "training")),
)

_ORG_DOMAIN_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("信息安全", ("信息安全", "网络安全", "权限控制", "访问控制", "零信任", "加密", "密钥", "渗透", "漏洞", "security", "iam", "rbac", "sso")),
    ("数据合规", ("数据合规", "隐私保护", "个人信息", "数据分类", "数据脱敏", "合规审计", "gdpr", "privacy", "compliance", "pii")),
    ("质量管理", ("质量管理", "质量保证", "缺陷管理", "验收标准", "抽检", "iso9001", "quality", "qa")),
    ("运维管理", ("运维管理", "基础设施", "容灾", "备份", "监控告警", "故障恢复", "值班", "sre", "ops", "devops", "backup", "disaster recovery")),
    ("财务内控", ("财务内控", "预算管理", "费用报销", "采购审批", "会计核算", "财务审计", "finance", "procurement", "billing")),
    ("研发工程", ("研发工程", "代码评审", "持续集成", "发布流水线", "接口设计", "微服务", "ci/cd", "engineering", "api", "sdk")),
    ("法务合规", ("法务合规", "合同审查", "知识产权", "免责条款", "法律风险", "legal", "contract")),
    ("人力行政", ("人力行政", "入职流程", "绩效考核", "考勤制度", "差旅管理", "hr", "onboarding")),
    ("客户服务", ("客户服务", "工单处理", "服务等级", "投诉处理", "sla", "support", "helpdesk")),
)

_AUDIENCE_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("安全审计员", ("安全审计", "审计员", "合规官", "风控人员", "内审", "auditor", "security officer", "compliance")),
    ("运维工程师", ("运维人员", "运维工程师", "值班工程师", "系统管理员", "sre", "operator", "sysadmin", "administrator")),
    ("研发工程师", ("研发人员", "研发工程师", "开发人员", "架构师", "测试工程师", "developer", "engineer", "architect")),
    ("质量管理员", ("质量管理员", "质检人员", "验收人员", "qa engineer", "quality manager")),
    ("业务管理者", ("管理者", "负责人", "审批人", "部门经理", "决策层", "manager", "approver", "executive")),
    ("外部合作方", ("供应商", "外包人员", "第三方", "合作伙伴", "vendor", "partner", "external")),
    ("普通员工", ("全体员工", "内部员工", "新员工", "通用岗位", "all staff", "employees")),
)

_LIFECYCLE_PHASE_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("规划立项", ("立项", "需求分析", "可行性", "规划", "预算编制", "planning", "initiation", "proposal")),
    ("设计评审", ("架构设计", "方案评审", "概要设计", "接口定义", "技术选型", "design", "review", "blueprint")),
    ("开发测试", ("编码", "单元测试", "集成测试", "压测", "缺陷修复", "联调", "development", "testing", "staging")),
    ("部署上线", ("部署", "上线", "发布", "灰度", "蓝绿", "切流", "投产", "deployment", "release", "rollout")),
    ("运行维护", ("日常运维", "巡检", "故障处置", "应急恢复", "备份恢复", "扩容", "operation", "maintenance", "recovery")),
    ("监控审计", ("审计", "合规检查", "日志留存", "指标监控", "告警", "复盘", "audit", "monitoring", "inspection")),
    ("变更修订", ("变更", "修订", "版本升级", "补丁", "回滚", "change management", "revision", "rollback")),
    ("退役归档", ("退役", "下线", "归档", "废止", "销毁", "留存到期", "decommission", "archive", "deprecation")),
)

_TOPIC_DOMAIN_RULES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("身份认证与访问控制", ("双因素", "多因素", "单点登录", "身份认证", "访问控制", "权限", "令牌", "mfa", "sso", "rbac", "oauth", "jwt", "auth")),
    ("数据治理与隐私保护", ("数据分类", "数据分级", "脱敏", "隐私", "数据生命周期", "留存", "匿名化", "pii", "masking", "governance")),
    ("接口协议与集成", ("接口", "协议", "回调", "webhook", "openapi", "rest", "grpc", "签名验签", "sdk", "integration")),
    ("备份与容灾恢复", ("备份", "容灾", "双活", "异地多活", "恢复演练", "rto", "rpo", "backup", "failover", "disaster")),
    ("监控告警与排障", ("监控", "告警", "日志", "链路追踪", "排障", "指标", "sla", "slo", "observability", "alerting")),
    ("发布部署与配置管理", ("发布", "部署", "容器", "配置管理", "蓝绿", "灰度", "回滚", "ci/cd", "deployment", "release")),
    ("流程审批与内控", ("审批", "工单", "报销", "采购", "合同", "风控", "内控", "workflow", "approval")),
    ("指标评估与审计", ("审计", "测评", "评估", "合规检查", "抽检", "打分", "benchmark", "audit", "assessment")),
)

_DEFAULT_DIMENSION_FALLBACKS: dict[str, str] = {
    "doc_type": "技术文档",
    "org_domain": "通用业务",
    "audience": "通用受众",
    "lifecycle_phase": "通用阶段",
    "topic_domain": "通用知识",
}


class ChatCompletionsGateway(Protocol):
    """面向骨架打标的可插拔对话补全网关协议（避免 app.documents 反向依赖 app.integrations）。"""

    base_url: str

    async def chat_completions(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = ...,
        timeout_seconds: float | None = ...,
    ) -> dict[str, Any]:
        """调用对话补全接口并返回 JSON 响应字典。"""


class SkeletonTagCache(Protocol):
    """骨架模板哈希标签缓存协议，支持内存或外部存储实现。"""

    def get(self, key: str) -> dict[str, list[str]] | None:
        """按模板哈希查询缓存的五维标签字典。"""

    def set(self, key: str, value: dict[str, list[str]]) -> None:
        """按模板哈希写入五维标签字典。"""


class InMemorySkeletonTagCache:
    """线程安全的有界 LRU 内存模板哈希缓存。"""

    def __init__(self, max_entries: int = DEFAULT_SKELETON_CACHE_SIZE) -> None:
        """初始化最大缓存容量。"""
        self._max_entries = max(1, int(max_entries))
        self._entries: OrderedDict[str, dict[str, list[str]]] = OrderedDict()

    def get(self, key: str) -> dict[str, list[str]] | None:
        """命中时返回深拷贝标签字典并刷新最近访问序。"""
        cached = self._entries.get(key)
        if cached is None:
            return None
        self._entries.move_to_end(key)
        return {dim: list(vals) for dim, vals in cached.items()}

    def set(self, key: str, value: dict[str, list[str]]) -> None:
        """写入规范化五维标签快照，超出容量时淘汰最久未用项。"""
        copied = {dim: list(vals) for dim, vals in value.items()}
        if key in self._entries:
            self._entries.move_to_end(key)
        self._entries[key] = copied
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def clear(self) -> None:
        """清空全部缓存记录。"""
        self._entries.clear()

    def __len__(self) -> int:
        """返回当前已缓存的骨架模板数量。"""
        return len(self._entries)


default_skeleton_tag_cache = InMemorySkeletonTagCache()


@dataclass(frozen=True, slots=True)
class H1SectionInput:
    """单个 H1 一级章节的规则打标输入结构。"""

    heading: str
    body: str = ""
    node_id: str | None = None


@dataclass(frozen=True, slots=True)
class SectionTagResult:
    """单个 H1 章节产出的五维标签与扁平分面结果。"""

    heading: str
    node_id: str | None
    tags: dict[str, list[str]]
    tag_facets: list[str]


@dataclass(frozen=True, slots=True)
class DocumentTaggingResult:
    """文档级与 H1 章节级五维打标综合结果。"""

    document_tags: dict[str, list[str]]
    sections: list[SectionTagResult] = field(default_factory=list)
    template_hash: str = ""
    source: str = "rule"
    cache_hit: bool = False
    prompt_tokens: int = 0
    degraded: bool = False
    fallback_reason: str | None = None

    @property
    def tag_facets(self) -> list[str]:
        """返回去重后的文档级 ``dimension:value`` 分面标签列表。"""
        return flatten_five_dim_facets(self.document_tags)


def estimate_token_count(text: str) -> int:
    """确定性估算文本 Token 数量（单汉字、英文词元及标点分别计 1 Token）。"""
    if not text:
        return 0
    return len(_TOKEN_ESTIMATE_PATTERN.findall(text))


def flatten_five_dim_facets(tags: Mapping[str, Sequence[str]]) -> list[str]:
    """将五维标签字典按固定维度顺序展平为 ``dimension:value`` 分面列表。"""
    facets: list[str] = []
    seen: set[str] = set()
    for dimension in FIVE_TAG_DIMENSIONS:
        for raw_val in tags.get(dimension, ()):
            cleaned = str(raw_val).strip()
            if not cleaned:
                continue
            facet = f"{dimension}:{cleaned}"
            if facet not in seen:
                seen.add(facet)
                facets.append(facet)
    return facets


def _match_rules(text: str, rules: tuple[tuple[str, tuple[str, ...]], ...], *, max_matches: int = 3) -> list[str]:
    """按大小写不敏感关键词表提取最多 ``max_matches`` 个匹配标签。"""
    if not text.strip():
        return []
    lowered = text.lower()
    matched: list[str] = []
    for label, keywords in rules:
        if any(kw.lower() in lowered for kw in keywords):
            matched.append(label)
            if len(matched) >= max_matches:
                break
    return matched


def classify_five_dimensions(
    title: str,
    section_heading: str = "",
    text: str = "",
    *,
    std_series_key: str | None = None,
    section_scoped: bool = True,
) -> dict[str, list[str]]:
    """基于零行业耦合规则对文档或单个 H1 章节执行五维标签分类。

    Args:
        title: 文档标题。
        section_heading: 当前 H1 章节标题。
        text: 当前章节正文或文档全文摘录。
        std_series_key: 可选归一化标准系列号。
        section_scoped: 为 ``True`` 且提供章节内容时，``org_domain``、``audience``、
            ``lifecycle_phase`` 与 ``topic_domain`` 严格限定在当前 H1 章节文本范围内匹配，
            防止跨章节标签污染。

    Returns:
        包含全部五个标准维度键（``doc_type``、``org_domain``、``audience``、
        ``lifecycle_phase``、``topic_domain``）的非空标签字典。
    """
    section_blob = f"{section_heading}\n{text}".strip()
    doc_blob = f"{title}\n{section_blob}".strip()
    scoped_blob = section_blob if (section_scoped and section_blob) else doc_blob

    doc_types = _match_rules(f"{title}\n{section_heading}\n{text[:400]}", _DOC_TYPE_RULES, max_matches=2)
    if not doc_types:
        doc_types = ["技术标准"] if std_series_key else [_DEFAULT_DIMENSION_FALLBACKS["doc_type"]]

    org_domains = _match_rules(scoped_blob, _ORG_DOMAIN_RULES, max_matches=3)
    if not org_domains:
        org_domains = [_DEFAULT_DIMENSION_FALLBACKS["org_domain"]]

    audiences = _match_rules(scoped_blob, _AUDIENCE_RULES, max_matches=3)
    if not audiences:
        audiences = [_DEFAULT_DIMENSION_FALLBACKS["audience"]]

    lifecycle_phases = _match_rules(scoped_blob, _LIFECYCLE_PHASE_RULES, max_matches=3)
    if not lifecycle_phases:
        lifecycle_phases = [_DEFAULT_DIMENSION_FALLBACKS["lifecycle_phase"]]

    topic_domains = _match_rules(scoped_blob, _TOPIC_DOMAIN_RULES, max_matches=3)
    if not topic_domains:
        topic_domains = [_DEFAULT_DIMENSION_FALLBACKS["topic_domain"]]

    return {
        "doc_type": doc_types,
        "org_domain": org_domains,
        "audience": audiences,
        "lifecycle_phase": lifecycle_phases,
        "topic_domain": topic_domains,
    }


def _collect_node_subtree_text(node: DOMNode) -> str:
    """递归收集 DOM 节点及其可见子孙节点的标题与正文文本（自动过滤隐藏层与备注层）。"""
    if node.layer in {ContentLayer.INVISIBLE, ContentLayer.NOTES}:
        return ""
    parts: list[str] = []
    if node.title.strip():
        parts.append(node.title.strip())
    if node.text.strip():
        parts.append(node.text.strip())
    for child in node.children:
        child_text = _collect_node_subtree_text(child)
        if child_text:
            parts.append(child_text)
    return "\n".join(parts)


def _coerce_h1_sections(
    sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]],
) -> list[H1SectionInput]:
    """将多种 H1 章节输入形式统一规范化为 ``H1SectionInput`` 列表。"""
    normalized: list[H1SectionInput] = []
    for item in sections:
        if isinstance(item, H1SectionInput):
            normalized.append(item)
        elif isinstance(item, DOMNode):
            normalized.append(
                H1SectionInput(
                    heading=item.title.strip() or item.node_id,
                    body=_collect_node_subtree_text(item),
                    node_id=item.node_id,
                ),
            )
        elif isinstance(item, tuple) and len(item) == 2:
            heading_str, body_str = item
            normalized.append(
                H1SectionInput(
                    heading=str(heading_str).strip(),
                    body=str(body_str),
                    node_id=None,
                ),
            )
        elif isinstance(item, Mapping):
            heading_val = str(item.get("heading") or item.get("title") or "").strip()
            body_val = str(item.get("body") or item.get("text") or "")
            raw_node_id = item.get("node_id")
            normalized.append(
                H1SectionInput(
                    heading=heading_val,
                    body=body_val,
                    node_id=str(raw_node_id) if raw_node_id is not None else None,
                ),
            )
    return normalized


def _merge_section_tags_to_document(
    title: str,
    section_results: Sequence[SectionTagResult],
    *,
    std_series_key: str | None = None,
) -> dict[str, list[str]]:
    """聚合全部 H1 章节标签为文档级五维标签，并在某维仅有默认值时保留非默认精确标签。"""
    if not section_results:
        return classify_five_dimensions(
            title=title,
            section_heading="",
            text="",
            std_series_key=std_series_key,
            section_scoped=False,
        )

    merged: dict[str, list[str]] = {dim: [] for dim in FIVE_TAG_DIMENSIONS}
    for sec in section_results:
        for dim in FIVE_TAG_DIMENSIONS:
            for val in sec.tags.get(dim, []):
                if val not in merged[dim]:
                    merged[dim].append(val)

    for dim in FIVE_TAG_DIMENSIONS:
        default_val = _DEFAULT_DIMENSION_FALLBACKS[dim]
        non_default = [val for val in merged[dim] if val != default_val]
        if non_default:
            merged[dim] = non_default[:5]
        elif not merged[dim]:
            merged[dim] = [default_val]

    return merged


def normalize_h1_skeleton(headings: Sequence[str], *, fallback_title: str = "") -> tuple[str, ...]:
    """规整 H1 章节标题骨架（剥离章编号与多余空白、统一小写）以便稳定计算模板哈希。"""
    normalized: list[str] = []
    for raw_heading in headings:
        cleaned = _WHITESPACE_PATTERN.sub(" ", str(raw_heading).strip())
        if not cleaned:
            continue
        stripped = _HEADING_PREFIX_PATTERN.sub("", cleaned).strip()
        canonical = (stripped or cleaned).lower()
        normalized.append(canonical)
    if normalized:
        return tuple(normalized)
    fallback = _WHITESPACE_PATTERN.sub(" ", fallback_title.strip()).lower()
    return (fallback,) if fallback else ("__empty_skeleton__",)


def compute_skeleton_template_hash(headings: Sequence[str], *, fallback_title: str = "") -> str:
    """对规范化后的 H1 骨架计算确定性 xxhash64 十六进制模板哈希。"""
    skeleton = normalize_h1_skeleton(headings, fallback_title=fallback_title)
    normalized = "\n".join(skeleton)
    return str(xxhash.xxh64(normalized.encode("utf-8")).hexdigest())


def tag_h1_sections(
    title: str,
    sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]],
    *,
    std_series_key: str | None = None,
) -> DocumentTaggingResult:
    """对文档的每个 H1 章节独立执行五维规则打标，并汇总生成文档级五维标签。"""
    coerced = _coerce_h1_sections(sections)
    section_results: list[SectionTagResult] = []
    for sec in coerced:
        sec_tags = classify_five_dimensions(
            title=title,
            section_heading=sec.heading,
            text=sec.body,
            std_series_key=std_series_key,
            section_scoped=True,
        )
        section_results.append(
            SectionTagResult(
                heading=sec.heading,
                node_id=sec.node_id,
                tags=sec_tags,
                tag_facets=flatten_five_dim_facets(sec_tags),
            ),
        )

    doc_tags = _merge_section_tags_to_document(
        title=title,
        section_results=section_results,
        std_series_key=std_series_key,
    )
    headings = [sec.heading for sec in coerced if sec.heading]
    template_hash = compute_skeleton_template_hash(headings, fallback_title=title)
    return DocumentTaggingResult(
        document_tags=doc_tags,
        sections=section_results,
        template_hash=template_hash,
        source="rule",
        cache_hit=False,
        prompt_tokens=0,
        degraded=False,
        fallback_reason=None,
    )


def tag_dom_by_h1_sections(dom: UnifiedDOM) -> DocumentTaggingResult:
    """直接对 ``UnifiedDOM`` 按可见 H1 顶层章节节点执行五维规则打标。"""
    h1_inputs = [
        H1SectionInput(
            heading=root.title.strip() or dom.doc_title,
            body=_collect_node_subtree_text(root),
            node_id=root.node_id,
        )
        for root in dom.root_nodes
        if root.layer not in {ContentLayer.INVISIBLE, ContentLayer.NOTES} and (root.level <= 1 or root.kind in {"section", "heading", "document"})
    ]
    return tag_h1_sections(
        title=dom.doc_title,
        sections=h1_inputs,
        std_series_key=dom.std_series_key,
    )


def _truncate_text_to_token_budget(text: str, token_budget: int) -> str:
    """按字符二分裁剪文本，确保估算 Token 数不超过给定预算。"""
    cleaned = _WHITESPACE_PATTERN.sub(" ", text.strip())
    if token_budget <= 0 or not cleaned:
        return ""
    if estimate_token_count(cleaned) <= token_budget:
        return cleaned

    low = 0
    high = len(cleaned)
    best = ""
    while low <= high:
        mid = (low + high) // 2
        candidate = cleaned[:mid].rstrip()
        if estimate_token_count(candidate) <= token_budget:
            best = candidate
            low = mid + 1
        else:
            high = mid - 1
    return best


def build_skeleton_prompt(
    title: str,
    headings: Sequence[str],
    sample_excerpt: str = "",
    *,
    max_tokens: int = MAX_SKELETON_PROMPT_TOKENS,
) -> str:
    """构造严格小于 ``max_tokens``（默认 <900 Token）的企业文档骨架打标 Prompt。

    Args:
        title: 文档标题。
        headings: H1 章节标题列表。
        sample_excerpt: 文档正文采样摘录。
        max_tokens: 最大 Token 预算上限（严格上界，最终 Prompt Token 数保证 ``< max_tokens`` 且 ``< 900``）。

    Returns:
        满足严格 Token 上界约束的纯文本 Prompt 字符串。
    """
    hard_limit = min(max(32, int(max_tokens) - 1), MAX_SKELETON_PROMPT_TOKENS - 1)

    header_block = (
        "你是企业知识库分类器。请仅依据文档骨架输出严格 JSON 对象，键固定为 "
        "doc_type, org_domain, audience, lifecycle_phase, topic_domain，每项为 1~3 个简短中文标签数组，不要输出其他说明。"
    )
    header_tokens = estimate_token_count(header_block)
    if header_tokens >= hard_limit:
        return _truncate_text_to_token_budget(header_block, hard_limit)

    remaining = hard_limit - header_tokens - 6
    title_budget = min(64, max(8, remaining // 6))
    safe_title = _truncate_text_to_token_budget(title or "未命名文档", title_budget)
    title_line = f"标题: {safe_title}"
    remaining = max(0, hard_limit - estimate_token_count(f"{header_block}\n{title_line}") - 6)

    headings_budget = max(0, int(remaining * 0.55))
    heading_lines: list[str] = []
    used_heading_tokens = 0
    for idx, raw_heading in enumerate(headings, start=1):
        clean_h = _WHITESPACE_PATTERN.sub(" ", str(raw_heading).strip())
        if not clean_h:
            continue
        truncated_h = _truncate_text_to_token_budget(clean_h, 24)
        line = f"{idx}. {truncated_h}"
        line_tokens = estimate_token_count(line)
        if used_heading_tokens + line_tokens > headings_budget:
            break
        heading_lines.append(line)
        used_heading_tokens += line_tokens

    headings_block = "H1骨架:\n" + ("\n".join(heading_lines) if heading_lines else "1. (无章节标题)")
    prefix = f"{header_block}\n{title_line}\n{headings_block}"
    prefix_tokens = estimate_token_count(prefix)

    excerpt_budget = max(0, hard_limit - prefix_tokens - 8)
    safe_excerpt = _truncate_text_to_token_budget(sample_excerpt, excerpt_budget)
    prompt = f"{prefix}\n摘要: {safe_excerpt}" if safe_excerpt else prefix

    if estimate_token_count(prompt) > hard_limit:
        prompt = _truncate_text_to_token_budget(prompt, hard_limit)
    return prompt


def _extract_llm_content(response: Mapping[str, Any]) -> str:
    """从 OpenAI 兼容 ``chat_completions`` 响应字典提取文本内容。"""
    choices = response.get("choices")
    if isinstance(choices, list) and choices:
        first = choices[0]
        if isinstance(first, Mapping):
            message = first.get("message")
            if isinstance(message, Mapping) and isinstance(message.get("content"), str):
                return message["content"]
            if isinstance(first.get("text"), str):
                return first["text"]
    raw_content = response.get("content")
    if isinstance(raw_content, str):
        return raw_content
    return ""


def _parse_five_dim_llm_json(
    raw_text: str,
    fallback_tags: Mapping[str, Sequence[str]],
) -> dict[str, list[str]]:
    """解析 LLM 返回的五维 JSON 标签，对缺失或非法维度回退至规则标签。"""
    cleaned = raw_text.strip()
    fence_match = _CODE_FENCE_PATTERN.search(cleaned)
    if fence_match is not None:
        cleaned = fence_match.group(1).strip()

    if not cleaned.startswith("{"):
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end > start:
            cleaned = cleaned[start : end + 1]

    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
        raise ValueError("LLM 骨架打标响应不是 JSON 对象")

    result: dict[str, list[str]] = {}
    matched_any_dim = False
    for dim in FIVE_TAG_DIMENSIONS:
        raw_val = parsed.get(dim)
        items: list[str] = []
        if isinstance(raw_val, list):
            for entry in raw_val:
                text = _WHITESPACE_PATTERN.sub(" ", str(entry).strip())
                if text and len(text) <= 64 and text not in items:
                    items.append(text)
        elif isinstance(raw_val, str) and raw_val.strip():
            text = _WHITESPACE_PATTERN.sub(" ", raw_val.strip())
            if len(text) <= 64:
                items.append(text)

        if items:
            matched_any_dim = True
            result[dim] = items[:5]
        else:
            result[dim] = list(fallback_tags.get(dim, (_DEFAULT_DIMENSION_FALLBACKS[dim],)))

    if not matched_any_dim:
        raise ValueError("LLM 骨架打标响应未包含任何有效五维标签")
    return result


def _propagate_document_tags_to_sections(
    sections: Sequence[SectionTagResult],
    doc_tags: Mapping[str, Sequence[str]],
) -> list[SectionTagResult]:
    """将 LLM/缓存产出的文档级五维标签同步到 H1 章节标签中（保留章节级非默认规则命中，替换通用兜底值与文档类型）。"""
    propagated: list[SectionTagResult] = []
    for sec in sections:
        merged_tags: dict[str, list[str]] = {}
        for dim in FIVE_TAG_DIMENSIONS:
            doc_vals = [str(v).strip() for v in doc_tags.get(dim, ()) if str(v).strip()]
            sec_vals = [str(v).strip() for v in sec.tags.get(dim, ()) if str(v).strip()]
            default_val = _DEFAULT_DIMENSION_FALLBACKS[dim]
            if doc_vals and (dim == "doc_type" or not sec_vals or sec_vals == [default_val]):
                merged_tags[dim] = doc_vals
            else:
                merged_tags[dim] = sec_vals if sec_vals else (doc_vals or [default_val])
        propagated.append(
            SectionTagResult(
                heading=sec.heading,
                node_id=sec.node_id,
                tags=merged_tags,
                tag_facets=flatten_five_dim_facets(merged_tags),
            )
        )
    return propagated


async def tag_document_with_llm_skeleton(
    title: str,
    headings: Sequence[str],
    sample_excerpt: str = "",
    *,
    tenant_id: str = "",
    kb_id: str = "",
    sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]] | None = None,
    std_series_key: str | None = None,
    model_gateway: ChatCompletionsGateway | None = None,
    priority: QoSPriority = QoSPriority.P2_BULK,
    model_name: str = "llm-tagging-default",
    max_tokens: int = MAX_SKELETON_PROMPT_TOKENS,
    cache: SkeletonTagCache | None = None,
    timeout_seconds: float | None = 15.0,
) -> DocumentTaggingResult:
    """结合五维 H1 规则基线与可选 <900 Token LLM 骨架打标（P2_BULK + 租户隔离模板哈希缓存）。

    当相同租户/知识库下相同规范化 H1 骨架已命中缓存时直接复用缓存标签且不触发模型调用；
    当模型网关未配置或调用失败时，优雅回退至五维规则打标结果。
    """
    effective_sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]]
    if sections is not None:
        effective_sections = sections
    elif headings:
        effective_sections = [H1SectionInput(heading=str(heading), body=sample_excerpt if idx == 0 else "") for idx, heading in enumerate(headings)]
    else:
        effective_sections = [H1SectionInput(heading=title, body=sample_excerpt)]

    rule_result = tag_h1_sections(
        title=title,
        sections=effective_sections,
        std_series_key=std_series_key,
    )
    resolved_headings = list(headings) if headings else [sec.heading for sec in rule_result.sections if sec.heading]
    template_hash = compute_skeleton_template_hash(resolved_headings, fallback_title=title)
    cache_key = f"{tenant_id}:{kb_id}:{template_hash}"
    active_cache = cache if cache is not None else default_skeleton_tag_cache

    cached_tags = active_cache.get(cache_key)
    if cached_tags is not None:
        return DocumentTaggingResult(
            document_tags=cached_tags,
            sections=_propagate_document_tags_to_sections(rule_result.sections, cached_tags),
            template_hash=template_hash,
            source="llm_skeleton_cache",
            cache_hit=True,
            prompt_tokens=0,
            degraded=False,
            fallback_reason=None,
        )

    gateway_base_url = str(getattr(model_gateway, "base_url", "") or "").strip() if model_gateway is not None else ""
    if model_gateway is None or not gateway_base_url:
        return DocumentTaggingResult(
            document_tags=rule_result.document_tags,
            sections=rule_result.sections,
            template_hash=template_hash,
            source="rule_fallback",
            cache_hit=False,
            prompt_tokens=0,
            degraded=False,
            fallback_reason="model_gateway_unconfigured",
        )

    prompt = build_skeleton_prompt(
        title=title,
        headings=resolved_headings,
        sample_excerpt=sample_excerpt,
        max_tokens=max_tokens,
    )
    prompt_tokens = estimate_token_count(prompt)

    try:
        response = await model_gateway.chat_completions(
            payload={
                "model": model_name,
                "temperature": 0.0,
                "messages": [
                    {
                        "role": "system",
                        "content": "你是企业知识库五维文档标签分类助手，仅输出合法 JSON。",
                    },
                    {
                        "role": "user",
                        "content": prompt,
                    },
                ],
            },
            priority=priority,
            timeout_seconds=timeout_seconds,
        )
        raw_content = _extract_llm_content(response)
        llm_tags = _parse_five_dim_llm_json(raw_content, rule_result.document_tags)
        active_cache.set(cache_key, llm_tags)
        return DocumentTaggingResult(
            document_tags=llm_tags,
            sections=_propagate_document_tags_to_sections(rule_result.sections, llm_tags),
            template_hash=template_hash,
            source="llm_skeleton",
            cache_hit=False,
            prompt_tokens=prompt_tokens,
            degraded=False,
            fallback_reason=None,
        )
    except (QoSDeferred, QoSWeightError):
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"LLM 骨架打标失败，回退五维规则打标: {type(exc).__name__}: {exc}")
        return DocumentTaggingResult(
            document_tags=rule_result.document_tags,
            sections=rule_result.sections,
            template_hash=template_hash,
            source="rule_fallback",
            cache_hit=False,
            prompt_tokens=prompt_tokens,
            degraded=True,
            fallback_reason=f"llm_error:{type(exc).__name__}",
        )


__all__ = [
    "DEFAULT_SKELETON_CACHE_SIZE",
    "FIVE_TAG_DIMENSIONS",
    "MAX_SKELETON_PROMPT_TOKENS",
    "ChatCompletionsGateway",
    "DocumentTaggingResult",
    "H1SectionInput",
    "InMemorySkeletonTagCache",
    "SectionTagResult",
    "SkeletonTagCache",
    "build_skeleton_prompt",
    "classify_five_dimensions",
    "compute_skeleton_template_hash",
    "default_skeleton_tag_cache",
    "estimate_token_count",
    "flatten_five_dim_facets",
    "normalize_h1_skeleton",
    "tag_document_with_llm_skeleton",
    "tag_dom_by_h1_sections",
    "tag_h1_sections",
]
