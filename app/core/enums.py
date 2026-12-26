# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : enums.py
"""全局基础设施、运行态及知识库领域枚举定义。"""

from enum import StrEnum


class AuthMode(StrEnum):
    """多租户鉴权与可信边界模式枚举。"""

    DEV_PASSTHROUGH = "dev_passthrough"
    SERVICE_TOKEN = "service_token"  # noqa: S105
    GATEWAY_HMAC = "gateway_hmac"


class Environment(StrEnum):
    """运行环境枚举。"""

    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class ServiceStatus(StrEnum):
    """服务与组件健康状态枚举。"""

    OK = "ok"
    DEGRADED = "degraded"
    UNAVAILABLE = "unavailable"


class QoSPriority(StrEnum):
    """模型调用与资源调度三级优先级枚举。"""

    P0_ONLINE = "p0_online"
    P1_FASTTRACK = "p1_fasttrack"
    P2_BULK = "p2_bulk"


class CircuitCompartment(StrEnum):
    """模型与外部依赖熔断隔离舱枚举。"""

    VISION = "vision"
    LLM_TAGGING = "llm_tagging"
    EMBEDDING = "embedding"
    RERANKER = "reranker"
    OPENSEARCH = "opensearch"


class CircuitState(StrEnum):
    """熔断器运行状态枚举。"""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class VisionProviderKind(StrEnum):
    """内网视觉解析提供方类型枚举。"""

    PADDLEOCR = "paddleocr"
    MINERU = "mineru"
    QWEN_VLM = "qwen_vlm"


# --- 发布与绑定领域枚举 ---


class ReleaseStatus(StrEnum):
    """知识库发布版本状态枚举。"""

    DRAFT = "DRAFT"
    PUBLISHED = "PUBLISHED"
    DEPRECATED = "DEPRECATED"


# --- 文档生命周期与入库流水线领域枚举 ---


class DocumentLifecycleStatus(StrEnum):
    """文档业务生命周期状态枚举。"""

    INGESTING = "INGESTING"
    ACTIVE = "ACTIVE"
    PENDING_EFFECTIVE = "PENDING_EFFECTIVE"
    ABOLISHED = "ABOLISHED"
    SUPERSEDED_CASCADE = "SUPERSEDED_CASCADE"
    DELETED = "DELETED"


class DocumentIngestStatus(StrEnum):
    """文档入库执行状态枚举。"""

    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    COMPLETED_WITH_DEGRADATION = "COMPLETED_WITH_DEGRADATION"
    FAILED = "FAILED"
    POISONED = "POISONED"


class IngestRunStatus(StrEnum):
    """单次入库构建任务运行状态枚举。"""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    DEGRADED = "DEGRADED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


# --- 跨文档引用与版本血缘领域枚举 ---


class DocRelationType(StrEnum):
    """跨文档与跨条款强类型关系枚举。"""

    CITES = "CITES"
    AMENDS = "AMENDS"
    SUPERSEDES = "SUPERSEDES"


class DocReferenceStatus(StrEnum):
    """文档引用关系生效状态枚举。"""

    ACTIVE = "ACTIVE"
    INACTIVE = "INACTIVE"


class LineageRelType(StrEnum):
    """待决废止与修订墓碑血缘关系类型枚举。"""

    SUPERSEDES = "SUPERSEDES"
    AMENDS = "AMENDS"


# --- 标签分类、文档解析与坐标精度领域枚举 ---


class TagDimension(StrEnum):
    """动态标准标签维度枚举。"""

    DOC_TYPE = "doc_type"
    SUBJECT = "subject"
    BUSINESS_ACTIVITY = "business_activity"
    SPEC_PARAM = "spec_param"
    ORG_DOMAIN = "org_domain"


class ContentLayer(StrEnum):
    """统一文档结构内容层级枚举。"""

    BODY = "BODY"
    FURNITURE = "FURNITURE"
    BACKGROUND = "BACKGROUND"
    INVISIBLE = "INVISIBLE"
    NOTES = "NOTES"


class BBoxPrecision(StrEnum):
    """版面坐标边界框定位精度枚举。"""

    EXACT_ELEMENT = "PrecExactElement"
    REGION_BAND = "PrecRegionBand"
    PAGE_ANCHOR = "PrecPageAnchor"


# --- 跨存储事务发件箱领域枚举 ---


class OutboxEventType(StrEnum):
    """事务发件箱异步同步事件类型枚举。"""

    UPSERT_INDEX = "UPSERT_INDEX"
    DELETE_VERSION = "DELETE_VERSION"
    STATUS_SWITCH = "STATUS_SWITCH"
    WEBHOOK_NOTIFY = "WEBHOOK_NOTIFY"


# --- 领域本体审核领域枚举 ---


class ConceptRelationType(StrEnum):
    """本体概念层级关系类型枚举。"""

    IS_A = "is_a"
    PART_OF = "part_of"


class OntologyReviewStatus(StrEnum):
    """本体概念与适用性断言审核状态枚举。"""

    CANDIDATE = "CANDIDATE"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    SUPERSEDED = "SUPERSEDED"


__all__ = [
    "AuthMode",
    "BBoxPrecision",
    "CircuitCompartment",
    "CircuitState",
    "ConceptRelationType",
    "ContentLayer",
    "DocReferenceStatus",
    "DocRelationType",
    "DocumentIngestStatus",
    "DocumentLifecycleStatus",
    "Environment",
    "IngestRunStatus",
    "LineageRelType",
    "OntologyReviewStatus",
    "OutboxEventType",
    "QoSPriority",
    "ReleaseStatus",
    "ServiceStatus",
    "TagDimension",
    "VisionProviderKind",
]
