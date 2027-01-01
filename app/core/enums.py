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


class SystemCapability(StrEnum):
    """系统运行态健康探测与故障降级能力标识枚举。"""

    DOCUMENT_PARSE = "document_parse"
    OBJECT_STORAGE_IO = "object_storage_io"
    DOCUMENT_METADATA = "document_metadata"
    INGEST_STATE = "ingest_state"
    RELEASE_MANAGEMENT = "release_management"
    EVIDENCE_CITATION = "evidence_citation"
    TASK_DISPATCH = "task_dispatch"
    QOS_DISTRIBUTED_LEASE = "qos_distributed_lease"
    HYBRID_RETRIEVAL = "hybrid_retrieval"
    INDEX_PUBLISH = "index_publish"
    RAW_OBJECT_STORAGE = "raw_object_storage"
    DOCPACK_ARCHIVE = "docpack_archive"
    PARQUET_TABLE_STORAGE = "parquet_table_storage"
    SEMANTIC_EMBEDDING = "semantic_embedding"
    RERANK = "rerank"
    LLM_TAGGING = "llm_tagging"
    SCANNED_PDF_OCR = "scanned_pdf_ocr"
    IMAGE_VISION_PARSE = "image_vision_parse"


class QoSPriority(StrEnum):
    """模型调用与资源调度三级优先级枚举。"""

    P0_ONLINE = "p0_online"
    P1_FASTTRACK = "p1_fasttrack"
    P2_BULK = "p2_bulk"


class CircuitCompartment(StrEnum):
    """模型与外部依赖熔断隔离舱枚举（各视觉算子独立分舱，单方熔断互不影响）。"""

    VISION_PADDLEOCR = "vision_paddleocr"
    VISION_MINERU = "vision_mineru"
    VISION_QWEN_VLM = "vision_qwen_vlm"
    VISION_LOCAL_OCR = "vision_local_ocr"
    LLM_TAGGING = "llm_tagging"
    EMBEDDING = "embedding"
    RERANKER = "reranker"
    QDRANT = "qdrant"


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
    LOCAL_OCR = "local_ocr"


# --- 业务域标识与状态机通用枚举 ---


class DomainName(StrEnum):
    """模块化单体九大规范业务域标识枚举。"""

    ACCESS = "access"
    CATALOG = "catalog"
    RELEASES = "releases"
    DOCUMENTS = "documents"
    INGESTION = "ingestion"
    PUBLICATION = "publication"
    EVIDENCE = "evidence"
    VOCABULARY = "vocabulary"
    OPERATIONS = "operations"


class TransitionConflictKind(StrEnum):
    """状态机 CAS 条件更新零行命中时的冲突分类枚举。"""

    REPLAY_IDEMPOTENT = "REPLAY_IDEMPOTENT"
    STALE_EPOCH_FENCED = "STALE_EPOCH_FENCED"
    STATE_CONFLICT = "STATE_CONFLICT"


class TransitionPermission(StrEnum):
    """状态机单条状态转换的授权级别枚举。"""

    ALLOWED = "allowed"
    REQUIRES_AUDITED_COMMAND = "requires_audited_command"
    FORBIDDEN = "forbidden"


# --- 发布与绑定领域枚举 ---


class ReleaseStatus(StrEnum):
    """知识库发布版本状态枚举。"""

    DRAFT = "DRAFT"
    PUBLISHED = "PUBLISHED"
    DEPRECATED = "DEPRECATED"


# --- 文档生命周期与入库流水线领域枚举 ---


class DocumentLifecycleStatus(StrEnum):
    """文档业务生命周期状态枚举。"""

    DRAFT = "DRAFT"
    ACTIVE = "ACTIVE"
    PENDING_EFFECTIVE = "PENDING_EFFECTIVE"
    ABOLISHED = "ABOLISHED"
    SUPERSEDED_CASCADE = "SUPERSEDED_CASCADE"
    DELETED = "DELETED"


class DocumentIngestStatus(StrEnum):
    """文档入库执行状态枚举（读模型向后兼容视图）。"""

    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    COMPLETED_WITH_DEGRADATION = "COMPLETED_WITH_DEGRADATION"
    FAILED = "FAILED"
    POISONED = "POISONED"


class IngestRunStatus(StrEnum):
    """单次入库构建任务运行状态枚举。"""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    RETRY_WAIT = "RETRY_WAIT"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    SUPERSEDED = "SUPERSEDED"
    POISONED = "POISONED"


class IngestStage(StrEnum):
    """入库流水线实际执行阶段枚举（与任务状态分离表达）。"""

    LOADING_SOURCE = "loading_source"
    PARSING = "parsing"
    CHUNKING = "chunking"
    EMBEDDING = "embedding"
    INDEXING = "indexing"
    PUBLISHING = "publishing"


class IngestOutcome(StrEnum):
    """入库任务完成质量结果枚举（区分正常完成与有损降级）。"""

    NORMAL = "NORMAL"
    DEGRADED = "DEGRADED"


class BuildStatus(StrEnum):
    """文档单次隔离构建状态枚举。"""

    STAGING = "STAGING"
    INDEXING = "INDEXING"
    VERIFIED = "VERIFIED"
    PUBLISHED = "PUBLISHED"
    RETIRED = "RETIRED"
    DISCARDED = "DISCARDED"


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
    """文档版本替代与局部修订血缘关系类型枚举。"""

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

    DISPATCH_INGEST = "DISPATCH_INGEST"
    UPSERT_INDEX = "UPSERT_INDEX"
    UPDATE_TAGS = "UPDATE_TAGS"
    DELETE_VERSION = "DELETE_VERSION"
    STATUS_SWITCH = "STATUS_SWITCH"
    WEBHOOK_NOTIFY = "WEBHOOK_NOTIFY"


class OutboxTargetStatus(StrEnum):
    """事务发件箱单目标投递状态枚举。"""

    PENDING = "PENDING"
    IN_FLIGHT = "IN_FLIGHT"
    RETRY_WAIT = "RETRY_WAIT"
    DELIVERED = "DELIVERED"
    DEAD = "DEAD"


# --- 领域本体审核领域枚举 ---


class ConceptRelationType(StrEnum):
    """本体概念层级关系类型枚举。"""

    IS_A = "is_a"
    PART_OF = "part_of"


class OntologyReviewStatus(StrEnum):
    """领域本体生效档位与审核演化状态枚举（含存量过渡值 CANDIDATE/APPROVED）。"""

    ADVISORY = "ADVISORY"
    ENFORCED = "ENFORCED"
    CANDIDATE = "CANDIDATE"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    SUPERSEDED = "SUPERSEDED"


class OntologyVerifyVerdict(StrEnum):
    """确定性业务流程与本体规则校验裁决结果枚举。"""

    VERIFIED = "VERIFIED"
    BLOCKED = "BLOCKED"
    NEEDS_INPUT = "NEEDS_INPUT"
    REQUIRES_APPROVAL = "REQUIRES_APPROVAL"


__all__ = [
    "AuthMode",
    "BBoxPrecision",
    "BuildStatus",
    "CircuitCompartment",
    "CircuitState",
    "ConceptRelationType",
    "ContentLayer",
    "DocReferenceStatus",
    "DocRelationType",
    "DocumentIngestStatus",
    "DocumentLifecycleStatus",
    "DomainName",
    "Environment",
    "IngestOutcome",
    "IngestRunStatus",
    "IngestStage",
    "LineageRelType",
    "OntologyReviewStatus",
    "OntologyVerifyVerdict",
    "OutboxEventType",
    "OutboxTargetStatus",
    "QoSPriority",
    "ReleaseStatus",
    "ServiceStatus",
    "SystemCapability",
    "TagDimension",
    "TransitionConflictKind",
    "TransitionPermission",
    "VisionProviderKind",
]
