import type { BadgeTone } from '@/components/StatusBadge';

export interface StatusDisplay {
  label: string;
  tone: BadgeTone;
}

const INGEST_STATUS_MAP: Record<string, StatusDisplay> = {
  COMPLETED: { label: '已就绪', tone: 'success' },
  SUCCEEDED: { label: '已就绪', tone: 'success' },
  COMPLETED_WITH_DEGRADATION: { label: '降级就绪', tone: 'warning' },
  QUEUED: { label: '排队中', tone: 'warning' },
  PENDING: { label: '排队中', tone: 'warning' },
  PROCESSING: { label: '解析中', tone: 'warning' },
  RUNNING: { label: '解析中', tone: 'warning' },
  PARSING: { label: '解析中', tone: 'warning' },
  RETRY_WAIT: { label: '等待重试', tone: 'warning' },
  FAILED: { label: '解析失败', tone: 'danger' },
  CANCELLED: { label: '已中止', tone: 'neutral' },
  SUPERSEDED: { label: '已被新版替代', tone: 'neutral' },
  POISONED: { label: '已隔离', tone: 'danger' },
  DEAD: { label: '投递失败', tone: 'danger' },
  DELIVERED: { label: '已投递', tone: 'success' },
  SENT: { label: '已投递', tone: 'success' },
};

const LIFECYCLE_STATUS_MAP: Record<string, StatusDisplay> = {
  ACTIVE: { label: '现行有效', tone: 'success' },
  DRAFT: { label: '草稿', tone: 'neutral' },
  ABOLISHED: { label: '已废止', tone: 'neutral' },
  SUPERSEDED: { label: '已被替代', tone: 'neutral' },
  ARCHIVED: { label: '已归档', tone: 'neutral' },
};

const REVIEW_STATUS_MAP: Record<string, StatusDisplay> = {
  ENFORCED: { label: '已生效', tone: 'success' },
  APPROVED: { label: '已通过', tone: 'success' },
  ADVISORY: { label: '待审核', tone: 'warning' },
  PENDING: { label: '待审核', tone: 'warning' },
  REJECTED: { label: '已驳回', tone: 'danger' },
};

const VERDICT_MAP: Record<string, StatusDisplay> = {
  ALLOW: { label: '允许执行', tone: 'success' },
  ALLOWED: { label: '允许执行', tone: 'success' },
  DENY: { label: '禁止执行', tone: 'danger' },
  DENIED: { label: '禁止执行', tone: 'danger' },
  BLOCK: { label: '禁止执行', tone: 'danger' },
  BLOCKED: { label: '禁止执行', tone: 'danger' },
  REQUIRES_APPROVAL: { label: '需人工审批', tone: 'warning' },
  WARN: { label: '需关注', tone: 'warning' },
  UNKNOWN: { label: '未知结果', tone: 'neutral' },
};

const DISPUTE_STATUS_MAP: Record<string, StatusDisplay> = {
  NONE: { label: '无异议', tone: 'neutral' },
  DISPUTED: { label: '已上报异议', tone: 'warning' },
  OPEN: { label: '处理中', tone: 'warning' },
  RESOLVED: { label: '已处理', tone: 'success' },
};

const CIRCUIT_STATE_MAP: Record<string, StatusDisplay> = {
  closed: { label: '正常', tone: 'success' },
  half_open: { label: '试探恢复中', tone: 'warning' },
  open: { label: '已熔断降级', tone: 'danger' },
};

const STAGE_LABEL_MAP: Record<string, string> = {
  queued: '排队等待',
  parsing: '正文解析',
  executing_pipeline: '执行解析',
  chunking: '内容切分',
  embedding: '向量计算',
  indexing: '写入索引',
  publishing: '发布生效',
  completed: '已完成',
  cancelled: '已中止',
  failed: '已失败',
};

/** 统一映射文档入库 / 任务 / 事件状态为通俗中文标签与语义色。 */
export function getIngestStatusDisplay(status?: string | null): StatusDisplay {
  const key = String(status ?? '')
    .trim()
    .toUpperCase();
  return INGEST_STATUS_MAP[key] ?? { label: key ? `状态：${key}` : '未知状态', tone: 'neutral' };
}

/** 统一映射文档生命周期状态。 */
export function getLifecycleStatusDisplay(status?: string | null): StatusDisplay {
  const key = String(status ?? '')
    .trim()
    .toUpperCase();
  return LIFECYCLE_STATUS_MAP[key] ?? { label: '未生效', tone: 'neutral' };
}

/** 统一映射审核状态（本体规则 / 候选词条）。 */
export function getReviewStatusDisplay(status?: string | null): StatusDisplay {
  const key = String(status ?? '')
    .trim()
    .toUpperCase();
  return REVIEW_STATUS_MAP[key] ?? { label: '待审核', tone: 'warning' };
}

/** 统一映射流程校验结论。 */
export function getVerdictDisplay(verdict?: string | null): StatusDisplay {
  const key = String(verdict ?? '')
    .trim()
    .toUpperCase();
  return VERDICT_MAP[key] ?? { label: key || '未知结果', tone: 'neutral' };
}

/** 统一映射异议处理状态。 */
export function getDisputeStatusDisplay(status?: string | null): StatusDisplay {
  const key = String(status ?? '')
    .trim()
    .toUpperCase();
  return DISPUTE_STATUS_MAP[key] ?? { label: '无异议', tone: 'neutral' };
}

/** 统一映射服务熔断状态。 */
export function getCircuitStateDisplay(state?: string | null): StatusDisplay {
  const key = String(state ?? '')
    .trim()
    .toLowerCase();
  return CIRCUIT_STATE_MAP[key] ?? { label: '状态未知', tone: 'neutral' };
}

/** 统一映射入库阶段英文代号为中文说明。 */
export function formatStageLabel(stage?: string | null): string {
  if (!stage) return '';
  const key = stage.trim().toLowerCase();
  return STAGE_LABEL_MAP[key] ?? stage;
}
