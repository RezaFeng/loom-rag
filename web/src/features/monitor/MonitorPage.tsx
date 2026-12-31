import { useEffect, useState } from 'react';
import { toast } from 'sonner';
import { extractErrorTraceId, formatApiError, kbApi } from '@/api/client';
import { CopyActionButton } from '@/components/CopyActionButton';
import { EmptyState } from '@/components/EmptyState';
import { FormField } from '@/components/FieldLabel';
import { PageShell } from '@/components/PageShell';
import { StatusBadge } from '@/components/StatusBadge';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Progress } from '@/components/ui/progress';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { INITIAL_EVENTS, INITIAL_QOS_COMPARTMENTS } from '@/data/demo-data';
import { getCircuitStateDisplay, getIngestStatusDisplay } from '@/lib/status-labels';
import { cn } from '@/lib/utils';
import type { QosCompartmentView, SystemEventRow } from '@/types/console';

export interface MonitorPageProps {
  isLiveMode: boolean;
  activeTab: 'engines' | 'queues' | 'components';
  degradeOpen: boolean;
  onDegradeOpenChange: (open: boolean) => void;
  probeTick: number;
}

const DEMO_ENGINES = [
  {
    key: 'doc_parser',
    name: 'OCR 识别服务',
    status: 'online',
    badge: '在线',
    detail: '扫描 / 表格 / 签章',
    metric: '38 ms',
  },
  {
    key: 'tabular_engine',
    name: '复杂版面解析',
    status: 'online',
    badge: '在线',
    detail: '公式 / 复杂版面',
    metric: '112 ms',
  },
  {
    key: 'vision_engine',
    name: '视觉多模态模型',
    status: 'standby',
    badge: '待命可用',
    detail: '兜底视觉识别',
    metric: '260 ms',
  },
  {
    key: 'model_gateway',
    name: '向量与重排服务',
    status: 'online',
    badge: '在线',
    detail: '向量化 / 精排',
    metric: 'P95 62 ms',
  },
];

const DEMO_INFRA: Array<{ name: string; state: 'online' | 'disabled' | 'down' }> = [
  { name: '对象存储', state: 'online' },
  { name: '数据库', state: 'online' },
  { name: 'Redis', state: 'online' },
  { name: '检索索引', state: 'online' },
];

const COMPARTMENT_METADATA: Record<
  string,
  { label: string; subtitle: string; thresholdText: string; fallbackText: string }
> = {
  vision: {
    label: 'OCR 与版面识别',
    subtitle: '常规扫描件与电子签章页',
    thresholdText: '连续失败 5 次触发',
    fallbackText: '恢复时长 30 秒，切换备选视觉解析引擎',
  },
  llm_tagging: {
    label: '智能标签抽取',
    subtitle: '文档入库后自动识别维度标签',
    thresholdText: '连续失败 5 次触发',
    fallbackText: '恢复时长 30 秒，跳过实时打标并后台补齐',
  },
  embedding: {
    label: '语义向量服务',
    subtitle: '文本切块与查询语义向量化',
    thresholdText: '连续失败 5 次触发',
    fallbackText: '恢复时长 30 秒，自动降级为关键词检索',
  },
  reranker: {
    label: '相关性重排服务',
    subtitle: '对前 50 条候选执行精排',
    thresholdText: '超时 450 ms 触发',
    fallbackText: '恢复时长 30 秒，回退融合得分排序',
  },
  qdrant: {
    label: '向量与混合检索引擎',
    subtitle: '关键词与语义向量检索服务',
    thresholdText: '连续失败 5 次触发',
    fallbackText: '恢复时长 30 秒，异常时切换只读提示',
  },
};

export function MonitorPage({
  isLiveMode,
  activeTab,
  degradeOpen,
  onDegradeOpenChange,
  probeTick,
}: MonitorPageProps) {
  const [compartments, setCompartments] = useState<QosCompartmentView[]>(() =>
    isLiveMode ? [] : INITIAL_QOS_COMPARTMENTS,
  );
  const [events, setEvents] = useState<SystemEventRow[]>(() => (isLiveMode ? [] : INITIAL_EVENTS));
  const [engines, setEngines] = useState<
    Array<{
      key: string;
      name: string;
      status: string;
      badge: string;
      detail: string;
      metric: string;
    }>
  >(() => (isLiveMode ? [] : DEMO_ENGINES));
  const [abnormalDocs, setAbnormalDocs] = useState<Array<Record<string, unknown>>>([]);
  const [infraStatus, setInfraStatus] = useState<
    Array<{ name: string; state: 'online' | 'disabled' | 'down' }>
  >(() => (isLiveMode ? [] : DEMO_INFRA));
  const [loadError, setLoadError] = useState<{ message: string; traceId?: string } | null>(null);
  const [localRefreshTick, setLocalRefreshTick] = useState(0);
  const [actingKey, setActingKey] = useState<string | null>(null);
  const [p0Used, setP0Used] = useState(0);
  const [p0Max, setP0Max] = useState(32);
  const [p1Used, setP1Used] = useState(0);
  const [p1Max, setP1Max] = useState(24);
  const [p2Used, setP2Used] = useState(0);
  const [p2Max, setP2Max] = useState(16);
  const [rttInfo, setRttInfo] = useState({
    baseLabel: '暂无采样',
    ewmaLabel: '暂无采样',
    thresholdLabel: '待建立基准',
    cooldown: false,
  });
  const [dayQuota, setDayQuota] = useState('12');
  const [nightQuota, setNightQuota] = useState('64');
  const [pauseBulk, setPauseBulk] = useState(false);
  const [savingPolicy, setSavingPolicy] = useState(false);

  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;
    const toInfraState = (comp?: {
      enabled?: boolean;
      status?: string;
    }): 'online' | 'disabled' | 'down' => {
      if (!comp || comp.enabled === false) return 'disabled';
      return comp.status === 'unavailable' ? 'down' : 'online';
    };
    Promise.allSettled([
      kbApi.checkHealth(),
      kbApi.getQosMetrics(),
      kbApi.getMonitorOverview(),
    ]).then(([hRes, qRes, mRes]) => {
      if (!active) return;
      let firstErr: unknown = null;
      if (hRes.status === 'fulfilled' && hRes.value.components) {
        const comps = hRes.value.components;
        setInfraStatus([
          { name: '数据库', state: toInfraState(comps.database) },
          { name: 'Redis', state: toInfraState(comps.redis) },
          { name: '对象存储', state: toInfraState(comps.rustfs) },
          { name: '检索引擎', state: toInfraState(comps.qdrant) },
        ]);
      } else if (hRes.status === 'rejected') {
        firstErr = hRes.reason;
        setInfraStatus([]);
      }
      if (mRes.status === 'fulfilled' && mRes.value) {
        setEngines(Array.isArray(mRes.value.engines) ? mRes.value.engines : []);
        const liveActivity = (mRes.value.activity ?? []).map((item, idx) => {
          const st = String(item.status ?? 'DONE');
          const isOk = st === 'SUCCEEDED' || st === 'DONE';
          const isErr = st === 'FAILED' || st === 'CANCELLED' || st === 'POISONED' || st === 'DEAD';
          const rawKind: SystemEventRow['kind'] =
            item.kind === 'run' ? 'run' : item.kind === 'outbox' ? 'outbox' : undefined;
          const runUid =
            typeof item.run_uid === 'string' && item.run_uid.trim()
              ? item.run_uid.trim()
              : undefined;
          const eventId =
            typeof item.event_id === 'number' && Number.isFinite(item.event_id)
              ? item.event_id
              : undefined;
          const mappedStatus = getIngestStatusDisplay(st);
          const statusLabel = st === 'DONE' ? '已完成' : mappedStatus.label;
          return {
            seq: Number(item.seq ?? idx + 1),
            time: String(item.time ?? ''),
            queueLabel: String(item.queue_label ?? '系统事件'),
            title: String(item.title ?? ''),
            statusLabel,
            tone: (isOk ? 'success' : isErr ? 'danger' : 'info') as SystemEventRow['tone'],
            durationLabel: '实时',
            kind: rawKind,
            runUid,
            eventId,
            rawStatus: st,
          };
        });
        setEvents(liveActivity);
        setAbnormalDocs(
          Array.isArray(mRes.value.abnormal_documents) ? mRes.value.abnormal_documents : [],
        );
      } else {
        firstErr = firstErr ?? (mRes.status === 'rejected' ? mRes.reason : null);
        setEngines([]);
        setEvents([]);
        setAbnormalDocs([]);
      }
      if (firstErr) {
        setLoadError({
          message: formatApiError(firstErr, '监控数据加载失败'),
          traceId: extractErrorTraceId(firstErr),
        });
      } else {
        setLoadError(null);
      }
      if (qRes.status === 'fulfilled' && qRes.value) {
        const policy = (qRes.value.runtime_policy ?? {}) as Record<string, unknown>;
        if ('day_bulk_quota' in policy) setDayQuota(String(policy.day_bulk_quota));
        if ('night_bulk_quota' in policy) setNightQuota(String(policy.night_bulk_quota));
        if ('pause_bulk' in policy) setPauseBulk(Boolean(policy.pause_bulk));
        const sem = (qRes.value.semaphore ?? {}) as Record<string, unknown>;
        const total = Number(sem.total_capacity ?? 32);
        if (total > 0) {
          const r0 = Number(sem.reserved_p0 ?? 8);
          const r1 = Number(sem.reserved_p1 ?? 8);
          setP0Max(total);
          setP1Max(Math.max(1, total - r0));
          setP2Max(Math.max(1, Number(sem.idle_quota ?? total - r0 - r1)));
          setP0Used(Number(sem.p0_used ?? 0));
          setP1Used(Number(sem.p1_used ?? 0));
          setP2Used(Number(sem.p2_used ?? 0));
        }
        const aimd = (qRes.value.aimd ?? {}) as Record<string, unknown>;
        if ('in_cooldown' in aimd) {
          const rawBase = aimd.base_rtt_seconds;
          const rawEwma = aimd.ewma_rtt_seconds;
          const factor = Number(aimd.inflation_factor ?? 2.5);
          const baseMs = typeof rawBase === 'number' ? Math.round(rawBase * 1000) : null;
          const ewmaMs = typeof rawEwma === 'number' ? Math.round(rawEwma * 1000) : null;
          setRttInfo({
            baseLabel: baseMs !== null ? `${baseMs} ms` : '暂无采样',
            ewmaLabel: ewmaMs !== null ? `${ewmaMs} ms` : '暂无采样',
            thresholdLabel: baseMs !== null ? `${Math.round(baseMs * factor)} ms` : '待建立基准',
            cooldown: Boolean(aimd.in_cooldown),
          });
        }
        const circuits = (qRes.value.circuits ?? {}) as Record<
          string,
          {
            state?: string;
            failure_count?: number;
            consecutive_failures?: number;
            failure_threshold?: number;
            cooldown_seconds?: number;
          }
        >;
        if (Object.keys(circuits).length > 0) {
          const orderedKeys = [
            ...Object.keys(COMPARTMENT_METADATA).filter((k) => k in circuits),
            ...Object.keys(circuits).filter((k) => !(k in COMPARTMENT_METADATA)),
          ];
          setCompartments(
            orderedKeys.map((key) => {
              const live = circuits[key] ?? {};
              const meta = COMPARTMENT_METADATA[key] ?? {
                label: key,
                subtitle: '服务异常保护组',
                thresholdText: `连续失败 ${Number(live.failure_threshold ?? 5)} 次触发`,
                fallbackText: `恢复时长 ${Number(live.cooldown_seconds ?? 30)} 秒`,
              };
              const st: QosCompartmentView['state'] =
                live.state === 'open'
                  ? 'open'
                  : live.state === 'half_open'
                    ? 'half_open'
                    : 'closed';
              return {
                key,
                label: meta.label,
                subtitle: meta.subtitle,
                thresholdText:
                  typeof live.failure_threshold === 'number'
                    ? `连续失败 ${live.failure_threshold} 次触发`
                    : meta.thresholdText,
                fallbackText: meta.fallbackText,
                state: st,
                latencyMs: 0,
                failures: Number(live.consecutive_failures ?? live.failure_count ?? 0),
              };
            }),
          );
        } else {
          setCompartments([]);
        }
      }
    });
    return () => {
      active = false;
    };
  }, [probeTick, localRefreshTick, isLiveMode]);

  const handleRetryRun = async (runUid: string) => {
    const key = `run:${runUid}`;
    setActingKey(key);
    try {
      await kbApi.retryIngestRun(runUid);
      toast.success(`已提交失败任务重试（原任务 ${runUid.slice(0, 8)}）`);
      setLocalRefreshTick((t) => t + 1);
    } catch (err) {
      toast.error(`任务重试失败：${formatApiError(err, '权限不足或状态不允许重试')}`);
    } finally {
      setActingKey(null);
    }
  };

  const handleReplayOutbox = async (eventId: number) => {
    const key = `outbox:${eventId}`;
    setActingKey(key);
    try {
      await kbApi.replayOutboxEvent(eventId);
      toast.success(`已重放死信发件箱事件 #${eventId}`);
      setLocalRefreshTick((t) => t + 1);
    } catch (err) {
      toast.error(`事件重放失败：${formatApiError(err, '权限不足或事件非 DEAD 状态')}`);
    } finally {
      setActingKey(null);
    }
  };

  const handleApplyQosPolicy = async () => {
    const trimmedDay = dayQuota.trim();
    const trimmedNight = nightQuota.trim();
    if (!/^\d+$/.test(trimmedDay) || !/^\d+$/.test(trimmedNight)) {
      toast.warning('并发上限必须为非负整数');
      return;
    }
    const dayVal = Number(trimmedDay);
    const nightVal = Number(trimmedNight);
    setSavingPolicy(true);
    try {
      if (isLiveMode) {
        await kbApi.updateQosPolicy({
          day_bulk_quota: dayVal,
          night_bulk_quota: nightVal,
          pause_bulk: pauseBulk,
        });
        onDegradeOpenChange(false);
        toast.success('分时段限流策略已生效');
        setLocalRefreshTick((t) => t + 1);
      } else {
        onDegradeOpenChange(false);
        toast.info('策略已在当前演示视图预览生效');
      }
    } catch (err) {
      toast.error(`策略更新失败：${formatApiError(err, '请求异常')}`);
    } finally {
      setSavingPolicy(false);
    }
  };

  const openCount = compartments.filter((c) => c.state === 'open').length;
  const halfOpenCount = compartments.filter((c) => c.state === 'half_open').length;
  const currentHour = new Date().getHours();
  const isDaytime = currentHour >= 8 && currentHour < 20;
  const activePolicyLabel = pauseBulk
    ? '后台批量已暂停'
    : isDaytime
      ? '日间时段 (08:00-20:00)'
      : '夜间时段 (20:00-08:00)';

  const renderLoadErrorBanner = () =>
    isLiveMode && loadError ? (
      <Alert variant="destructive" className="py-2.5">
        <AlertDescription className="flex flex-wrap items-center gap-2 text-xs">
          <StatusBadge tone="danger">监控接口异常</StatusBadge>
          <span>{loadError.message}</span>
          {loadError.traceId && (
            <span className="inline-flex items-center gap-1 font-mono text-[11px]">
              追踪编号：{loadError.traceId}
              <CopyActionButton text={loadError.traceId} label="复制追踪编号" />
            </span>
          )}
        </AlertDescription>
      </Alert>
    ) : null;

  const hasDownInfra = infraStatus.some((item) => item.state === 'down');
  const componentsBadge: { tone: 'success' | 'warning' | 'danger'; label: string } =
    loadError || hasDownInfra
      ? { tone: 'danger', label: '依赖异常' }
      : abnormalDocs.length > 0
        ? { tone: 'warning', label: `存在 ${abnormalDocs.length} 篇异常文档` }
        : { tone: 'success', label: '运行正常' };

  const queues = [
    {
      label: '在线检索队列（保障即时响应）',
      used: p0Used,
      max: p0Max,
      cls: 'bg-[var(--nw-success)]',
    },
    {
      label: '即时上传队列（单文件上传解析）',
      used: p1Used,
      max: p1Max,
      cls: 'bg-primary',
    },
    {
      label: '后台批量队列（批量导入入库）',
      used: p2Used,
      max: p2Max,
      cls: 'bg-[var(--nw-private)]',
    },
  ];

  const getEngineBadgeTone = (status: string): 'success' | 'warning' | 'danger' | 'info' => {
    const low = status.toLowerCase();
    if (low === 'online' || low === 'healthy') return 'success';
    if (low === 'offline' || low === 'down' || low === 'unavailable' || low === 'error')
      return 'danger';
    if (low === 'degraded' || low === 'warning') return 'warning';
    return 'info';
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      {activeTab === 'queues' ? (
        <div className="flex-1 overflow-y-auto overscroll-contain">
          <PageShell className="gap-4">
            {renderLoadErrorBanner()}
            <div className="flex flex-col gap-4 rounded-xl border border-border bg-card p-5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <h2 className="text-sm font-semibold text-foreground">任务并发配额与分时段限流</h2>
                <div className="flex items-center gap-2">
                  <StatusBadge tone={pauseBulk ? 'warning' : 'info'}>
                    {activePolicyLabel}
                  </StatusBadge>
                  <Button variant="outline" size="sm" onClick={() => onDegradeOpenChange(true)}>
                    调整策略
                  </Button>
                </div>
              </div>
              {queues.map((q) => (
                <div
                  key={q.label}
                  className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5"
                >
                  <div className="flex items-center justify-between text-ui">
                    <span className="font-medium text-foreground">{q.label}</span>
                    <span className="font-medium text-[var(--nw-type-accent)] tabular-nums">
                      {q.used} / {q.max} 并发
                    </span>
                  </div>
                  <Progress
                    value={Math.round((q.used / Math.max(1, q.max)) * 100)}
                    indicatorClassName={q.cls}
                  />
                </div>
              ))}
            </div>
          </PageShell>
        </div>
      ) : activeTab === 'components' ? (
        <div className="flex-1 overflow-y-auto overscroll-contain">
          <PageShell className="gap-4">
            {renderLoadErrorBanner()}
            <div className="overflow-hidden rounded-xl border border-border bg-card">
              <div className="flex items-center justify-between border-b border-border px-4 py-3.5 sm:px-5">
                <h2 className="text-sm font-semibold text-foreground">基础组件与异常文档隔离</h2>
                <StatusBadge tone={componentsBadge.tone}>{componentsBadge.label}</StatusBadge>
              </div>
              <div className="grid grid-cols-1 gap-3.5 p-4 sm:grid-cols-2 sm:p-5 lg:grid-cols-4">
                {infraStatus.length === 0 ? (
                  <div className="col-span-full">
                    <EmptyState compact title="暂无组件状态数据" />
                  </div>
                ) : (
                  infraStatus.map((item) => (
                    <div
                      key={item.name}
                      className="flex items-center justify-between rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4"
                    >
                      <span className="text-ui font-semibold text-foreground">{item.name}</span>
                      <StatusBadge
                        tone={
                          item.state === 'online'
                            ? 'success'
                            : item.state === 'disabled'
                              ? 'neutral'
                              : 'danger'
                        }
                      >
                        {item.state === 'online'
                          ? '在线'
                          : item.state === 'disabled'
                            ? '未启用'
                            : '异常'}
                      </StatusBadge>
                    </div>
                  ))
                )}
              </div>
              {abnormalDocs.length === 0 ? (
                <div className="px-5 pb-5 text-xs text-muted-foreground">
                  当前无连续解析失败被隔离的异常文档。
                </div>
              ) : (
                <div className="flex flex-col gap-2 px-5 pb-5">
                  {abnormalDocs.map((doc) => {
                    const runUid =
                      typeof doc.run_uid === 'string' && doc.run_uid.trim()
                        ? doc.run_uid.trim()
                        : null;
                    const docStatus = getIngestStatusDisplay(String(doc.ingest_status ?? 'FAILED'));
                    return (
                      <div
                        key={String(doc.doc_uid)}
                        className="flex items-center justify-between gap-2 rounded-lg border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] p-3 text-xs"
                      >
                        <span className="truncate font-medium text-foreground">
                          {String(doc.title ?? doc.doc_uid)}
                        </span>
                        <div className="flex shrink-0 items-center gap-2">
                          <StatusBadge tone={docStatus.tone}>
                            {docStatus.label} · 失败 {Number(doc.crash_count ?? 0)} 次
                          </StatusBadge>
                          {isLiveMode && runUid && (
                            <Button
                              variant="outline"
                              size="sm"
                              disabled={actingKey === `run:${runUid}`}
                              onClick={() => void handleRetryRun(runUid)}
                            >
                              {actingKey === `run:${runUid}` ? '重试中...' : '重试任务'}
                            </Button>
                          )}
                        </div>
                      </div>
                    );
                  })}
                </div>
              )}
            </div>
          </PageShell>
        </div>
      ) : (
        <div className="flex-1 overflow-y-auto overscroll-contain">
          <PageShell className="gap-4">
            {renderLoadErrorBanner()}
            <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 lg:grid-cols-4">
              {engines.length === 0 ? (
                <div className="col-span-full rounded-xl border border-border bg-card">
                  <EmptyState compact title="暂无解析与模型引擎状态" />
                </div>
              ) : (
                engines.map((eng) => (
                  <div
                    key={eng.key}
                    className="flex flex-col gap-2 rounded-xl border border-border bg-card px-4.5 py-4"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-ui font-semibold text-foreground">{eng.name}</span>
                      <StatusBadge tone={getEngineBadgeTone(eng.status)}>{eng.badge}</StatusBadge>
                    </div>
                    <span className="text-xl font-semibold text-foreground tabular-nums">
                      {eng.metric}
                    </span>
                    <span className="text-xs text-muted-foreground">{eng.detail}</span>
                  </div>
                ))
              )}
            </div>

            <div className="grid grid-cols-1 gap-4 lg:grid-cols-[440px_minmax(0,1fr)]">
              <section className="flex flex-col gap-4 rounded-xl border border-border bg-card p-5">
                <div className="flex items-center justify-between gap-2">
                  <h2 className="text-sm font-semibold text-foreground">
                    任务并发配额与分时段限流
                  </h2>
                  <StatusBadge tone={pauseBulk ? 'warning' : 'info'}>
                    {activePolicyLabel}
                  </StatusBadge>
                </div>

                {queues.map((q) => (
                  <div key={q.label} className="flex flex-col gap-1.5">
                    <div className="flex items-center justify-between text-xs">
                      <span className="font-medium text-foreground">{q.label}</span>
                      <span className="text-[var(--nw-type-accent)] tabular-nums">
                        {q.used} / {q.max} 并发
                      </span>
                    </div>
                    <Progress
                      value={Math.round((q.used / Math.max(1, q.max)) * 100)}
                      indicatorClassName={q.cls}
                    />
                  </div>
                ))}

                <div
                  className={cn(
                    'flex flex-col gap-1 rounded-lg border p-3 text-xs',
                    rttInfo.cooldown
                      ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
                      : 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
                  )}
                >
                  <span className="font-semibold">
                    {rttInfo.cooldown ? '动态限流：退避冷却中' : '动态限流：正常'}
                  </span>
                  <span className="tabular-nums">
                    基准耗时 {rttInfo.baseLabel} · 近期平均 {rttInfo.ewmaLabel} · 降级阈值{' '}
                    {rttInfo.thresholdLabel}
                  </span>
                </div>

                <div className="flex flex-wrap gap-2">
                  {infraStatus.map((item) => (
                    <StatusBadge
                      key={item.name}
                      tone={
                        item.state === 'online'
                          ? 'success'
                          : item.state === 'disabled'
                            ? 'neutral'
                            : 'danger'
                      }
                    >
                      {item.name}（
                      {item.state === 'online'
                        ? '在线'
                        : item.state === 'disabled'
                          ? '未启用'
                          : '异常'}
                      ）
                    </StatusBadge>
                  ))}
                </div>
              </section>

              <section className="flex flex-col overflow-hidden rounded-xl border border-border bg-card">
                <div className="flex items-center justify-between border-b border-border px-5 py-3.5">
                  <h2 className="text-sm font-semibold text-foreground">实时任务与事件</h2>
                  <StatusBadge
                    tone={
                      compartments.length === 0
                        ? 'neutral'
                        : openCount > 0
                          ? 'danger'
                          : halfOpenCount > 0
                            ? 'warning'
                            : 'success'
                    }
                  >
                    {compartments.length === 0
                      ? '状态未知'
                      : openCount > 0
                        ? `${openCount} 项已熔断降级`
                        : halfOpenCount > 0
                          ? `${halfOpenCount} 项试探恢复中`
                          : '全部服务正常'}
                  </StatusBadge>
                </div>
                <Table className="min-w-[520px]">
                  <TableHeader className="bg-[var(--nw-surface-muted)]">
                    <TableRow className="hover:bg-transparent">
                      <TableHead className="px-4">时间</TableHead>
                      <TableHead className="px-4">队列</TableHead>
                      <TableHead className="px-4">任务与事件摘要</TableHead>
                      <TableHead className="px-4">状态</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {events.length === 0 ? (
                      <TableRow className="hover:bg-transparent">
                        <TableCell colSpan={4} className="p-0">
                          <EmptyState compact title="暂无实时任务与事件记录" />
                        </TableCell>
                      </TableRow>
                    ) : (
                      events.map((ev, idx) => (
                        <TableRow key={`${ev.seq}-${idx}`}>
                          <TableCell className="px-4 text-xs text-muted-foreground tabular-nums">
                            {ev.time}
                          </TableCell>
                          <TableCell className="px-4">
                            <StatusBadge tone="neutral">{ev.queueLabel}</StatusBadge>
                          </TableCell>
                          <TableCell className="max-w-[320px] truncate px-4 text-xs text-foreground">
                            {ev.title}
                          </TableCell>
                          <TableCell className="px-4">
                            <div className="flex items-center gap-2">
                              <StatusBadge
                                tone={
                                  ev.tone === 'success'
                                    ? 'success'
                                    : ev.tone === 'danger'
                                      ? 'danger'
                                      : 'info'
                                }
                              >
                                {ev.statusLabel}
                              </StatusBadge>
                              {isLiveMode &&
                                ev.kind === 'run' &&
                                ev.runUid &&
                                (ev.rawStatus === 'FAILED' ||
                                  ev.rawStatus === 'POISONED' ||
                                  ev.rawStatus === 'CANCELLED') && (
                                  <Button
                                    variant="link"
                                    size="xs"
                                    className="h-auto p-0"
                                    disabled={actingKey === `run:${ev.runUid}`}
                                    onClick={() => void handleRetryRun(ev.runUid!)}
                                  >
                                    {actingKey === `run:${ev.runUid}` ? '重试中...' : '重试任务'}
                                  </Button>
                                )}
                              {isLiveMode &&
                                ev.kind === 'outbox' &&
                                ev.eventId !== undefined &&
                                ev.rawStatus === 'DEAD' && (
                                  <Button
                                    variant="link"
                                    size="xs"
                                    className="h-auto p-0"
                                    disabled={actingKey === `outbox:${ev.eventId}`}
                                    onClick={() => void handleReplayOutbox(ev.eventId!)}
                                  >
                                    {actingKey === `outbox:${ev.eventId}`
                                      ? '重放中...'
                                      : '重放失败事件'}
                                  </Button>
                                )}
                            </div>
                          </TableCell>
                        </TableRow>
                      ))
                    )}
                  </TableBody>
                </Table>
              </section>
            </div>
          </PageShell>
        </div>
      )}

      <Sheet open={degradeOpen} onOpenChange={onDegradeOpenChange}>
        <SheetContent className="sm:max-w-[520px]">
          <SheetHeader>
            <SheetTitle>服务异常自动降级策略</SheetTitle>
            <SheetDescription>查看各组件健康状态，并调整后台批量任务的并发上限。</SheetDescription>
          </SheetHeader>
          <div className="flex flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-6 py-5">
            <div className="flex flex-col gap-2.5">
              <span className="text-xs font-semibold text-muted-foreground">
                各解析与检索组件当前状态
              </span>
              {compartments.map((c) => {
                const display = getCircuitStateDisplay(c.state);
                return (
                  <div
                    key={c.key}
                    className="flex flex-col gap-1 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-ui font-semibold text-foreground">{c.label}</span>
                      <StatusBadge tone={display.tone}>{display.label}</StatusBadge>
                    </div>
                    <span className="text-xs text-muted-foreground">{c.subtitle}</span>
                    <span className="text-[11px] text-[var(--nw-type-accent)] tabular-nums">
                      {c.thresholdText} · {c.fallbackText}
                      {c.failures > 0 ? ` · 连续失败 ${c.failures} 次` : ''}
                    </span>
                  </div>
                );
              })}
            </div>

            <div className="flex flex-col gap-3 border-t border-border pt-4">
              <span className="text-xs font-semibold text-muted-foreground">
                分时段批量并发上限
              </span>
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <FormField id="day-quota" label="日间上限 (08:00-20:00)">
                  <Input
                    id="day-quota"
                    type="text"
                    inputMode="numeric"
                    value={dayQuota}
                    onChange={(e) => setDayQuota(e.target.value)}
                    className="h-8 text-ui"
                  />
                </FormField>
                <FormField id="night-quota" label="夜间上限 (20:00-08:00)">
                  <Input
                    id="night-quota"
                    type="text"
                    inputMode="numeric"
                    value={nightQuota}
                    onChange={(e) => setNightQuota(e.target.value)}
                    className="h-8 text-ui"
                  />
                </FormField>
              </div>
              <div className="flex items-center justify-between gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3">
                <div className="flex flex-col">
                  <span className="text-ui font-medium text-foreground">暂停后台批量队列</span>
                  <span className="text-xs text-muted-foreground">
                    高峰期优先保障在线检索与即时上传
                  </span>
                </div>
                <Switch
                  checked={pauseBulk}
                  onCheckedChange={setPauseBulk}
                  aria-label="暂停后台批量队列"
                />
              </div>
            </div>
          </div>
          <SheetFooter className="justify-between">
            <Button
              variant="outline"
              size="sm"
              disabled={savingPolicy}
              onClick={() => {
                setDayQuota('12');
                setNightQuota('64');
                setPauseBulk(false);
                toast.info('已填入默认值，请点击「应用策略」生效');
              }}
            >
              恢复默认
            </Button>
            <Button size="sm" loading={savingPolicy} onClick={() => void handleApplyQosPolicy()}>
              应用策略
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>
    </div>
  );
}
