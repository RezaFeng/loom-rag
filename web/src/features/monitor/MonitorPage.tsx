import { useEffect, useState } from 'react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppSheet } from '@/components/ui/overlays';
import { AppInput, AppProgress, AppSwitch } from '@/components/ui/controls';
import { INITIAL_EVENTS, INITIAL_QOS_COMPARTMENTS } from '@/data/demo-data';
import { extractErrorTraceId, formatApiError, kbApi } from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import type { QosCompartmentView, SystemEventRow } from '@/types/console';

export interface MonitorPageProps {
  isLiveMode: boolean;
  activeTab: 'engines' | 'queues' | 'components';
  degradeOpen: boolean;
  onDegradeOpenChange: (open: boolean) => void;
  probeTick: number;
}

const DEMO_ENGINES = [
  { key: 'doc_parser', name: 'OCR 识别服务', status: 'online', badge: '在线', detail: '扫描 / 表格 / 签章', metric: '38 ms' },
  { key: 'tabular_engine', name: '复杂版面解析', status: 'online', badge: '在线', detail: '公式 / 复杂版面', metric: '112 ms' },
  { key: 'vision_engine', name: '视觉多模态模型', status: 'standby', badge: '待命可用', detail: '兜底视觉识别', metric: '260 ms' },
  { key: 'model_gateway', name: '向量与重排服务', status: 'online', badge: '在线', detail: '向量化 / 精排', metric: 'P95 62 ms' },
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
    label: 'Qdrant 混合检索引擎',
    subtitle: '稠密向量与原生 IDF 稀疏单引擎',
    thresholdText: '连续失败 5 次触发',
    fallbackText: '恢复时长 30 秒，切换只读降级提示',
  },
};

export function MonitorPage({ isLiveMode, activeTab, degradeOpen, onDegradeOpenChange, probeTick }: MonitorPageProps) {
  const { pushToast } = useToast();
  const [compartments, setCompartments] = useState<QosCompartmentView[]>(() => (isLiveMode ? [] : INITIAL_QOS_COMPARTMENTS));
  const [events, setEvents] = useState<SystemEventRow[]>(() => (isLiveMode ? [] : INITIAL_EVENTS));
  const [engines, setEngines] = useState<Array<{ key: string; name: string; status: string; badge: string; detail: string; metric: string }>>(
    () => (isLiveMode ? [] : DEMO_ENGINES),
  );
  const [abnormalDocs, setAbnormalDocs] = useState<Array<Record<string, unknown>>>([]);
  const [infraStatus, setInfraStatus] = useState<Array<{ name: string; state: 'online' | 'disabled' | 'down' }>>(
    () => (isLiveMode ? [] : DEMO_INFRA),
  );
  const [loadError, setLoadError] = useState<{ message: string; traceId?: string } | null>(null);
  const [localRefreshTick, setLocalRefreshTick] = useState(0);
  const [actingKey, setActingKey] = useState<string | null>(null);
  const [p0Used, setP0Used] = useState(0);
  const [p0Max, setP0Max] = useState(32);
  const [p1Used, setP1Used] = useState(0);
  const [p1Max, setP1Max] = useState(24);
  const [p2Used, setP2Used] = useState(0);
  const [p2Max, setP2Max] = useState(16);
  const [rttInfo, setRttInfo] = useState({ baseLabel: '暂无采样', ewmaLabel: '暂无采样', thresholdLabel: '待建立基准', cooldown: false });
  const [dayQuota, setDayQuota] = useState('12');
  const [nightQuota, setNightQuota] = useState('64');
  const [pauseBulk, setPauseBulk] = useState(false);

  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;
    const toInfraState = (comp?: { enabled?: boolean; status?: string }): 'online' | 'disabled' | 'down' => {
      if (!comp || comp.enabled === false) return 'disabled';
      return comp.status === 'unavailable' ? 'down' : 'online';
    };
    Promise.allSettled([kbApi.checkHealth(), kbApi.getQosMetrics(), kbApi.getMonitorOverview()]).then(([hRes, qRes, mRes]) => {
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
          const runUid = typeof item.run_uid === 'string' && item.run_uid.trim() ? item.run_uid.trim() : undefined;
          const eventId = typeof item.event_id === 'number' && Number.isFinite(item.event_id) ? item.event_id : undefined;
          const statusLabel = isOk
            ? '已完成'
            : st === 'DEAD'
              ? '死信'
              : st === 'POISONED'
                ? '已隔离'
                : isErr
                  ? '失败'
                  : st;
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
        setAbnormalDocs(Array.isArray(mRes.value.abnormal_documents) ? mRes.value.abnormal_documents : []);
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
          { state?: string; failure_count?: number; consecutive_failures?: number; failure_threshold?: number; cooldown_seconds?: number }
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
                subtitle: '运行时熔断隔离舱',
                thresholdText: `连续失败 ${Number(live.failure_threshold ?? 5)} 次触发`,
                fallbackText: `恢复时长 ${Number(live.cooldown_seconds ?? 30)} 秒`,
              };
              const st: QosCompartmentView['state'] =
                live.state === 'open' ? 'open' : live.state === 'half_open' ? 'half_open' : 'closed';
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
      pushToast(`已提交失败任务重试（原任务 ${runUid.slice(0, 8)}）`, 'success');
      setLocalRefreshTick((t) => t + 1);
    } catch (err) {
      pushToast(`任务重试失败：${formatApiError(err, '权限不足或状态不允许重试')}`, 'danger');
    } finally {
      setActingKey(null);
    }
  };

  const handleReplayOutbox = async (eventId: number) => {
    const key = `outbox:${eventId}`;
    setActingKey(key);
    try {
      await kbApi.replayOutboxEvent(eventId);
      pushToast(`已重放死信发件箱事件 #${eventId}`, 'success');
      setLocalRefreshTick((t) => t + 1);
    } catch (err) {
      pushToast(`事件重放失败：${formatApiError(err, '权限不足或事件非 DEAD 状态')}`, 'danger');
    } finally {
      setActingKey(null);
    }
  };

  const handleApplyQosPolicy = async () => {
    if (isLiveMode) {
      try {
        await kbApi.updateQosPolicy({
          day_bulk_quota: Math.max(0, Number(dayQuota) || 0),
          night_bulk_quota: Math.max(0, Number(nightQuota) || 0),
          pause_bulk: pauseBulk,
        });
        onDegradeOpenChange(false);
        pushToast('QoS 分时段限流策略已实时生效', 'success');
      } catch (err) {
        pushToast(`策略更新失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    onDegradeOpenChange(false);
    pushToast('策略已在当前控制台预览生效', 'info');
  };

  const halfOpenCount = compartments.filter((c) => c.state !== 'closed').length;

  const renderLoadErrorBanner = () =>
    isLiveMode && loadError ? (
      <div
        role="alert"
        className="px-4 py-2.5 rounded-[10px] bg-semantic-danger-bg border border-semantic-danger-border text-semantic-danger-ink text-[12px] flex items-center gap-2 flex-wrap"
      >
        <AppBadge tone="danger">监控接口异常</AppBadge>
        <span>{loadError.message}</span>
        {loadError.traceId && <span className="font-mono text-[11px]">trace_id: {loadError.traceId}</span>}
      </div>
    ) : null;

  const hasDownInfra = infraStatus.some((item) => item.state === 'down');
  const componentsBadge: { tone: 'success' | 'warning' | 'danger'; label: string } =
    loadError || hasDownInfra
      ? { tone: 'danger', label: '依赖异常' }
      : abnormalDocs.length > 0
        ? { tone: 'warning', label: `存在 ${abnormalDocs.length} 篇异常文档` }
        : { tone: 'success', label: '运行正常' };

  if (activeTab === 'queues') {
    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-3.5 py-4 sm:px-6 sm:py-5 flex flex-col gap-4">
        {renderLoadErrorBanner()}
        <div className="bg-canvas border border-nw-line rounded-[12px] p-5 flex flex-col gap-4">
          <h2 className="text-[14px] font-semibold text-nw-ink">任务并发配额与分时段限流</h2>
          {[
            { label: '在线检索队列（保障即时响应）', used: p0Used, max: p0Max, cls: 'bg-semantic-success-ink' },
            { label: '即时上传队列（单文件上传解析）', used: p1Used, max: p1Max, cls: 'bg-nw-accent' },
            { label: '后台批量队列（批量导入入库）', used: p2Used, max: p2Max, cls: 'bg-nw-violet' },
          ].map((q) => (
            <div key={q.label} className="flex flex-col gap-2 p-3.5 rounded-[10px] border border-nw-line bg-surface-subtle">
              <div className="flex items-center justify-between text-[13px]">
                <span className="font-medium text-nw-ink">{q.label}</span>
                <span className="text-nw-type-accent font-medium tabular-nums">
                  {q.used} / {q.max} 并发
                </span>
              </div>
              <AppProgress value={Math.round((q.used / Math.max(1, q.max)) * 100)} indicatorClassName={q.cls} />
            </div>
          ))}
        </div>
      </div>
    );
  }

  if (activeTab === 'components') {
    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-3.5 py-4 sm:px-6 sm:py-5 flex flex-col gap-4">
        {renderLoadErrorBanner()}
        <div className="bg-canvas border border-nw-line rounded-[12px] overflow-hidden">
          <div className="px-4 sm:px-5 py-3.5 border-b border-nw-line flex items-center justify-between">
            <h2 className="text-[14px] font-semibold text-nw-ink">基础组件与异常文档隔离</h2>
            <AppBadge tone={componentsBadge.tone}>{componentsBadge.label}</AppBadge>
          </div>
          <div className="p-4 sm:p-5 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3.5">
            {infraStatus.map((item) => (
              <div key={item.name} className="p-4 rounded-[10px] border border-nw-line bg-surface-subtle flex items-center justify-between">
                <span className="text-[13px] font-semibold text-nw-ink">{item.name}</span>
                <AppBadge tone={item.state === 'online' ? 'success' : item.state === 'disabled' ? 'neutral' : 'danger'}>
                  {item.state === 'online' ? '在线' : item.state === 'disabled' ? '未启用' : '异常'}
                </AppBadge>
              </div>
            ))}
          </div>
          {abnormalDocs.length === 0 ? (
            <div className="px-5 pb-5 text-[12px] text-nw-muted">当前无连续解析失败被隔离的异常文档。</div>
          ) : (
            <div className="px-5 pb-5 flex flex-col gap-2">
              {abnormalDocs.map((doc) => {
                const runUid = typeof doc.run_uid === 'string' && doc.run_uid.trim() ? doc.run_uid.trim() : null;
                return (
                  <div key={String(doc.doc_uid)} className="p-3 rounded-[8px] border border-semantic-danger-border bg-semantic-danger-bg/40 flex items-center justify-between gap-2 text-[12px]">
                    <span className="font-medium text-nw-ink truncate">{String(doc.title ?? doc.doc_uid)}</span>
                    <div className="flex items-center gap-2 shrink-0">
                      <AppBadge tone="danger">
                        {String(doc.ingest_status ?? 'FAILED')} · 失败 {Number(doc.crash_count ?? 0)} 次
                      </AppBadge>
                      {isLiveMode && runUid && (
                        <AppButton
                          variant="outline"
                          size="sm"
                          disabled={actingKey === `run:${runUid}`}
                          onClick={() => void handleRetryRun(runUid)}
                        >
                          {actingKey === `run:${runUid}` ? '重试中...' : '重试任务'}
                        </AppButton>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </div>
    );
  }

  return (
    <div className="flex-1 overflow-y-auto scrollbar-thin px-3.5 py-4 sm:px-6 sm:py-5 flex flex-col gap-4">
      {isLiveMode && loadError && (
        <div
          role="alert"
          className="px-4 py-2.5 rounded-[10px] bg-semantic-danger-bg border border-semantic-danger-border text-semantic-danger-ink text-[12px] flex items-center gap-2 flex-wrap"
        >
          <AppBadge tone="danger">监控接口异常</AppBadge>
          <span>{loadError.message}</span>
          {loadError.traceId && <span className="font-mono text-[11px]">trace_id: {loadError.traceId}</span>}
        </div>
      )}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3.5">
        {engines.map((eng) => (
          <div key={eng.key} className="bg-canvas border border-nw-line rounded-[10px] px-[18px] py-4 flex flex-col gap-2">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[13px] font-semibold text-nw-ink">{eng.name}</span>
              <AppBadge tone={eng.status === 'online' ? 'success' : 'info'}>{eng.badge}</AppBadge>
            </div>
            <span className="text-[20px] font-semibold text-nw-ink tabular-nums">{eng.metric}</span>
            <span className="text-[12px] text-nw-muted">{eng.detail}</span>
          </div>
        ))}
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-[440px_minmax(0,1fr)] gap-4">
        <section className="bg-canvas border border-nw-line rounded-[12px] p-5 flex flex-col gap-4">
          <div className="flex items-center justify-between gap-2">
            <h2 className="text-[14px] font-semibold text-nw-ink">任务并发配额与分时段限流</h2>
            <AppBadge tone="info">日间限流 (08:00-20:00)</AppBadge>
          </div>

          {[
            { label: '在线检索队列（保障即时响应）', used: p0Used, max: p0Max, cls: 'bg-semantic-success-ink' },
            { label: '即时上传队列（单文件上传解析）', used: p1Used, max: p1Max, cls: 'bg-nw-accent' },
            { label: '后台批量队列（批量导入入库）', used: p2Used, max: p2Max, cls: 'bg-nw-violet' },
          ].map((q) => (
            <div key={q.label} className="flex flex-col gap-1.5">
              <div className="flex items-center justify-between text-[12px]">
                <span className="text-nw-ink font-medium">{q.label}</span>
                <span className="text-nw-type-accent tabular-nums">
                  {q.used} / {q.max} 并发
                </span>
              </div>
              <AppProgress value={Math.round((q.used / Math.max(1, q.max)) * 100)} indicatorClassName={q.cls} />
            </div>
          ))}

          <div
            className={
              rttInfo.cooldown
                ? 'p-3 rounded-[8px] bg-semantic-warning-bg border border-semantic-warning-border flex flex-col gap-1 text-[12px]'
                : 'p-3 rounded-[8px] bg-semantic-success-bg border border-semantic-success-border flex flex-col gap-1 text-[12px]'
            }
          >
            <span className={rttInfo.cooldown ? 'font-semibold text-semantic-warning-ink' : 'font-semibold text-semantic-success-ink'}>
              {rttInfo.cooldown ? '动态限流：退避冷却中' : '动态限流：正常'}
            </span>
            <span className={rttInfo.cooldown ? 'text-semantic-warning-ink/90 tabular-nums' : 'text-semantic-success-ink/90 tabular-nums'}>
              基准耗时 {rttInfo.baseLabel} 滑动平均 {rttInfo.ewmaLabel} 降级阈值 {rttInfo.thresholdLabel}
            </span>
          </div>

          <div className="flex flex-wrap gap-2">
            {infraStatus.map((item) => (
              <AppBadge key={item.name} tone={item.state === 'online' ? 'success' : item.state === 'disabled' ? 'neutral' : 'danger'}>
                {item.name}（{item.state === 'online' ? '在线' : item.state === 'disabled' ? '未启用' : '异常'}）
              </AppBadge>
            ))}
          </div>
        </section>

        <section className="bg-canvas border border-nw-line rounded-[12px] overflow-hidden flex flex-col">
          <div className="px-5 py-3.5 border-b border-nw-line flex items-center justify-between">
            <h2 className="text-[14px] font-semibold text-nw-ink">实时任务与事件</h2>
            <AppBadge tone={halfOpenCount > 0 ? 'warning' : 'success'}>
              {halfOpenCount > 0 ? `${halfOpenCount} 项试探恢复中` : '全部服务正常'}
            </AppBadge>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full min-w-[520px] border-collapse">
              <thead>
                <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">时间</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">队列</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">任务与事件摘要</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">状态与耗时</th>
                </tr>
              </thead>
              <tbody>
                {events.length === 0 ? (
                  <tr>
                    <td colSpan={4} className="py-10 text-center text-[12px] text-nw-muted">
                      暂无实时任务与发件箱事件记录。
                    </td>
                  </tr>
                ) : (
                  events.map((ev, idx) => (
                    <tr key={`${ev.seq}-${idx}`} className="h-11 border-b border-border-row last:border-b-0">
                      <td className="px-4 text-[12px] text-nw-muted tabular-nums whitespace-nowrap">{ev.time}</td>
                      <td className="px-4 whitespace-nowrap"><AppBadge tone="neutral">{ev.queueLabel}</AppBadge></td>
                      <td className="px-4 text-[12px] text-nw-ink truncate max-w-[320px]">{ev.title}</td>
                      <td className="px-4 whitespace-nowrap">
                        <div className="flex items-center gap-2">
                          <AppBadge tone={ev.tone === 'success' ? 'success' : ev.tone === 'danger' ? 'danger' : 'info'}>{ev.statusLabel}</AppBadge>
                          {isLiveMode &&
                            ev.kind === 'run' &&
                            ev.runUid &&
                            (ev.rawStatus === 'FAILED' || ev.rawStatus === 'POISONED' || ev.rawStatus === 'CANCELLED') && (
                              <AppButton
                                variant="link"
                                className="text-[12px]"
                                disabled={actingKey === `run:${ev.runUid}`}
                                onClick={() => void handleRetryRun(ev.runUid!)}
                              >
                                {actingKey === `run:${ev.runUid}` ? '重试中...' : '重试任务'}
                              </AppButton>
                            )}
                          {isLiveMode && ev.kind === 'outbox' && ev.eventId !== undefined && ev.rawStatus === 'DEAD' && (
                            <AppButton
                              variant="link"
                              className="text-[12px]"
                              disabled={actingKey === `outbox:${ev.eventId}`}
                              onClick={() => void handleReplayOutbox(ev.eventId!)}
                            >
                              {actingKey === `outbox:${ev.eventId}` ? '重放中...' : '重放死信'}
                            </AppButton>
                          )}
                        </div>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </section>
      </div>

      {/* 05.02 服务异常自动降级策略抽屉 */}
      <AppSheet
        open={degradeOpen}
        onOpenChange={onDegradeOpenChange}
        title="服务异常自动降级策略"
        width="sm"
        footer={
          <>
            <AppButton
              variant="outline"
              size="sm"
              onClick={() => {
                setDayQuota('12');
                setNightQuota('64');
                setPauseBulk(false);
                pushToast('已恢复默认策略', 'info');
              }}
            >
              恢复默认
            </AppButton>
            <AppButton
              variant="primary"
              size="sm"
              onClick={() => void handleApplyQosPolicy()}
            >
              应用策略
            </AppButton>
          </>
        }
      >
        <div className="flex flex-col gap-2.5">
          <span className="text-[12px] font-semibold text-nw-muted">各解析与检索组件当前状态</span>
          {compartments.map((c) => (
            <div key={c.key} className="p-3.5 rounded-[10px] border border-nw-line bg-surface-subtle flex flex-col gap-1">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[13px] font-semibold text-nw-ink">{c.label}</span>
                <AppBadge tone={c.state === 'closed' ? 'success' : c.state === 'half_open' ? 'warning' : 'danger'}>
                  {c.state === 'closed' ? '正常' : c.state === 'half_open' ? '试探恢复中' : '已降级'}
                </AppBadge>
              </div>
              <span className="text-[12px] text-nw-muted">{c.subtitle}</span>
              <span className="text-[11px] text-nw-type-accent">{c.thresholdText} {c.fallbackText}</span>
            </div>
          ))}
        </div>

        <div className="flex flex-col gap-3 pt-2 border-t border-nw-line">
          <span className="text-[12px] font-semibold text-nw-muted">分时段批量并发上限</span>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div className="flex flex-col gap-1.5">
              <label htmlFor="day-quota" className="text-[12px] text-nw-body">日间上限 (08:00-20:00)</label>
              <AppInput id="day-quota" compact value={dayQuota} onChange={(e) => setDayQuota(e.target.value)} />
            </div>
            <div className="flex flex-col gap-1.5">
              <label htmlFor="night-quota" className="text-[12px] text-nw-body">夜间上限 (20:00-08:00)</label>
              <AppInput id="night-quota" compact value={nightQuota} onChange={(e) => setNightQuota(e.target.value)} />
            </div>
          </div>
          <div className="flex items-center justify-between gap-3 p-3 rounded-[10px] bg-surface-subtle border border-nw-line">
            <div className="flex flex-col">
              <span className="text-[13px] font-medium text-nw-ink">暂停后台批量队列</span>
              <span className="text-[12px] text-nw-muted">高峰期优先保障在线检索与即时上传</span>
            </div>
            <AppSwitch checked={pauseBulk} onCheckedChange={setPauseBulk} ariaLabel="暂停后台批量队列" />
          </div>
        </div>
      </AppSheet>
    </div>
  );
}
