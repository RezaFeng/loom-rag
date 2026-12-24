import { useEffect, useState } from 'react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppSheet } from '@/components/ui/overlays';
import { AppInput, AppProgress, AppSwitch } from '@/components/ui/controls';
import { INITIAL_EVENTS, INITIAL_QOS_COMPARTMENTS } from '@/data/demo-data';
import { kbApi } from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import type { QosCompartmentView, SystemEventRow } from '@/types/console';

export interface MonitorPageProps {
  activeTab: 'engines' | 'queues' | 'components';
  degradeOpen: boolean;
  onDegradeOpenChange: (open: boolean) => void;
  probeTick: number;
}

export function MonitorPage({ activeTab, degradeOpen, onDegradeOpenChange, probeTick }: MonitorPageProps) {
  const { pushToast } = useToast();
  const [compartments, setCompartments] = useState<QosCompartmentView[]>(INITIAL_QOS_COMPARTMENTS);
  const [events] = useState<SystemEventRow[]>(INITIAL_EVENTS);
  const [infraStatus, setInfraStatus] = useState<Array<{ name: string; state: 'online' | 'disabled' | 'down' }>>([
    { name: '对象存储', state: 'online' },
    { name: '数据库', state: 'online' },
    { name: 'Redis', state: 'online' },
    { name: '检索索引', state: 'online' },
  ]);
  const [p0Used, setP0Used] = useState(4);
  const [p0Max, setP0Max] = useState(32);
  const [p1Used, setP1Used] = useState(2);
  const [p1Max, setP1Max] = useState(24);
  const [p2Used, setP2Used] = useState(8);
  const [p2Max, setP2Max] = useState(16);
  const [rttInfo, setRttInfo] = useState({ baseLabel: '42 ms', ewmaLabel: '56 ms', thresholdLabel: '105 ms', cooldown: false });
  const [dayQuota, setDayQuota] = useState('12');
  const [nightQuota, setNightQuota] = useState('64');
  const [pauseBulk, setPauseBulk] = useState(false);

  useEffect(() => {
    let active = true;
    const toInfraState = (comp?: { enabled?: boolean; status?: string }): 'online' | 'disabled' | 'down' => {
      if (!comp || comp.enabled === false) return 'disabled';
      return comp.status === 'unavailable' ? 'down' : 'online';
    };
    Promise.allSettled([kbApi.checkHealth(), kbApi.getQosMetrics()]).then(([hRes, qRes]) => {
      if (!active) return;
      if (hRes.status === 'fulfilled' && hRes.value.components) {
        const comps = hRes.value.components;
        setInfraStatus([
          { name: '数据库', state: toInfraState(comps.database) },
          { name: 'Redis', state: toInfraState(comps.redis) },
          { name: '对象存储', state: toInfraState(comps.rustfs) },
          { name: '检索索引', state: toInfraState(comps.opensearch) },
        ]);
      }
      if (qRes.status === 'fulfilled' && qRes.value) {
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
        const circuits = (qRes.value.circuits ?? {}) as Record<string, { state?: string; failure_count?: number }>;
        if (Object.keys(circuits).length > 0) {
          setCompartments((prev) =>
            prev.map((c) => {
              const live = circuits[c.key];
              if (!live) return c;
              const st = live.state === 'open' ? 'open' : live.state === 'half_open' ? 'half_open' : 'closed';
              return { ...c, state: st, failures: Number(live.failure_count ?? 0) };
            }),
          );
        }
      }
    });
    return () => {
      active = false;
    };
  }, [probeTick]);

  const halfOpenCount = compartments.filter((c) => c.state !== 'closed').length;

  if (activeTab === 'queues') {
    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4">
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
      <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4">
        <div className="bg-canvas border border-nw-line rounded-[12px] overflow-hidden">
          <div className="px-5 py-3.5 border-b border-nw-line flex items-center justify-between">
            <h2 className="text-[14px] font-semibold text-nw-ink">基础组件与异常文档隔离</h2>
            <AppBadge tone="success">运行正常</AppBadge>
          </div>
          <div className="p-5 grid grid-cols-2 lg:grid-cols-4 gap-3.5">
            {infraStatus.map((item) => (
              <div key={item.name} className="p-4 rounded-[10px] border border-nw-line bg-surface-subtle flex items-center justify-between">
                <span className="text-[13px] font-semibold text-nw-ink">{item.name}</span>
                <AppBadge tone={item.state === 'online' ? 'success' : item.state === 'disabled' ? 'neutral' : 'danger'}>
                  {item.state === 'online' ? '在线' : item.state === 'disabled' ? '未启用' : '异常'}
                </AppBadge>
              </div>
            ))}
          </div>
          <div className="px-5 pb-5 text-[12px] text-nw-muted">当前无连续解析失败被隔离的异常文档。</div>
        </div>
      </div>
    );
  }

  return (
    <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4">
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3.5">
        {[
          { name: 'OCR 识别服务', latency: '38 ms', desc: '扫描 / 表格 / 签章', badge: '在线', tone: 'success' as const },
          { name: '复杂版面解析', latency: '112 ms', desc: '公式 / 复杂版面', badge: '在线', tone: 'success' as const },
          { name: '视觉多模态模型', latency: '260 ms', desc: '兜底视觉识别', badge: '待命可用', tone: 'info' as const },
          { name: '向量与重排服务', latency: 'P95 62 ms', desc: '向量化 / 精排', badge: '在线', tone: 'success' as const },
        ].map((eng) => (
          <div key={eng.name} className="bg-canvas border border-nw-line rounded-[10px] px-[18px] py-4 flex flex-col gap-2">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[13px] font-semibold text-nw-ink">{eng.name}</span>
              <AppBadge tone={eng.tone}>{eng.badge}</AppBadge>
            </div>
            <span className="text-[20px] font-semibold text-nw-ink tabular-nums">{eng.latency}</span>
            <span className="text-[12px] text-nw-muted">{eng.desc}</span>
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
            <table className="w-full border-collapse">
              <thead>
                <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">时间</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">队列</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">任务与事件摘要</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">状态与耗时</th>
                </tr>
              </thead>
              <tbody>
                {events.map((ev) => (
                  <tr key={ev.seq} className="h-11 border-b border-border-row last:border-b-0">
                    <td className="px-4 text-[12px] text-nw-muted tabular-nums whitespace-nowrap">{ev.time}</td>
                    <td className="px-4 whitespace-nowrap"><AppBadge tone="neutral">{ev.queueLabel}</AppBadge></td>
                    <td className="px-4 text-[12px] text-nw-ink truncate max-w-[320px]">{ev.title}</td>
                    <td className="px-4 whitespace-nowrap">
                      <AppBadge tone={ev.tone === 'success' ? 'success' : 'info'}>{ev.statusLabel}</AppBadge>
                    </td>
                  </tr>
                ))}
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
              onClick={() => {
                onDegradeOpenChange(false);
                pushToast('策略已在当前控制台预览生效（服务端配置需通过环境变量持久化）', 'info');
              }}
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
          <div className="grid grid-cols-2 gap-3">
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
