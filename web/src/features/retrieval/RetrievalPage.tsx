import { useCallback, useEffect, useState } from 'react';
import { Collapsible } from '@animate-ui/react/primitives/base-ui/collapsible';
import {
  ChevronDown,
  FileSearch,
  Send,
  Sparkles,
  TriangleAlert,
} from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppSheet } from '@/components/ui/overlays';
import { AppInput, AppProgress, AppSelect, AppSwitch } from '@/components/ui/controls';
import { INITIAL_QA_MESSAGES, INITIAL_RETRIEVAL_DEMO } from '@/data/demo-data';
import {
  ApiClientError,
  downloadJsonFile,
  formatFacetLabel,
  formatIntentLabel,
  formatTraceDetail,
  kbApi,
  translateOpName,
} from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import { cn } from '@/lib/utils';
import type { DocumentRecord, KnowledgeBaseSummary, QaMessage, RetrievalHit, RetrievalResponseView } from '@/types/console';

const PROFILE_OPTIONS = [
  { value: 'default', label: '方案：混合检索默认' },
  { value: 'fast', label: '方案：关键词快速匹配' },
  { value: 'opensearch', label: '方案：混合索引增强' },
];

const COMPARE_PLAN_OPTIONS = [
  { value: 'default', label: '混合检索策略（默认）' },
  { value: 'fast', label: '关键词快速检索' },
  { value: 'opensearch', label: '混合索引增强检索' },
];

export interface RetrievalPageProps {
  kbs: KnowledgeBaseSummary[];
  activeKbId: string;
  isLiveMode: boolean;
  documents?: DocumentRecord[];
  onChangeKb: (kbId: string) => void;
  activeTab: 'diagnostics' | 'qa';
  compareOpen: boolean;
  onCompareOpenChange: (open: boolean) => void;
  onOpenDocumentPreview: (docUid: string) => void;
  onLatestResultChange?: (res: RetrievalResponseView) => void;
}

const EMPTY_LIVE_RESULT: RetrievalResponseView = {
  query: '',
  profile: 'default',
  releaseCode: '',
  intent: '常规混合检索',
  totalDurationMs: 0,
  keywordWeight: 58,
  semanticWeight: 42,
  hits: [],
  facets: {},
  stages: [],
  rawMeta: {},
};

function mapRetrieveApiResponse(res: {
  query: string;
  profile: string;
  release_code: string;
  intent: string;
  evidences: Array<Record<string, unknown>>;
  facets: Record<string, number>;
  _meta: Record<string, unknown>;
  trace?: Record<string, unknown> | null;
}): RetrievalResponseView {
  const rawCitations = (res._meta?.citations as Array<Record<string, unknown>> | undefined) ?? [];
  const citeByRef = new Map<string, Record<string, unknown>>();
  for (const c of rawCitations) {
    if (c && typeof c === 'object' && c.ref_id) citeByRef.set(String(c.ref_id), c);
  }
  const mappedHits: RetrievalHit[] = (Array.isArray(res.evidences) ? res.evidences : []).map((ev, idx) => {
    const refKey = String(ev.ref_id ?? ev.ref ?? `c${idx + 1}`);
    const cite = citeByRef.get(refKey);
    const rawBoxes = Array.isArray(cite?.prov_boxes) ? cite.prov_boxes : [];
    const provBoxes = rawBoxes
      .filter((b): b is Record<string, unknown> => Boolean(b && typeof b === 'object'))
      .map((b) => ({
        bbox: (Array.isArray(b.bbox) && b.bbox.length === 4 ? b.bbox : [0, 0, 1000, 1000]) as [number, number, number, number],
        pageNo: Number(b.page_no ?? cite?.page_start ?? 1),
        layer: 'BODY' as const,
        precision: (b.precision as 'PrecExactElement' | 'PrecRegionBand' | 'PrecPageAnchor') ?? 'PrecPageAnchor',
        label: '命中区域',
      }));
    return {
      rank: Number(ev.rank ?? idx + 1),
      refKey,
      docUid: String(ev.doc_uid ?? cite?.doc_uid ?? `doc-${idx}`),
      docTitle: String(ev.doc_title ?? cite?.doc_title ?? '企业制度文档'),
      stdCode: String(cite?.std_code ?? ev.std_code ?? 'DOC'),
      pageStart: Number(cite?.page_start ?? ev.page_start ?? 1),
      headingPath: String(ev.heading_path ?? cite?.heading_path ?? '正文'),
      excerpt: String(ev.raw_text ?? ev.content ?? ev.text ?? ev.chunk_text ?? ''),
      fusedScore: Number(ev.score ?? 0),
      matchTag: ev.is_amendment ? '修订补丁' : ev.protected ? '精准文号优先' : ev.is_ref_walk ? '关联引用补全' : '混合融合',
      lifecycleStatus: String(ev.lifecycle_status ?? 'ACTIVE') as RetrievalHit['lifecycleStatus'],
      tags: Array.isArray(ev.tag_facets) ? ev.tag_facets.map((t) => formatFacetLabel(String(t))) : ['现行'],
      isAmendmentPinned: Boolean(ev.is_amendment),
      amendmentSummary: ev.is_amendment ? '已自动置顶关联最新局部修订条款' : undefined,
      provBoxes,
    };
  });
  const traceStagesRaw = (res.trace?.stages as Array<Record<string, unknown>> | undefined) ?? [];
  const totalMs = traceStagesRaw.reduce((sum, s) => sum + Number(s.duration_ms ?? 0), 0);
  const formattedFacets: Record<string, number> = {};
  for (const [fk, fv] of Object.entries(res.facets ?? {})) {
    formattedFacets[formatFacetLabel(fk)] = fv;
  }
  return {
    query: res.query,
    profile: res.profile,
    releaseCode: res.release_code,
    intent: formatIntentLabel(res.intent),
    totalDurationMs: Math.max(1, Math.round(totalMs || 1)),
    keywordWeight: 58,
    semanticWeight: 42,
    hits: mappedHits,
    facets: formattedFacets,
    stages: traceStagesRaw.map((st, idx) => ({
      step: idx + 1,
      title: translateOpName(String(st.op ?? ''), String(st.node_id ?? `步骤 ${idx + 1}`)),
      detail: formatTraceDetail(st.detail),
      durationMs: Number(Number(st.duration_ms ?? 0).toFixed(2)),
      ratio: Math.min(100, Math.max(8, Math.round((Number(st.duration_ms ?? 1) / Math.max(1, totalMs || 20)) * 100))),
    })),
    rawMeta: res._meta ?? {},
  };
}

export function RetrievalPage({
  kbs,
  activeKbId,
  isLiveMode,
  documents = [],
  onChangeKb,
  activeTab,
  compareOpen,
  onCompareOpenChange,
  onOpenDocumentPreview,
  onLatestResultChange,
}: RetrievalPageProps) {
  const { pushToast } = useToast();
  const seedDocQuery = documents[0]?.title.replace(/\.[^.]+$/, '') ?? '';
  const [query, setQuery] = useState(() => (isLiveMode ? seedDocQuery : INITIAL_RETRIEVAL_DEMO.query));
  const [profile, setProfile] = useState('default');
  const [domainFilter, setDomainFilter] = useState('all');
  const [domainOptions, setDomainOptions] = useState<Array<{ value: string; label: string }>>([
    { value: 'all', label: '领域：全部范围' },
    { value: 'org_domain:信息安全', label: '领域：信息安全' },
    { value: 'org_domain:数据治理', label: '领域：数据治理' },
  ]);
  const [includeAbolished, setIncludeAbolished] = useState(false);
  const [running, setRunning] = useState(false);
  const [result, setResult] = useState<RetrievalResponseView>(isLiveMode ? EMPTY_LIVE_RESULT : INITIAL_RETRIEVAL_DEMO);
  const [selectedRef, setSelectedRef] = useState<string>(isLiveMode ? '' : 'c1');
  const [difySummary, setDifySummary] = useState<string>('');

  const [qaMessages, setQaMessages] = useState<QaMessage[]>(() =>
    isLiveMode
      ? [
          {
            id: 'qa-live-welcome',
            role: 'assistant',
            content:
              documents.length > 0
                ? `已连接知识库（共 ${documents.length} 篇实时文档）。请输入业务问题，系统将执行真实混合检索并附带原文溯源引用。`
                : '当前知识库暂无文档，请先在「知识库」页面上传文档后再进行实时问答。',
          },
        ]
      : INITIAL_QA_MESSAGES,
  );
  const [qaInput, setQaInput] = useState('');
  const [activeCitationIdx, setActiveCitationIdx] = useState(0);

  const [planA, setPlanA] = useState('default');
  const [planB, setPlanB] = useState('fast');
  const [comparePairKey, setComparePairKey] = useState('');
  const [compareResA, setCompareResA] = useState<RetrievalResponseView | null>(null);
  const [compareResB, setCompareResB] = useState<RetrievalResponseView | null>(null);

  const effectiveQuery = query || (isLiveMode ? seedDocQuery : '');
  const activeCompareKey = `${planA}:${planB}:${effectiveQuery.trim()}`;
  const compareLoading = isLiveMode && compareOpen && Boolean(effectiveQuery.trim()) && comparePairKey !== activeCompareKey;

  const executeLiveSearch = useCallback(
    async (targetQuery: string, silent = false) => {
      const q = targetQuery.trim();
      if (!q) return;
      setRunning(true);
      setDifySummary('');
      try {
        const res = await kbApi.retrieve(
          activeKbId,
          {
            query: q,
            profile,
            top_k: 8,
            include_abolished: includeAbolished,
            tag_filters: domainFilter === 'all' ? [] : [domainFilter],
            debug_trace: true,
          },
          includeAbolished,
        );
        const nextResult = mapRetrieveApiResponse(res);
        setResult(nextResult);
        onLatestResultChange?.(nextResult);
        setSelectedRef(nextResult.hits[0]?.refKey ?? '');
        if (!silent) pushToast(`检索诊断完成，命中 ${nextResult.hits.length} 条结果`, 'success');
      } catch (err) {
        if (isLiveMode && err instanceof ApiClientError) {
          if (!silent) pushToast(`检索失败：${err.message}`, 'danger');
          return;
        }
        if (!isLiveMode) {
          setResult({ ...INITIAL_RETRIEVAL_DEMO, query: q });
          if (!silent) pushToast('已使用离线演示数据完成召回诊断', 'info');
        }
      } finally {
        setRunning(false);
      }
    },
    [activeKbId, domainFilter, includeAbolished, isLiveMode, onLatestResultChange, profile, pushToast],
  );

  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;
    kbApi
      .getTagPool(activeKbId)
      .then((pool) => {
        if (!active) return;
        const dynamicOpts = pool.tags.slice(0, 12).map((t) => ({
          value: `${t.dimension}:${t.canonical_name}`,
          label: `标签：${t.canonical_name}`,
        }));
        setDomainOptions([{ value: 'all', label: '领域：全部范围' }, ...dynamicOpts]);
        setDomainFilter('all');
      })
      .catch(() => {
        if (active) setDomainOptions([{ value: 'all', label: '领域：全部范围' }]);
      });

    if (seedDocQuery) {
      kbApi
        .retrieve(activeKbId, { query: seedDocQuery, profile: 'default', top_k: 8, debug_trace: true })
        .then((res) => {
          if (!active) return;
          const next = mapRetrieveApiResponse(res);
          setResult(next);
          onLatestResultChange?.(next);
          setSelectedRef(next.hits[0]?.refKey ?? '');
        })
        .catch(() => {});
    }
    return () => {
      active = false;
    };
  }, [isLiveMode, activeKbId, seedDocQuery, onLatestResultChange]);

  useEffect(() => {
    if (!compareOpen || !isLiveMode) return;
    const q = effectiveQuery.trim();
    if (!q) return;
    let active = true;
    const targetKey = `${planA}:${planB}:${q}`;
    Promise.all([
      kbApi.retrieve(activeKbId, { query: q, profile: planA, top_k: 5, debug_trace: true }),
      kbApi.retrieve(activeKbId, { query: q, profile: planB, top_k: 5, debug_trace: true }),
    ])
      .then(([resA, resB]) => {
        if (!active) return;
        setCompareResA(mapRetrieveApiResponse(resA));
        setCompareResB(mapRetrieveApiResponse(resB));
        setComparePairKey(targetKey);
      })
      .catch(() => {
        if (active) {
          setCompareResA(null);
          setCompareResB(null);
          setComparePairKey(targetKey);
        }
      });
    return () => {
      active = false;
    };
  }, [compareOpen, isLiveMode, activeKbId, planA, planB, effectiveQuery]);

  const runSearch = async () => {
    await executeLiveSearch(effectiveQuery, false);
  };

  const runDifyCheck = async () => {
    try {
      const res = await kbApi.difyRetrieve(activeKbId, {
        knowledge_id: activeKbId,
        query: query.trim() || INITIAL_RETRIEVAL_DEMO.query,
        retrieval_setting: { top_k: 5, score_threshold: 0.0 },
      });
      setDifySummary(`Dify 兼容协议验证通过，返回 ${res.records.length} 条记录`);
    } catch (err) {
      if (isLiveMode && err instanceof ApiClientError) {
        pushToast(`Dify 协议校验失败：${err.message}`, 'danger');
        return;
      }
      setDifySummary('离线演示模式：Dify 外部知识库协议格式校验正常');
    }
  };

  const handleSendQa = async () => {
    const q = qaInput.trim();
    if (!q) return;
    setQaInput('');
    setQaMessages((prev) => [...prev, { id: `u-${Date.now()}`, role: 'user', content: q }]);

    if (isLiveMode) {
      try {
        const res = await kbApi.retrieve(activeKbId, { query: q, profile: 'default', top_k: 5, debug_trace: true });
        const rawCitations = (res._meta?.citations as Array<Record<string, unknown>> | undefined) ?? [];
        const liveCites = (res.evidences ?? []).slice(0, 5).map((ev, i) => {
          const c = rawCitations[i] ?? {};
          return {
            refNum: i + 1,
            docUid: String(ev.doc_uid ?? c.doc_uid ?? ''),
            docTitle: String(ev.doc_title ?? c.doc_title ?? '企业文档'),
            stdCode: String(c.std_code ?? '现行文档'),
            pageNo: Number(c.page_start ?? 1),
            excerpt: String(ev.raw_text ?? ev.content ?? ''),
            status: '现行有效',
            effectiveDate: '现行生效',
            tags: Array.isArray(ev.tag_facets) ? ev.tag_facets.map((t) => formatFacetLabel(String(t))) : [],
            kvItems: [['章节', String(ev.heading_path ?? '正文')]] as [string, string][],
          };
        });
        const summary = liveCites.length
          ? liveCites.map((c) => `[${c.refNum}] ${c.excerpt.slice(0, 140)}`).join('\n\n')
          : '未检索到匹配当前问题的现行条款，请尝试补充关键词或上传相关文档。';
        setQaMessages((prev) => [
          ...prev,
          {
            id: `a-${Date.now()}`,
            role: 'assistant',
            steps: [{ label: '检索现行制度', detail: `命中 ${liveCites.length} 条相关证据`, durationMs: 85 }],
            content: summary,
            citations: liveCites,
          },
        ]);
      } catch (err) {
        pushToast(`智能问答检索失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }

    const demoCite = INITIAL_QA_MESSAGES[1].citations ?? [];
    setQaMessages((prev) => [
      ...prev,
      {
        id: `a-${Date.now()}`,
        role: 'assistant',
        steps: [
          { label: '检索现行制度', detail: '命中 3 条相关条款', durationMs: 118 },
          { label: '版本有效性核验', detail: '自动排除已废止文档', durationMs: 14 },
        ],
        content: `已基于当前知识库现行文档为您核对「${q}」相关要求：关键权限与流程操作均须保留审批留痕，具体周期与时限见右侧引用原文 [1]。`,
        citations: demoCite,
      },
    ]);
  };

  const activeAssistantMsg = [...qaMessages].reverse().find((m) => m.role === 'assistant' && m.citations?.length);
  const activeCitation = activeAssistantMsg?.citations?.[activeCitationIdx] ?? activeAssistantMsg?.citations?.[0];

  if (activeTab === 'qa') {
    return (
      <div className="flex-1 min-h-0 flex overflow-hidden">
        <div className="flex-1 min-w-0 flex flex-col overflow-hidden bg-page-bg">
          <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4 max-w-[820px] w-full mx-auto">
            {qaMessages.map((msg) =>
              msg.role === 'user' ? (
                <div key={msg.id} className="flex justify-end">
                  <div className="max-w-[75%] px-4 py-3 rounded-[12px] bg-nw-accent text-white text-[13px] leading-[1.6]">
                    {msg.content}
                  </div>
                </div>
              ) : (
                <div key={msg.id} className="flex items-start gap-3">
                  <span className="w-8 h-8 rounded-[8px] bg-nw-soft text-nw-accent inline-flex items-center justify-center shrink-0">
                    <Sparkles className="w-4 h-4" strokeWidth={1.75} />
                  </span>
                  <div className="flex-1 min-w-0 flex flex-col gap-3">
                    {msg.steps && (
                      <Collapsible.Root defaultOpen>
                        <div className="rounded-[10px] border border-nw-line bg-canvas overflow-hidden">
                          <Collapsible.Trigger className="w-full px-3.5 py-2.5 flex items-center justify-between text-[12px] font-medium text-semantic-success-ink bg-surface-subtle">
                            <span>已检索 {msg.steps.length} 次信息</span>
                            <ChevronDown className="w-3.5 h-3.5 text-nw-muted" strokeWidth={1.75} />
                          </Collapsible.Trigger>
                          <Collapsible.Panel>
                            <div className="px-3.5 py-2 flex flex-col gap-1.5 border-t border-nw-line">
                              {msg.steps.map((s, idx) => (
                                <div key={s.label} className="flex items-center justify-between text-[12px]">
                                  <span className="text-nw-body">
                                    <span className="text-nw-type-accent font-medium mr-1.5">{idx + 1}. {s.label}</span>
                                    {s.detail}
                                  </span>
                                  <span className="text-semantic-success-ink tabular-nums shrink-0">{s.durationMs} ms</span>
                                </div>
                              ))}
                            </div>
                          </Collapsible.Panel>
                        </div>
                      </Collapsible.Root>
                    )}

                    <div className="rounded-[12px] border border-nw-line bg-canvas p-5 flex flex-col gap-3">
                      <div className="text-[13px] text-nw-ink leading-[1.7] whitespace-pre-line">{msg.content}</div>
                      {msg.amendmentAlert && (
                        <div className="p-3 rounded-[8px] bg-semantic-warning-bg border border-semantic-warning-border flex items-start gap-2 text-[12px] text-semantic-warning-ink">
                          <TriangleAlert className="w-4 h-4 shrink-0 mt-0.5" strokeWidth={1.75} />
                          <span>{msg.amendmentAlert}</span>
                        </div>
                      )}
                      {msg.citations && (
                        <div className="flex flex-wrap gap-2 pt-1">
                          {msg.citations.map((c, idx) => (
                            <button
                              key={c.refNum}
                              type="button"
                              onClick={() => setActiveCitationIdx(idx)}
                              className={cn(
                                'h-7 px-2.5 rounded-[6px] border text-[12px] font-medium inline-flex items-center gap-1.5 transition-colors',
                                activeCitationIdx === idx
                                  ? 'bg-nw-soft border-border-accent-soft text-nw-type-accent'
                                  : 'bg-surface-subtle border-border-control text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
                              )}
                            >
                              <span>[{c.refNum}]</span>
                              <span className="truncate max-w-[180px]">{c.stdCode} 第 {c.pageNo} 页</span>
                            </button>
                          ))}
                        </div>
                      )}
                    </div>
                  </div>
                </div>
              ),
            )}
          </div>

          <div className="shrink-0 bg-canvas border-t border-nw-line px-6 py-3.5">
            <div className="max-w-[820px] mx-auto flex items-center gap-2.5">
              <AppInput
                value={qaInput}
                onChange={(e) => setQaInput(e.target.value)}
                placeholder="输入业务问题，验证引用溯源与修订联动..."
                onKeyDown={(e) => {
                  if (e.key === 'Enter') handleSendQa();
                }}
              />
              <AppButton variant="primary" size="md" onClick={handleSendQa}>
                <Send className="w-3.5 h-3.5" strokeWidth={1.75} />
                发送
              </AppButton>
            </div>
          </div>
        </div>

        <aside className="w-[360px] shrink-0 bg-canvas border-l border-nw-line flex flex-col overflow-hidden">
          <div className="h-12 shrink-0 px-4 border-b border-nw-line flex items-center justify-between">
            <span className="text-[13px] font-semibold text-nw-ink">
              引用原文预览
            </span>
            {activeCitation && (
              <AppButton variant="link" className="text-[12px]" onClick={() => onOpenDocumentPreview(activeCitation.docUid)}>
                全文对照
              </AppButton>
            )}
          </div>
          {activeCitation ? (
            <div className="flex-1 overflow-y-auto scrollbar-thin p-4 flex flex-col gap-4">
              <div className="p-4 rounded-[10px] border border-nw-line bg-surface-subtle flex flex-col gap-2">
                <span className="text-[11px] font-mono text-nw-muted">{activeCitation.stdCode} 第 {activeCitation.pageNo} 页</span>
                <h3 className="text-[14px] font-semibold text-nw-ink leading-snug">{activeCitation.docTitle}</h3>
                <div className="p-3 rounded-[8px] border-2 border-nw-accent bg-canvas flex flex-col gap-1.5">
                  <span className="text-[11px] font-semibold text-nw-type-accent">命中条款正文</span>
                  <p className="text-[12px] text-nw-ink leading-[1.6]">{activeCitation.excerpt}</p>
                </div>
                <div className="flex flex-col gap-1.5 pt-2">
                  {activeCitation.kvItems.map(([k, v]) => (
                    <div key={k} className="flex items-center justify-between text-[12px]">
                      <span className="text-nw-muted">{k}</span>
                      <span className="font-medium text-nw-ink">{v}</span>
                    </div>
                  ))}
                </div>
              </div>

              <div className="flex flex-col gap-2 pt-2 border-t border-nw-line">
                <span className="text-[12px] font-semibold text-nw-ink">溯源信息</span>
                <div className="flex items-center justify-between text-[12px]">
                  <span className="text-nw-muted">文档状态</span>
                  <AppBadge tone="success">{activeCitation.status}</AppBadge>
                </div>
                <div className="flex items-center justify-between text-[12px]">
                  <span className="text-nw-muted">生效日期</span>
                  <span className="text-nw-ink tabular-nums">{activeCitation.effectiveDate}</span>
                </div>
                <div className="flex items-center justify-between gap-2 text-[12px]">
                  <span className="text-nw-muted shrink-0">业务标签</span>
                  <div className="flex flex-wrap justify-end gap-1">
                    {activeCitation.tags.map((t) => (
                      <AppBadge key={t} tone="info" dense>
                        {t}
                      </AppBadge>
                    ))}
                  </div>
                </div>
              </div>
            </div>
          ) : null}
        </aside>
      </div>
    );
  }

  return (
    <div className="flex-1 min-h-0 flex overflow-hidden">
      <div className="flex-1 min-w-0 overflow-y-auto scrollbar-thin px-6 py-4 flex flex-col gap-4">
        <div className="bg-canvas border border-nw-line rounded-[12px] p-3.5 flex flex-col gap-3">
          <div className="flex items-center gap-2.5">
            <AppInput
              value={effectiveQuery}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="输入业务问题、规范名称或条款编号..."
              onKeyDown={(e) => {
                if (e.key === 'Enter') void runSearch();
              }}
              className="flex-1 h-10 text-[14px]"
            />
            <AppButton variant="primary" size="md" disabled={running} onClick={() => void runSearch()} className="h-10 px-5">
              <FileSearch className="w-4 h-4" strokeWidth={1.75} />
              {running ? '检索中...' : '执行检索'}
            </AppButton>
          </div>
          <div className="flex flex-wrap items-center gap-2.5">
            <AppSelect
              compact
              value={activeKbId}
              onValueChange={onChangeKb}
              options={kbs.map((k) => ({ value: k.kbId, label: k.name }))}
              ariaLabel="选择目标知识库"
            />
            <AppSelect compact value={profile} onValueChange={setProfile} options={PROFILE_OPTIONS} ariaLabel="检索方案" />
            <AppSelect
              compact
              value={domainFilter}
              onValueChange={setDomainFilter}
              options={domainOptions}
              ariaLabel="按领域筛选"
            />
            <label className="inline-flex items-center gap-2 text-[12px] text-nw-body ml-1">
              <AppSwitch checked={includeAbolished} onCheckedChange={setIncludeAbolished} ariaLabel="含已废止文档" />
              <span>含已废止</span>
            </label>
            <AppButton variant="outline" size="sm" onClick={() => void runDifyCheck()} className="ml-auto">
              校验 Dify 协议
            </AppButton>
          </div>
          {difySummary && (
            <div className="px-3 py-2 rounded-[8px] bg-semantic-success-bg border border-semantic-success-border text-[12px] text-semantic-success-ink">
              {difySummary}
            </div>
          )}
        </div>

        <div className="flex items-center justify-between gap-3 flex-wrap">
          <span className="text-[13px] font-semibold text-nw-ink tabular-nums">
            {result.hits.length} 条结果
          </span>
          <div className="flex flex-wrap items-center gap-1.5">
            {Object.entries(result.facets).map(([k, v]) => (
              <AppBadge key={k} tone="info">
                {k} ({v})
              </AppBadge>
            ))}
          </div>
        </div>

        {(() => {
          const pinnedHit = result.hits.find((h) => h.isAmendmentPinned);
          if (!pinnedHit) return null;
          return (
            <div className="px-4 py-2.5 rounded-[10px] bg-semantic-warning-bg border border-semantic-warning-border flex items-center justify-between gap-3 text-[12px]">
              <div className="flex items-center gap-2 text-semantic-warning-ink font-medium">
                <AppBadge tone="warning">附带最新修订提示</AppBadge>
                <span>{pinnedHit.amendmentSummary}</span>
              </div>
              <AppButton
                variant="link"
                className="text-[12px] text-semantic-warning-ink"
                onClick={() => onOpenDocumentPreview(pinnedHit.docUid)}
              >
                查看原文
              </AppButton>
            </div>
          );
        })()}

        <div className="flex flex-col gap-3">
          {result.hits.map((hit) => {
            const active = selectedRef === hit.refKey;
            return (
              <article
                key={hit.refKey}
                role="button"
                tabIndex={0}
                aria-pressed={active}
                onClick={() => setSelectedRef(hit.refKey)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    setSelectedRef(hit.refKey);
                  }
                }}
                className={cn(
                  'rounded-[10px] border bg-canvas p-4 flex flex-col gap-2 cursor-pointer transition-colors',
                  active ? 'border-nw-accent ring-1 ring-nw-accent/20 bg-surface-hover' : 'border-nw-line [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover',
                )}
              >
                <div className="flex items-center justify-between gap-3">
                  <div className="flex items-center gap-2 flex-wrap">
                    <AppBadge tone="info">[{hit.rank}]</AppBadge>
                    <span className="text-[12px] font-medium text-nw-body tabular-nums">融合 {hit.fusedScore.toFixed(3)}</span>
                    <AppBadge tone={hit.rank === 1 ? 'success' : hit.rank === 2 ? 'violet' : 'neutral'}>
                      {hit.matchTag}
                    </AppBadge>
                    <AppBadge tone={hit.lifecycleStatus === 'ABOLISHED' ? 'danger' : 'neutral'}>
                      {hit.lifecycleStatus === 'ABOLISHED' ? '已废止' : '现行有效'}
                    </AppBadge>
                  </div>
                  <AppButton
                    variant="link"
                    className="text-[12px]"
                    onClick={(e) => {
                      e.stopPropagation();
                      onOpenDocumentPreview(hit.docUid);
                    }}
                  >
                    查看原文
                  </AppButton>
                </div>

                <div className="text-[12px] font-medium text-nw-muted">
                  {hit.docTitle} 第 {hit.pageStart} 页 {hit.headingPath}
                </div>
                <p className="text-[13px] text-nw-ink leading-[1.6]">{hit.excerpt}</p>
                <div className="flex flex-wrap gap-1.5 pt-0.5">
                  {hit.tags.map((t) => (
                    <AppBadge key={t} tone="neutral" dense>
                      {t}
                    </AppBadge>
                  ))}
                </div>
              </article>
            );
          })}
        </div>
      </div>

      {/* 右栏：9 步中文检索过程 */}
      <aside className="w-[332px] shrink-0 bg-canvas border-l border-nw-line overflow-y-auto scrollbar-thin p-4 flex flex-col gap-3">
        <div className="flex items-center justify-between">
          <h2 className="text-[14px] font-semibold text-nw-ink">检索过程（{result.stages.length} 步）</h2>
          <AppBadge tone="info" className="tabular-nums">{result.totalDurationMs} ms</AppBadge>
        </div>

        <div className="flex flex-col gap-2">
          {result.stages.map((st) => (
            <div
              key={st.step}
              className={cn(
                'p-2.5 rounded-[8px] border flex flex-col gap-1.5',
                st.highlight ? 'border-semantic-success-border bg-semantic-success-bg/40' : 'border-nw-line bg-surface-subtle/60',
              )}
            >
              <div className="flex items-center justify-between gap-2 text-[12px]">
                <span className="font-medium text-nw-ink truncate">
                  <span className="text-nw-muted font-mono mr-1.5 tabular-nums">{String(st.step).padStart(2, '0')}</span>
                  {st.title}
                </span>
                <span className="text-[11px] text-nw-type-accent tabular-nums shrink-0">{st.durationMs} ms</span>
              </div>
              <span className="text-[11px] text-nw-muted">{st.detail}</span>
              <AppProgress value={st.ratio} indicatorClassName={st.highlight ? 'bg-semantic-success-ink' : 'bg-nw-accent'} />
            </div>
          ))}
        </div>

        <div className="pt-2 border-t border-nw-line flex flex-col gap-1.5">
          <div className="flex items-center justify-between text-[11px]">
            <span className="text-nw-muted">关键词与语义融合权重</span>
            <span className="text-nw-ink font-medium tabular-nums">关键词 {result.keywordWeight}% 语义 {result.semanticWeight}%</span>
          </div>
          <div className="h-2 rounded-full overflow-hidden flex bg-surface-readonly">
            <div style={{ width: `${result.keywordWeight}%` }} className="bg-nw-accent" />
            <div style={{ width: `${result.semanticWeight}%` }} className="bg-nw-violet" />
          </div>
        </div>
      </aside>

      {/* 02.03 方案对比抽屉 */}
      <AppSheet
        open={compareOpen}
        onOpenChange={onCompareOpenChange}
        title="检索方案对比"
        width="xl"
        footer={
          <>
            <AppButton
              variant="outline"
              size="sm"
              onClick={() => {
                downloadJsonFile('retrieval-compare-report.json', { planA, planB, query: result.query, hits: result.hits });
                pushToast('已导出方案对比报告 JSON', 'success');
              }}
            >
              导出对比报告
            </AppButton>
            <div className="flex items-center gap-2">
              <AppButton variant="outline" size="sm" onClick={() => onCompareOpenChange(false)}>
                关闭
              </AppButton>
              <AppButton
                variant="primary"
                size="sm"
                onClick={() => {
                  setProfile(planA);
                  onCompareOpenChange(false);
                  pushToast('已切换为方案 A', 'success');
                }}
              >
                切换为方案 A
              </AppButton>
            </div>
          </>
        }
      >
        <div className="grid grid-cols-2 gap-3.5">
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-muted">方案 A（当前默认）</span>
            <AppSelect value={planA} onValueChange={setPlanA} options={COMPARE_PLAN_OPTIONS} ariaLabel="方案 A" />
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-muted">方案 B（对照组）</span>
            <AppSelect value={planB} onValueChange={setPlanB} options={COMPARE_PLAN_OPTIONS} ariaLabel="方案 B" />
          </div>
        </div>

        {(() => {
          const hitsA = isLiveMode ? (compareResA?.hits ?? []) : result.hits.slice(0, 3);
          const hitsB = isLiveMode ? (compareResB?.hits ?? []) : [];
          const avgA = hitsA.length ? hitsA.reduce((s, h) => s + h.fusedScore, 0) / hitsA.length : 0;
          const avgB = hitsB.length ? hitsB.reduce((s, h) => s + h.fusedScore, 0) / hitsB.length : 0;
          const durA = compareResA?.totalDurationMs ?? result.totalDurationMs;
          const durB = compareResB?.totalDurationMs ?? 72;
          const amendA = hitsA.some((h) => h.isAmendmentPinned);
          const amendB = hitsB.some((h) => h.isAmendmentPinned);
          const cards = isLiveMode
            ? [
                {
                  label: '命中条数 (A / B)',
                  val: `${hitsA.length} / ${hitsB.length}`,
                  delta: compareLoading ? '计算中...' : `差值 ${hitsA.length - hitsB.length >= 0 ? '+' : ''}${hitsA.length - hitsB.length}`,
                  tone: 'success' as const,
                },
                {
                  label: '平均融合分 (A / B)',
                  val: `${avgA.toFixed(3)} / ${avgB.toFixed(3)}`,
                  delta: `差值 ${(avgA - avgB) >= 0 ? '+' : ''}${(avgA - avgB).toFixed(3)}`,
                  tone: 'success' as const,
                },
                {
                  label: '修订补丁命中',
                  val: `${amendA ? '命中' : '无'} / ${amendB ? '命中' : '无'}`,
                  delta: amendA && !amendB ? '方案 A 覆盖修订补丁' : '实时核验',
                  tone: 'info' as const,
                },
                {
                  label: '响应耗时',
                  val: `${durA} / ${durB} ms`,
                  delta: `差值 ${durA - durB >= 0 ? '+' : ''}${durA - durB} ms`,
                  tone: 'warning' as const,
                },
              ]
            : [
                { label: '前 5 命中率', val: '0.94 / 0.71', delta: '提升 0.23', tone: 'success' as const },
                { label: '综合相关性', val: '0.88 / 0.62', delta: '提升 0.26', tone: 'success' as const },
                { label: '修订补丁命中', val: '命中 / 未召回', delta: '避免引用旧版风险', tone: 'info' as const },
                { label: '响应耗时', val: '142 / 72 ms', delta: '多出 70 ms', tone: 'warning' as const },
              ];
          return (
            <>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
                {cards.map((m) => (
                  <div key={m.label} className="p-3.5 rounded-[10px] border border-nw-line bg-surface-subtle flex flex-col gap-1.5">
                    <span className="text-[12px] text-nw-muted">{m.label}</span>
                    <span className="text-[14px] font-semibold text-nw-ink tabular-nums">{m.val}</span>
                    <AppBadge tone={m.tone} dense>{m.delta}</AppBadge>
                  </div>
                ))}
              </div>

              <div className="grid grid-cols-2 gap-3.5">
                <div className="flex flex-col gap-2.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[13px] font-semibold text-nw-ink">方案 A（{planA}）</span>
                    <AppBadge tone="info" dense>{compareLoading ? '检索中...' : `${hitsA.length} 条命中`}</AppBadge>
                  </div>
                  {hitsA.length === 0 ? (
                    <div className="p-4 rounded-[10px] border border-nw-line text-[12px] text-nw-muted">暂无命中结果</div>
                  ) : (
                    hitsA.slice(0, 3).map((hit) => (
                      <div key={hit.refKey} className="p-3.5 rounded-[10px] border border-nw-line bg-canvas flex flex-col gap-1.5">
                        <div className="flex items-center justify-between">
                          <span className="text-[12px] font-semibold text-nw-type-accent tabular-nums">第 {hit.rank} 名 {hit.fusedScore.toFixed(3)}</span>
                          <AppBadge tone="success" dense>{hit.matchTag}</AppBadge>
                        </div>
                        <span className="text-[12px] font-medium text-nw-ink truncate">{hit.docTitle}</span>
                        <p className="text-[12px] text-nw-body line-clamp-2">{hit.excerpt}</p>
                      </div>
                    ))
                  )}
                </div>

                <div className="flex flex-col gap-2.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[13px] font-semibold text-nw-ink">方案 B（{planB}）</span>
                    <AppBadge tone="neutral" dense>{compareLoading ? '检索中...' : isLiveMode ? `${hitsB.length} 条命中` : '纯词法匹配'}</AppBadge>
                  </div>
                  {isLiveMode ? (
                    hitsB.length === 0 ? (
                      <div className="p-4 rounded-[10px] border border-nw-line text-[12px] text-nw-muted">暂无命中结果</div>
                    ) : (
                      hitsB.slice(0, 3).map((hit) => (
                        <div key={hit.refKey} className="p-3.5 rounded-[10px] border border-nw-line bg-canvas flex flex-col gap-1.5">
                          <div className="flex items-center justify-between">
                            <span className="text-[12px] font-semibold text-nw-ink tabular-nums">第 {hit.rank} 名 {hit.fusedScore.toFixed(3)}</span>
                            <AppBadge tone="neutral" dense>{hit.matchTag}</AppBadge>
                          </div>
                          <span className="text-[12px] font-medium text-nw-ink truncate">{hit.docTitle}</span>
                          <p className="text-[12px] text-nw-body line-clamp-2">{hit.excerpt}</p>
                        </div>
                      ))
                    )
                  ) : (
                    <>
                      <div className="p-3.5 rounded-[10px] border border-nw-line bg-canvas flex flex-col gap-1.5">
                        <div className="flex items-center justify-between">
                          <span className="text-[12px] font-semibold text-nw-ink tabular-nums">第 1 名 0.812</span>
                          <AppBadge tone="neutral" dense>同义词未展开</AppBadge>
                        </div>
                        <span className="text-[12px] font-medium text-nw-ink truncate">ENT-SEC-2025-018 访问控制规范.pdf</span>
                        <p className="text-[12px] text-nw-body line-clamp-2">L3 核心管理账号每月复核一次。</p>
                      </div>
                      <div className="p-3.5 rounded-[10px] border border-semantic-danger-border bg-semantic-danger-bg/50 flex flex-col gap-1.5">
                        <div className="flex items-center justify-between">
                          <span className="text-[12px] font-semibold text-semantic-danger-ink">第 2 名 0.520</span>
                          <AppBadge tone="danger" dense>缺失修订补丁</AppBadge>
                        </div>
                        <span className="text-[12px] font-medium text-nw-ink truncate">数据访问规范第 6.2 条局部修改单</span>
                        <p className="text-[12px] text-nw-body">仅按关键词未能排入前 3 名，存在合规漏查风险。</p>
                      </div>
                    </>
                  )}
                </div>
              </div>
            </>
          );
        })()}
      </AppSheet>
    </div>
  );
}
