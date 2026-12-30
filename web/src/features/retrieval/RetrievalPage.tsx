import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  FileSearch,
  X,
} from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppSheet } from '@/components/ui/overlays';
import { AppInput, AppProgress, AppSelect, AppSwitch } from '@/components/ui/controls';
import { getDimensionMeta, INITIAL_RETRIEVAL_DEMO } from '@/data/demo-data';
import {
  downloadJsonFile,
  extractErrorTraceId,
  fetchLexiconTaxonomy,
  formatApiError,
  formatChunkDisplayTags,
  formatChunkDisplayText,
  formatFacetLabel,
  formatIntentLabel,
  formatRelativeHeadingPath,
  formatTraceDetail,
  isNoisyAutoFacet,
  kbApi,
  translateOpName,
} from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import { cn } from '@/lib/utils';
import type {
  DocumentRecord,
  KnowledgeBaseSummary,
  LexiconTaxonomyDimension,
  RetrievalHit,
  RetrievalResponseView,
} from '@/types/console';

const DEMO_TAXONOMY_DIMENSIONS: LexiconTaxonomyDimension[] = [
  {
    dimension: 'org_domain',
    total_values: 2,
    overflow_value_count: 0,
    values: [
      { value: '信息安全', facet: 'org_domain:信息安全', doc_count: 34 },
      { value: '数据治理', facet: 'org_domain:数据治理', doc_count: 18 },
    ],
  },
  {
    dimension: 'doc_type',
    total_values: 2,
    overflow_value_count: 0,
    values: [
      { value: '管理规范', facet: 'doc_type:管理规范', doc_count: 22 },
      { value: '局部修改单', facet: 'doc_type:局部修改单', doc_count: 15 },
    ],
  },
];

const PROFILE_OPTIONS = [
  { value: 'default', label: '方案：混合检索默认' },
  { value: 'fast', label: '方案：关键词快速匹配' },
];

const COMPARE_PLAN_OPTIONS = [
  { value: 'default', label: '混合检索策略（默认）' },
  { value: 'fast', label: '关键词快速检索' },
];

export interface RetrievalPageProps {
  kbs: KnowledgeBaseSummary[];
  activeKbId: string;
  isLiveMode: boolean;
  documents?: DocumentRecord[];
  onChangeKb: (kbId: string) => void;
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
    const docTitle = String(ev.doc_title ?? cite?.doc_title ?? '企业制度文档');
    const rawHeadingPath = String(ev.heading_path ?? cite?.heading_path ?? '');
    const rawExcerpt = String(ev.raw_text ?? ev.content ?? ev.text ?? ev.chunk_text ?? '');
    return {
      rank: Number(ev.rank ?? idx + 1),
      refKey,
      docUid: String(ev.doc_uid ?? cite?.doc_uid ?? `doc-${idx}`),
      docTitle,
      stdCode: String(cite?.std_code ?? ev.std_code ?? 'DOC'),
      pageStart: Number(cite?.page_start ?? ev.page_start ?? 1),
      headingPath: formatRelativeHeadingPath(rawHeadingPath, docTitle),
      excerpt: formatChunkDisplayText(rawExcerpt, rawHeadingPath, docTitle),
      fusedScore: Number(ev.score ?? 0),
      matchTag: ev.is_amendment ? '修订补丁' : ev.protected ? '精准文号优先' : ev.is_ref_walk ? '关联引用补全' : '混合融合',
      lifecycleStatus: String(ev.lifecycle_status ?? 'ACTIVE') as RetrievalHit['lifecycleStatus'],
      tags: Array.isArray(ev.tag_facets)
        ? formatChunkDisplayTags(ev.tag_facets.map(String), 4)
        : ['现行'],
      isAmendmentPinned: Boolean(ev.is_amendment),
      amendmentSummary: ev.is_amendment ? '已自动置顶关联最新局部修订条款' : undefined,
      provBoxes,
    };
  });
  const traceStagesRaw = (res.trace?.stages as Array<Record<string, unknown>> | undefined) ?? [];
  const totalMs = traceStagesRaw.reduce((sum, s) => sum + Number(s.duration_ms ?? 0), 0);
  const formattedFacets: Record<string, number> = {};
  let facetCount = 0;
  for (const [fk, fv] of Object.entries(res.facets ?? {})) {
    if (isNoisyAutoFacet(fk)) continue;
    const label = formatFacetLabel(fk);
    if (!label) continue;
    formattedFacets[label] = (formattedFacets[label] ?? 0) + fv;
    facetCount += 1;
    if (facetCount >= 8) break;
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
  compareOpen,
  onCompareOpenChange,
  onOpenDocumentPreview,
  onLatestResultChange,
}: RetrievalPageProps) {
  const { pushToast } = useToast();
  const seedDocQuery = documents[0]?.title.replace(/\.[^.]+$/, '') ?? '';
  const [query, setQuery] = useState(() => (isLiveMode ? seedDocQuery : INITIAL_RETRIEVAL_DEMO.query));
  const [profile, setProfile] = useState('default');
  const filterScopeKey = `${isLiveMode ? 'live' : 'demo'}:${activeKbId}`;
  const [selectedTagState, setSelectedTagState] = useState<{ scopeKey: string; facets: string[] }>({
    scopeKey: filterScopeKey,
    facets: [],
  });
  const [liveTaxonomy, setLiveTaxonomy] = useState<{
    kbId: string;
    dimensions: LexiconTaxonomyDimension[];
    overflowDimCount: number;
  } | null>(null);
  const [includeAbolished, setIncludeAbolished] = useState(false);

  const taxonomyDimensions = isLiveMode
    ? liveTaxonomy?.kbId === activeKbId
      ? liveTaxonomy.dimensions
      : []
    : DEMO_TAXONOMY_DIMENSIONS;
  const taxonomyOverflowDimCount =
    isLiveMode && liveTaxonomy?.kbId === activeKbId ? liveTaxonomy.overflowDimCount : 0;
  const selectedTagFilters = useMemo(
    () => (selectedTagState.scopeKey === filterScopeKey ? selectedTagState.facets : []),
    [selectedTagState, filterScopeKey],
  );
  const [running, setRunning] = useState(false);
  const [searchError, setSearchError] = useState<{ message: string; traceId?: string } | null>(null);
  const [hasSearched, setHasSearched] = useState(false);
  const [result, setResult] = useState<RetrievalResponseView>(isLiveMode ? EMPTY_LIVE_RESULT : INITIAL_RETRIEVAL_DEMO);
  const [selectedRef, setSelectedRef] = useState<string>(isLiveMode ? '' : 'c1');
  const [difySummary, setDifySummary] = useState<string>('');

  const [planA, setPlanA] = useState('default');
  const [planB, setPlanB] = useState('fast');
  const [comparePairKey, setComparePairKey] = useState('');
  const [compareResA, setCompareResA] = useState<RetrievalResponseView | null>(null);
  const [compareResB, setCompareResB] = useState<RetrievalResponseView | null>(null);

  const userEditedQueryRef = useRef(false);
  const queryInputBoxRef = useRef<HTMLDivElement>(null);

  const compareFilterKey = selectedTagFilters.join(',');
  const activeCompareKey = `${planA}:${planB}:${query.trim()}:${compareFilterKey}`;
  const compareLoading = isLiveMode && compareOpen && Boolean(query.trim()) && comparePairKey !== activeCompareKey;

  const toggleTagFilter = useCallback(
    (facet: string) => {
      setSelectedTagState((prev) => {
        const current = prev.scopeKey === filterScopeKey ? prev.facets : [];
        const next = current.includes(facet) ? current.filter((item) => item !== facet) : [...current, facet];
        return { scopeKey: filterScopeKey, facets: next };
      });
    },
    [filterScopeKey],
  );

  const clearTagFilters = useCallback(() => {
    setSelectedTagState({ scopeKey: filterScopeKey, facets: [] });
  }, [filterScopeKey]);

  const executeLiveSearch = useCallback(
    async (targetQuery: string, silent = false) => {
      const q = targetQuery.trim();
      if (!q) return;
      setRunning(true);
      setSearchError(null);
      setDifySummary('');
      try {
        const res = await kbApi.retrieve(
          activeKbId,
          {
            query: q,
            profile,
            top_k: 8,
            include_abolished: includeAbolished,
            tag_filters: selectedTagFilters,
            debug_trace: true,
          },
          includeAbolished,
        );
        const nextResult = mapRetrieveApiResponse(res);
        setResult(nextResult);
        setHasSearched(true);
        onLatestResultChange?.(nextResult);
        setSelectedRef(nextResult.hits[0]?.refKey ?? '');
        if (!silent) pushToast(`检索诊断完成，命中 ${nextResult.hits.length} 条结果`, 'success');
      } catch (err) {
        if (isLiveMode) {
          const traceId = extractErrorTraceId(err);
          const msg = formatApiError(err, '检索服务不可用');
          setSearchError({ message: msg, traceId });
          setResult({ ...EMPTY_LIVE_RESULT, query: q });
          setHasSearched(true);
          if (!silent) pushToast(`检索失败：${msg}`, 'danger');
          return;
        }
        setResult({ ...INITIAL_RETRIEVAL_DEMO, query: q });
        setHasSearched(true);
        if (!silent) pushToast('已使用离线演示数据完成召回诊断', 'info');
      } finally {
        setRunning(false);
      }
    },
    [activeKbId, includeAbolished, isLiveMode, onLatestResultChange, profile, pushToast, selectedTagFilters],
  );

  useEffect(() => {
    userEditedQueryRef.current = false;
  }, [activeKbId]);

  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;
    fetchLexiconTaxonomy(activeKbId)
      .then((tax) => {
        if (!active) return;
        const dims = Array.isArray(tax?.dimensions)
          ? tax.dimensions
              .map((dim) => ({
                ...dim,
                values: (Array.isArray(dim.values) ? dim.values : []).filter(
                  (v) => v && v.value && !isNoisyAutoFacet(v.facet || `${dim.dimension}:${v.value}`),
                ),
              }))
              .filter((dim) => dim.dimension && dim.values.length > 0)
          : [];
        setLiveTaxonomy({
          kbId: activeKbId,
          dimensions: dims,
          overflowDimCount: Number(tax?.overflow_dimension_count ?? 0),
        });
      })
      .catch(() => {
        if (active) {
          setLiveTaxonomy({
            kbId: activeKbId,
            dimensions: [],
            overflowDimCount: 0,
          });
        }
      });

    if (seedDocQuery && !userEditedQueryRef.current) {
      setQuery((prev) => (prev === '' && !userEditedQueryRef.current ? seedDocQuery : prev));
    }
    return () => {
      active = false;
    };
  }, [isLiveMode, activeKbId, seedDocQuery]);

  useEffect(() => {
    if (!compareOpen || !isLiveMode) return;
    const q = query.trim();
    if (!q) return;
    const targetKey = `${planA}:${planB}:${q}:${compareFilterKey}`;
    if (comparePairKey === targetKey) return;
    let active = true;
    const reqA = kbApi.retrieve(activeKbId, {
      query: q,
      profile: planA,
      top_k: 5,
      tag_filters: selectedTagFilters,
      debug_trace: true,
    });
    const pairPromise =
      planA === planB
        ? reqA.then((res) => [res, res] as const)
        : Promise.all([
            reqA,
            kbApi.retrieve(activeKbId, {
              query: q,
              profile: planB,
              top_k: 5,
              tag_filters: selectedTagFilters,
              debug_trace: true,
            }),
          ]);
    pairPromise
      .then(([resA, resB]) => {
        if (!active) return;
        const mappedA = mapRetrieveApiResponse(resA);
        const mappedB = planA === planB ? mappedA : mapRetrieveApiResponse(resB);
        setCompareResA(mappedA);
        setCompareResB(mappedB);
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
  }, [compareOpen, isLiveMode, activeKbId, planA, planB, query, selectedTagFilters, compareFilterKey, comparePairKey]);

  const runSearch = async () => {
    if (!query.trim()) {
      pushToast('请输入检索问题或关键词', 'warning');
      return;
    }
    await executeLiveSearch(query, false);
  };

  const runDifyCheck = async () => {
    if (!isLiveMode) {
      setDifySummary('离线演示模式：Dify 外部知识库协议格式校验正常');
      return;
    }
    try {
      const res = await kbApi.difyRetrieve(activeKbId, {
        knowledge_id: activeKbId,
        query: query.trim() || INITIAL_RETRIEVAL_DEMO.query,
        retrieval_setting: { top_k: 5, score_threshold: 0.0 },
      });
      setDifySummary(`Dify 兼容协议验证通过，返回 ${res.records.length} 条记录`);
    } catch (err) {
      pushToast(`Dify 协议校验失败：${formatApiError(err)}`, 'danger');
    }
  };

  return (
    <div className="flex-1 min-h-0 flex flex-col lg:flex-row overflow-y-auto lg:overflow-hidden">
      <div className="flex-1 min-w-0 lg:overflow-y-auto scrollbar-thin px-3.5 py-3.5 sm:px-6 sm:py-4 flex flex-col gap-4">
        <div className="bg-canvas border border-nw-line rounded-[12px] p-3 sm:p-3.5 flex flex-col gap-3">
          <div className="flex items-center gap-2 sm:gap-2.5">
            <div ref={queryInputBoxRef} className="relative flex-1 min-w-0 flex items-center">
              <AppInput
                value={query}
                onChange={(e) => {
                  userEditedQueryRef.current = true;
                  setQuery(e.target.value);
                }}
                placeholder="输入业务问题、规范名称或条款编号..."
                onKeyDown={(e) => {
                  if (e.key === 'Enter') void runSearch();
                }}
                className={cn('w-full h-10 text-[14px]', query && 'pr-9')}
              />
              {query && (
                <button
                  type="button"
                  aria-label="清空检索词"
                  onClick={() => {
                    userEditedQueryRef.current = true;
                    setQuery('');
                    queryInputBoxRef.current?.querySelector('input')?.focus();
                  }}
                  className="absolute right-2.5 h-6 w-6 rounded-[6px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink"
                >
                  <X className="w-3.5 h-3.5" strokeWidth={1.75} />
                </button>
              )}
            </div>
            <AppButton variant="primary" size="md" disabled={running} onClick={() => void runSearch()} className="h-10 px-3.5 sm:px-5 shrink-0">
              <FileSearch className="w-4 h-4" strokeWidth={1.75} />
              {running ? '检索中...' : '执行检索'}
            </AppButton>
          </div>
          <div className="flex flex-wrap items-center gap-2 sm:gap-2.5">
            <AppSelect
              compact
              value={activeKbId}
              onValueChange={onChangeKb}
              options={kbs.map((k) => ({ value: k.kbId, label: k.name }))}
              ariaLabel="选择目标知识库"
            />
            <AppSelect compact value={profile} onValueChange={setProfile} options={PROFILE_OPTIONS} ariaLabel="检索方案" />
            <label className="inline-flex items-center gap-2 text-[12px] text-nw-body ml-1">
              <AppSwitch checked={includeAbolished} onCheckedChange={setIncludeAbolished} ariaLabel="含已废止文档" />
              <span>含已废止</span>
            </label>
            <AppButton variant="outline" size="sm" onClick={() => void runDifyCheck()} className="sm:ml-auto">
              校验 Dify 协议
            </AppButton>
          </div>
          <div
            aria-label="多维布尔标签筛选"
            className="pt-2.5 border-t border-nw-line flex flex-col gap-2"
          >
            <div className="flex items-center justify-between gap-2 flex-wrap">
              <div className="flex items-center gap-2 flex-wrap">
                <span className="text-[12px] font-medium text-nw-ink">标签分面筛选</span>
                <span className="text-[11px] text-nw-muted">同维度多选为 OR，跨维度为 AND</span>
                {!isLiveMode && <AppBadge tone="neutral" dense>演示标签</AppBadge>}
                {selectedTagFilters.length > 0 && (
                  <AppBadge tone="info" dense>已选 {selectedTagFilters.length} 项</AppBadge>
                )}
              </div>
              {selectedTagFilters.length > 0 && (
                <button
                  type="button"
                  onClick={clearTagFilters}
                  className="text-[12px] text-nw-type-accent [@media(hover:hover)_and_(pointer:fine)]:hover:underline"
                >
                  清空标签筛选
                </button>
              )}
            </div>
            {taxonomyDimensions.length === 0 ? (
              <span className="text-[12px] text-nw-muted">
                当前知识库暂无可用分类标签，默认在全库生效文档范围内检索。
              </span>
            ) : (
              <div className="flex flex-col gap-1.5">
                {taxonomyDimensions.map((dim) => {
                  const meta = getDimensionMeta(dim.dimension);
                  return (
                    <div key={dim.dimension} className="flex items-center gap-1.5 flex-wrap">
                      <span className="text-[11px] font-medium text-nw-muted min-w-[64px] shrink-0">
                        {meta.label}
                      </span>
                      {dim.values.map((item) => {
                        const facet = item.facet || `${dim.dimension}:${item.value}`;
                        const active = selectedTagFilters.includes(facet);
                        return (
                          <button
                            key={facet}
                            type="button"
                            aria-pressed={active}
                            onClick={() => toggleTagFilter(facet)}
                            className={cn(
                              'h-7 px-2.5 rounded-full text-[12px] border transition-colors inline-flex items-center gap-1',
                              active
                                ? 'border-nw-accent bg-nw-soft text-nw-type-accent font-medium'
                                : 'border-nw-line bg-surface-subtle text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover',
                            )}
                          >
                            <span>{item.value}</span>
                            <span className="text-[11px] opacity-75 tabular-nums">({item.doc_count})</span>
                          </button>
                        );
                      })}
                      {dim.overflow_value_count > 0 && (
                        <span className="text-[11px] text-nw-muted">+{dim.overflow_value_count}</span>
                      )}
                    </div>
                  );
                })}
                {taxonomyOverflowDimCount > 0 && (
                  <span className="text-[11px] text-nw-muted">
                    另有 {taxonomyOverflowDimCount} 个低频分类维度未展开
                  </span>
                )}
              </div>
            )}
          </div>
          {difySummary && (
            <div className="px-3 py-2 rounded-[8px] bg-semantic-success-bg border border-semantic-success-border text-[12px] text-semantic-success-ink">
              {difySummary}
            </div>
          )}
        </div>

        {searchError && (
          <div
            role="alert"
            className="px-4 py-3 rounded-[10px] bg-semantic-danger-bg border border-semantic-danger-border text-semantic-danger-ink text-[12px] flex items-center justify-between gap-3 flex-wrap"
          >
            <div className="flex items-center gap-2 flex-wrap">
              <AppBadge tone="danger">检索依赖异常</AppBadge>
              <span>{searchError.message}</span>
              {searchError.traceId && (
                <span className="font-mono text-[11px] opacity-90">trace_id: {searchError.traceId}</span>
              )}
            </div>
            <AppButton variant="outline" size="sm" onClick={() => void executeLiveSearch(query)}>
              重试检索
            </AppButton>
          </div>
        )}

        {!searchError && Boolean(result.rawMeta?.degraded) && (
          <div
            role="status"
            className="px-4 py-2.5 rounded-[10px] bg-semantic-warning-bg border border-semantic-warning-border text-semantic-warning-ink text-[12px] flex items-center gap-2 flex-wrap"
          >
            <AppBadge tone="warning">降级返回 (DEGRADED)</AppBadge>
            <span>
              部分检索增强能力不可用，已返回可用降级结果
              {Array.isArray(result.rawMeta?.degradation_reasons) && result.rawMeta.degradation_reasons.length > 0
                ? `：${result.rawMeta.degradation_reasons.map(String).join('；')}`
                : ''}
            </span>
          </div>
        )}

        {!searchError && hasSearched && result.hits.length === 0 && (
          <div className="px-4 py-3 rounded-[10px] bg-surface-subtle border border-nw-line text-[12px] text-nw-muted">
            当前授权知识库中无匹配证据（真实空结果，未混入示例数据）。
          </div>
        )}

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
                  {hit.docTitle} · 第 {hit.pageStart} 页{hit.headingPath ? ` · ${hit.headingPath}` : ''}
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
      <aside className="w-full lg:w-[332px] shrink-0 bg-canvas border-t lg:border-t-0 lg:border-l border-nw-line lg:overflow-y-auto scrollbar-thin p-4 flex flex-col gap-3">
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
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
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

              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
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
