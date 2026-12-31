import { FileSearch, X } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { toast } from 'sonner';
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
} from '@/api/client';
import { CopyActionButton } from '@/components/CopyActionButton';
import { EmptyState } from '@/components/EmptyState';
import { StatusBadge } from '@/components/StatusBadge';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Progress } from '@/components/ui/progress';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import { getDimensionMeta, INITIAL_RETRIEVAL_DEMO } from '@/data/demo-data';
import { getLifecycleStatusDisplay } from '@/lib/status-labels';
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
  keywordWeight: 0,
  semanticWeight: 0,
  hits: [],
  facets: {},
  stages: [],
  rawMeta: {},
};

function getComparePlanLabel(plan: string): string {
  return COMPARE_PLAN_OPTIONS.find((opt) => opt.value === plan)?.label ?? plan;
}

function getMatchTagTone(matchTag: string): 'success' | 'info' | 'violet' | 'warning' | 'neutral' {
  if (matchTag === '精准文号优先') return 'success';
  if (matchTag === '修订补丁') return 'warning';
  if (matchTag === '关联引用补全') return 'violet';
  if (matchTag === '混合融合') return 'info';
  return 'neutral';
}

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
  const mappedHits: RetrievalHit[] = (Array.isArray(res.evidences) ? res.evidences : []).map(
    (ev, idx) => {
      const refKey = String(ev.ref_id ?? ev.ref ?? `c${idx + 1}`);
      const cite = citeByRef.get(refKey);
      const rawBoxes = Array.isArray(cite?.prov_boxes) ? cite.prov_boxes : [];
      const provBoxes = rawBoxes
        .filter((b): b is Record<string, unknown> => Boolean(b && typeof b === 'object'))
        .map((b) => ({
          bbox: (Array.isArray(b.bbox) && b.bbox.length === 4 ? b.bbox : [0, 0, 1000, 1000]) as [
            number,
            number,
            number,
            number,
          ],
          pageNo: Number(b.page_no ?? cite?.page_start ?? 1),
          layer: 'BODY' as const,
          precision:
            (b.precision as 'PrecExactElement' | 'PrecRegionBand' | 'PrecPageAnchor') ??
            'PrecPageAnchor',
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
        matchTag: ev.is_amendment
          ? '修订补丁'
          : ev.protected
            ? '精准文号优先'
            : ev.is_ref_walk
              ? '关联引用补全'
              : '混合融合',
        lifecycleStatus: String(ev.lifecycle_status ?? 'ACTIVE') as RetrievalHit['lifecycleStatus'],
        tags: Array.isArray(ev.tag_facets)
          ? formatChunkDisplayTags(ev.tag_facets.map(String), 4)
          : ['现行'],
        isAmendmentPinned: Boolean(ev.is_amendment),
        amendmentSummary: ev.is_amendment ? '已自动置顶关联最新局部修订条款' : undefined,
        provBoxes,
      };
    },
  );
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
  const rawWeights = (res._meta?.fusion_weights ?? res._meta?.weights) as
    Record<string, unknown> | undefined;
  const kwRaw = Number(rawWeights?.keyword ?? rawWeights?.lexical ?? 0);
  const semRaw = Number(rawWeights?.semantic ?? rawWeights?.dense ?? 0);
  const weightSum = kwRaw + semRaw;
  const keywordWeight = weightSum > 0 ? Math.round((kwRaw / weightSum) * 100) : 0;
  const semanticWeight = weightSum > 0 ? Math.max(0, 100 - keywordWeight) : 0;
  return {
    query: res.query,
    profile: res.profile,
    releaseCode: res.release_code,
    intent: formatIntentLabel(res.intent),
    totalDurationMs: Math.max(1, Math.round(totalMs || 1)),
    keywordWeight,
    semanticWeight,
    hits: mappedHits,
    facets: formattedFacets,
    stages: traceStagesRaw.map((st, idx) => ({
      step: idx + 1,
      title: translateOpName(String(st.op ?? ''), String(st.node_id ?? `步骤 ${idx + 1}`)),
      detail: formatTraceDetail(st.detail),
      durationMs: Number(Number(st.duration_ms ?? 0).toFixed(2)),
      ratio: Math.min(
        100,
        Math.max(8, Math.round((Number(st.duration_ms ?? 1) / Math.max(1, totalMs || 20)) * 100)),
      ),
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
  const seedDocQuery = documents[0]?.title.replace(/\.[^.]+$/, '') ?? '';
  const [query, setQuery] = useState(() =>
    isLiveMode ? seedDocQuery : INITIAL_RETRIEVAL_DEMO.query,
  );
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
  const [searchError, setSearchError] = useState<{ message: string; traceId?: string } | null>(
    null,
  );
  const [hasSearched, setHasSearched] = useState(false);
  const [result, setResult] = useState<RetrievalResponseView>(
    isLiveMode ? EMPTY_LIVE_RESULT : INITIAL_RETRIEVAL_DEMO,
  );
  const [selectedRef, setSelectedRef] = useState<string>(isLiveMode ? '' : 'c1');
  const [difySummary, setDifySummary] = useState<string>('');

  const [planA, setPlanA] = useState('default');
  const [planB, setPlanB] = useState('fast');
  const [comparePairKey, setComparePairKey] = useState('');
  const [compareResA, setCompareResA] = useState<RetrievalResponseView | null>(null);
  const [compareResB, setCompareResB] = useState<RetrievalResponseView | null>(null);
  const [compareError, setCompareError] = useState<string | null>(null);

  const userEditedQueryRef = useRef(false);
  const queryInputBoxRef = useRef<HTMLDivElement>(null);

  const compareFilterKey = selectedTagFilters.join(',');
  const activeCompareKey = `${planA}:${planB}:${query.trim()}:${compareFilterKey}:${includeAbolished}`;
  const compareLoading =
    isLiveMode && compareOpen && Boolean(query.trim()) && comparePairKey !== activeCompareKey;

  const toggleTagFilter = useCallback(
    (facet: string) => {
      setSelectedTagState((prev) => {
        const current = prev.scopeKey === filterScopeKey ? prev.facets : [];
        const next = current.includes(facet)
          ? current.filter((item) => item !== facet)
          : [...current, facet];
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
        if (!silent) toast.success(`检索诊断完成，命中 ${nextResult.hits.length} 条结果`);
      } catch (err) {
        if (isLiveMode) {
          const traceId = extractErrorTraceId(err);
          const msg = formatApiError(err, '检索服务不可用');
          setSearchError({ message: msg, traceId });
          setResult({ ...EMPTY_LIVE_RESULT, query: q });
          setHasSearched(true);
          if (!silent) toast.error(`检索失败：${msg}`);
          return;
        }
        setResult({ ...INITIAL_RETRIEVAL_DEMO, query: q });
        setHasSearched(true);
        if (!silent) toast.info('已使用离线演示数据完成召回诊断');
      } finally {
        setRunning(false);
      }
    },
    [activeKbId, includeAbolished, isLiveMode, onLatestResultChange, profile, selectedTagFilters],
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
                  (v) =>
                    v && v.value && !isNoisyAutoFacet(v.facet || `${dim.dimension}:${v.value}`),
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
    const targetKey = `${planA}:${planB}:${q}:${compareFilterKey}:${includeAbolished}`;
    if (comparePairKey === targetKey) return;
    let active = true;
    const reqA = kbApi.retrieve(
      activeKbId,
      {
        query: q,
        profile: planA,
        top_k: 5,
        include_abolished: includeAbolished,
        tag_filters: selectedTagFilters,
        debug_trace: true,
      },
      includeAbolished,
    );
    const pairPromise =
      planA === planB
        ? reqA.then((res) => [res, res] as const)
        : Promise.all([
            reqA,
            kbApi.retrieve(
              activeKbId,
              {
                query: q,
                profile: planB,
                top_k: 5,
                include_abolished: includeAbolished,
                tag_filters: selectedTagFilters,
                debug_trace: true,
              },
              includeAbolished,
            ),
          ]);
    pairPromise
      .then(([resA, resB]) => {
        if (!active) return;
        const mappedA = mapRetrieveApiResponse(resA);
        const mappedB = planA === planB ? mappedA : mapRetrieveApiResponse(resB);
        setCompareResA(mappedA);
        setCompareResB(mappedB);
        setCompareError(null);
        setComparePairKey(targetKey);
      })
      .catch((err) => {
        if (active) {
          setCompareResA(null);
          setCompareResB(null);
          setCompareError(formatApiError(err, '对比检索请求失败'));
          setComparePairKey(targetKey);
        }
      });
    return () => {
      active = false;
    };
  }, [
    compareOpen,
    isLiveMode,
    activeKbId,
    planA,
    planB,
    query,
    includeAbolished,
    selectedTagFilters,
    compareFilterKey,
    comparePairKey,
  ]);

  const runSearch = async () => {
    if (!query.trim()) {
      toast.warning('请输入检索问题或关键词');
      return;
    }
    await executeLiveSearch(query, false);
  };

  const runDifyCheck = async () => {
    if (!isLiveMode) {
      setDifySummary('离线演示模式：Dify 外部知识库接口格式校验正常');
      return;
    }
    if (!query.trim()) {
      toast.warning('请先输入检索问题或关键词再校验 Dify 接口');
      return;
    }
    try {
      const res = await kbApi.difyRetrieve(activeKbId, {
        knowledge_id: activeKbId,
        query: query.trim(),
        retrieval_setting: { top_k: 5, score_threshold: 0.0 },
      });
      setDifySummary(`Dify 接口校验通过，返回 ${res.records.length} 条记录`);
    } catch (err) {
      toast.error(`Dify 接口校验失败：${formatApiError(err)}`);
    }
  };

  const isStaleQuery = hasSearched && Boolean(result.query) && query.trim() !== result.query.trim();
  const pinnedHit = result.hits.find((h) => h.isAmendmentPinned);

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-y-auto overscroll-contain lg:flex-row lg:overflow-hidden">
      <div className="flex min-w-0 flex-1 flex-col gap-4 px-3.5 py-3.5 sm:px-6 sm:py-4 lg:overflow-y-auto lg:overscroll-contain">
        <search className="flex flex-col gap-3 rounded-xl border border-border bg-card p-3 sm:p-3.5">
          <form
            className="flex items-center gap-2 sm:gap-2.5"
            onSubmit={(e) => {
              e.preventDefault();
              void runSearch();
            }}
          >
            <div ref={queryInputBoxRef} className="relative flex min-w-0 flex-1 items-center">
              <Input
                value={query}
                aria-label="检索问题或关键词"
                onChange={(e) => {
                  userEditedQueryRef.current = true;
                  setQuery(e.target.value);
                }}
                placeholder="输入业务问题、规范名称或条款编号..."
                onKeyDown={(e) => {
                  if (e.key === 'Enter') {
                    e.preventDefault();
                    if (e.nativeEvent.isComposing || e.keyCode === 229) return;
                    void runSearch();
                  }
                }}
                className={cn('h-10 w-full text-sm', query && 'pr-9')}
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
                  className="absolute right-2.5 inline-flex size-6 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
                >
                  <X className="size-3.5" />
                </button>
              )}
            </div>
            <Button type="submit" loading={running} className="h-10 shrink-0 px-3.5 sm:px-5">
              {!running && <FileSearch className="size-4" />}
              {running ? '检索中...' : '执行检索'}
            </Button>
          </form>

          <div className="flex flex-wrap items-center gap-2 sm:gap-2.5">
            <Select
              value={activeKbId}
              items={kbs.map((k) => ({ value: k.kbId, label: k.name }))}
              onValueChange={(next) => {
                if (typeof next === 'string') onChangeKb(next);
              }}
            >
              <SelectTrigger size="sm" aria-label="选择目标知识库" className="min-w-36">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {kbs.map((k) => (
                  <SelectItem key={k.kbId} value={k.kbId}>
                    {k.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Select
              value={profile}
              items={PROFILE_OPTIONS}
              onValueChange={(next) => {
                if (typeof next === 'string') setProfile(next);
              }}
            >
              <SelectTrigger size="sm" aria-label="检索方案">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {PROFILE_OPTIONS.map((opt) => (
                  <SelectItem key={opt.value} value={opt.value}>
                    {opt.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <label className="ml-1 inline-flex items-center gap-2 text-xs text-muted-foreground">
              <Switch
                checked={includeAbolished}
                onCheckedChange={setIncludeAbolished}
                aria-label="含已废止文档"
              />
              <span>含已废止</span>
            </label>
            <Button
              variant="outline"
              size="sm"
              onClick={() => void runDifyCheck()}
              className="sm:ml-auto"
            >
              校验 Dify 协议
            </Button>
          </div>

          <div
            aria-label="按标签筛选"
            className="flex flex-col gap-2 border-t border-border pt-2.5"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-xs font-medium text-foreground">按标签筛选</span>
                <span className="text-[11px] text-muted-foreground">
                  同分类任选其一，跨分类同时满足
                </span>
                {!isLiveMode && (
                  <StatusBadge tone="neutral" dense>
                    演示标签
                  </StatusBadge>
                )}
                {selectedTagFilters.length > 0 && (
                  <StatusBadge tone="info" dense>
                    已选 {selectedTagFilters.length} 项
                  </StatusBadge>
                )}
              </div>
              {selectedTagFilters.length > 0 && (
                <Button variant="link" size="xs" className="h-auto p-0" onClick={clearTagFilters}>
                  清空标签筛选
                </Button>
              )}
            </div>
            {taxonomyDimensions.length === 0 ? (
              <span className="text-xs text-muted-foreground">
                当前知识库暂无可用分类标签，默认在全库生效文档范围内检索。
              </span>
            ) : (
              <div className="flex flex-col gap-1.5">
                {taxonomyDimensions.map((dim) => {
                  const meta = getDimensionMeta(dim.dimension);
                  return (
                    <div key={dim.dimension} className="flex flex-wrap items-center gap-1.5">
                      <span className="min-w-16 shrink-0 text-[11px] font-medium text-muted-foreground">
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
                              'inline-flex h-7 cursor-pointer items-center gap-1 rounded-full border px-2.5 text-xs transition-colors',
                              active
                                ? 'border-primary bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                                : 'border-border bg-[var(--nw-surface-muted)] text-foreground hover:border-[var(--nw-border-strong)]',
                            )}
                          >
                            <span>{item.value}</span>
                            <span className="text-[11px] opacity-75 tabular-nums">
                              ({item.doc_count})
                            </span>
                          </button>
                        );
                      })}
                      {dim.overflow_value_count > 0 && (
                        <span className="text-[11px] text-muted-foreground">
                          +{dim.overflow_value_count}
                        </span>
                      )}
                    </div>
                  );
                })}
                {taxonomyOverflowDimCount > 0 && (
                  <span className="text-[11px] text-muted-foreground">
                    另有 {taxonomyOverflowDimCount} 个低频分类维度未展开
                  </span>
                )}
              </div>
            )}
          </div>

          {difySummary && (
            <Alert variant="success" className="px-3 py-2 text-xs">
              <AlertDescription className="text-xs">{difySummary}</AlertDescription>
            </Alert>
          )}
        </search>

        {searchError && (
          <Alert
            variant="destructive"
            className="flex flex-wrap items-center justify-between gap-3 py-3"
          >
            <AlertDescription className="flex flex-wrap items-center gap-2 text-xs">
              <StatusBadge tone="danger">检索服务异常</StatusBadge>
              <span>{searchError.message}</span>
              {searchError.traceId && (
                <span className="inline-flex items-center gap-1 font-mono text-[11px] opacity-90">
                  追踪编号：{searchError.traceId}
                  <CopyActionButton text={searchError.traceId} label="复制追踪编号" />
                </span>
              )}
            </AlertDescription>
            <Button variant="outline" size="sm" onClick={() => void executeLiveSearch(query)}>
              重试检索
            </Button>
          </Alert>
        )}

        {!searchError && Boolean(result.rawMeta?.degraded) && (
          <Alert variant="warning" className="py-2.5" role="status">
            <AlertDescription className="flex flex-wrap items-center gap-2 text-xs">
              <StatusBadge tone="warning">部分能力降级</StatusBadge>
              <span>
                部分检索增强能力暂不可用，已返回基础检索结果
                {Array.isArray(result.rawMeta?.degradation_reasons) &&
                result.rawMeta.degradation_reasons.length > 0
                  ? `：${result.rawMeta.degradation_reasons.map(String).join('；')}`
                  : ''}
              </span>
            </AlertDescription>
          </Alert>
        )}

        {isStaleQuery && !running && (
          <Alert variant="warning" className="py-2">
            <AlertDescription className="text-xs">
              检索词已修改，当前仍显示上次“{result.query}”的结果，点击「执行检索」刷新。
            </AlertDescription>
          </Alert>
        )}

        {!searchError && isLiveMode && !hasSearched && (
          <EmptyState
            compact
            className="rounded-xl border border-border bg-card py-12"
            title="输入问题开始检索测试"
            description="支持关键词、自然语言问题和标准文号检索，结果将展示来源位置与得分。"
          />
        )}

        {!searchError && hasSearched && result.hits.length === 0 && (
          <EmptyState
            compact
            className="rounded-xl border border-border bg-card py-10"
            title="未找到匹配内容"
            description="当前授权知识库中无相关结果，可尝试更换关键词或放宽标签筛选。"
          />
        )}

        <div className="flex flex-wrap items-center justify-between gap-3">
          <span className="text-ui font-semibold text-foreground tabular-nums">
            {result.hits.length} 条结果
          </span>
          <div className="flex flex-wrap items-center gap-1.5">
            {Object.entries(result.facets).map(([k, v]) => (
              <StatusBadge key={k} tone="info">
                {k} ({v})
              </StatusBadge>
            ))}
          </div>
        </div>

        {pinnedHit && (
          <div className="flex items-center justify-between gap-3 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-4 py-2.5 text-xs">
            <div className="flex items-center gap-2 font-medium text-[var(--nw-warning-strong)]">
              <StatusBadge tone="warning">附带最新修订提示</StatusBadge>
              <span>{pinnedHit.amendmentSummary}</span>
            </div>
            <Button
              variant="link"
              size="xs"
              className="h-auto p-0 text-[var(--nw-warning-strong)]"
              onClick={() => onOpenDocumentPreview(pinnedHit.docUid)}
            >
              查看原文
            </Button>
          </div>
        )}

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
                  'flex cursor-pointer flex-col gap-2 rounded-xl border bg-card p-4 transition-colors',
                  active
                    ? 'border-primary bg-[var(--nw-surface-muted)] ring-1 ring-primary/20'
                    : 'border-border hover:border-[var(--nw-border-strong)]',
                )}
              >
                <div className="flex items-center justify-between gap-3">
                  <div className="flex flex-wrap items-center gap-2">
                    <StatusBadge tone="info">[{hit.rank}]</StatusBadge>
                    <span className="text-xs font-medium text-muted-foreground tabular-nums">
                      融合 {hit.fusedScore.toFixed(3)}
                    </span>
                    <StatusBadge tone={getMatchTagTone(hit.matchTag)}>{hit.matchTag}</StatusBadge>
                    {(() => {
                      const life = getLifecycleStatusDisplay(hit.lifecycleStatus);
                      return <StatusBadge tone={life.tone}>{life.label}</StatusBadge>;
                    })()}
                  </div>
                  <Button
                    variant="link"
                    size="xs"
                    className="h-auto p-0"
                    onClick={(e) => {
                      e.stopPropagation();
                      onOpenDocumentPreview(hit.docUid);
                    }}
                  >
                    查看原文
                  </Button>
                </div>

                <div className="text-xs font-medium text-muted-foreground">
                  {hit.docTitle} 第 {hit.pageStart} 页
                  {hit.headingPath ? ` / ${hit.headingPath}` : ''}
                </div>
                <p className="text-ui leading-relaxed text-foreground">{hit.excerpt}</p>
                <div className="flex flex-wrap gap-1.5 pt-0.5">
                  {hit.tags.map((t) => (
                    <StatusBadge key={t} tone="neutral" dense>
                      {t}
                    </StatusBadge>
                  ))}
                </div>
              </article>
            );
          })}
        </div>
      </div>

      <aside className="flex w-full shrink-0 flex-col gap-3 border-t border-border bg-card p-4 lg:w-[332px] lg:overflow-y-auto lg:overscroll-contain lg:border-t-0 lg:border-l">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold text-foreground">
            检索过程（{result.stages.length} 步）
          </h2>
          <StatusBadge tone="info" className="tabular-nums">
            {result.totalDurationMs} ms
          </StatusBadge>
        </div>

        <div className="flex flex-col gap-2">
          {result.stages.map((st) => (
            <div
              key={st.step}
              className={cn(
                'flex flex-col gap-1.5 rounded-lg border p-2.5',
                st.highlight
                  ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)]'
                  : 'border-border bg-[var(--nw-surface-muted)]',
              )}
            >
              <div className="flex items-center justify-between gap-2 text-xs">
                <span className="truncate font-medium text-foreground">
                  <span className="mr-1.5 font-mono text-muted-foreground tabular-nums">
                    {String(st.step).padStart(2, '0')}
                  </span>
                  {st.title}
                </span>
                <span className="shrink-0 text-[11px] text-[var(--nw-type-accent)] tabular-nums">
                  {st.durationMs} ms
                </span>
              </div>
              <span className="text-[11px] text-muted-foreground">{st.detail}</span>
              <Progress
                value={st.ratio}
                indicatorClassName={st.highlight ? 'bg-[var(--nw-success)]' : 'bg-primary'}
              />
            </div>
          ))}
        </div>

        {result.keywordWeight + result.semanticWeight > 0 && (
          <div className="flex flex-col gap-1.5 border-t border-border pt-3">
            <div className="flex items-center justify-between text-[11px]">
              <span className="text-muted-foreground">关键词与语义融合权重</span>
              <span className="font-medium text-foreground tabular-nums">
                关键词 {result.keywordWeight}% 语义 {result.semanticWeight}%
              </span>
            </div>
            <div className="flex h-2 overflow-hidden rounded-full bg-secondary">
              <div style={{ width: `${result.keywordWeight}%` }} className="bg-primary" />
              <div
                style={{ width: `${result.semanticWeight}%` }}
                className="bg-[var(--nw-private)]"
              />
            </div>
          </div>
        )}
      </aside>

      <Sheet open={compareOpen} onOpenChange={onCompareOpenChange}>
        <SheetContent className="sm:max-w-[760px]">
          <SheetHeader>
            <SheetTitle>检索方案对比</SheetTitle>
            <SheetDescription>
              使用当前检索词和筛选条件，对比两种方案的命中质量与响应耗时。
            </SheetDescription>
          </SheetHeader>
          <div className="flex flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-6 py-5">
            {isLiveMode && compareError && (
              <Alert variant="destructive">
                <AlertDescription>{compareError}</AlertDescription>
              </Alert>
            )}
            <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2">
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">
                  方案 A（当前默认）
                </span>
                <Select
                  value={planA}
                  items={COMPARE_PLAN_OPTIONS}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setPlanA(next);
                  }}
                >
                  <SelectTrigger aria-label="方案 A" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {COMPARE_PLAN_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">方案 B（对照组）</span>
                <Select
                  value={planB}
                  items={COMPARE_PLAN_OPTIONS}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setPlanB(next);
                  }}
                >
                  <SelectTrigger aria-label="方案 B" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {COMPARE_PLAN_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>

            {(() => {
              const hitsA = isLiveMode ? (compareResA?.hits ?? []) : result.hits.slice(0, 3);
              const hitsB = isLiveMode ? (compareResB?.hits ?? []) : [];
              const avgA = hitsA.length
                ? hitsA.reduce((s, h) => s + h.fusedScore, 0) / hitsA.length
                : 0;
              const avgB = hitsB.length
                ? hitsB.reduce((s, h) => s + h.fusedScore, 0) / hitsB.length
                : 0;
              const durA = isLiveMode
                ? (compareResA?.totalDurationMs ?? 0)
                : result.totalDurationMs;
              const durB = isLiveMode ? (compareResB?.totalDurationMs ?? 0) : 72;
              const amendA = hitsA.some((h) => h.isAmendmentPinned);
              const amendB = hitsB.some((h) => h.isAmendmentPinned);
              const countDiff = hitsA.length - hitsB.length;
              const scoreDiff = avgA - avgB;
              const durDiff = durA - durB;
              const cards = isLiveMode
                ? [
                    {
                      label: '命中条数 (A / B)',
                      val: `${hitsA.length} / ${hitsB.length}`,
                      delta: compareLoading
                        ? '计算中...'
                        : `差值 ${countDiff >= 0 ? '+' : ''}${countDiff}`,
                      tone: (countDiff > 0 ? 'success' : countDiff < 0 ? 'warning' : 'neutral') as
                        'success' | 'warning' | 'neutral',
                    },
                    {
                      label: '平均融合分 (A / B)',
                      val: `${avgA.toFixed(3)} / ${avgB.toFixed(3)}`,
                      delta: `差值 ${scoreDiff >= 0 ? '+' : ''}${scoreDiff.toFixed(3)}`,
                      tone: (scoreDiff > 0 ? 'success' : scoreDiff < 0 ? 'warning' : 'neutral') as
                        'success' | 'warning' | 'neutral',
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
                      delta: `差值 ${durDiff >= 0 ? '+' : ''}${durDiff} ms`,
                      tone: (durDiff <= 0 ? 'success' : 'warning') as 'success' | 'warning',
                    },
                  ]
                : [
                    {
                      label: '前 5 命中率',
                      val: '0.94 / 0.71',
                      delta: '提升 0.23',
                      tone: 'success' as const,
                    },
                    {
                      label: '综合相关性',
                      val: '0.88 / 0.62',
                      delta: '提升 0.26',
                      tone: 'success' as const,
                    },
                    {
                      label: '修订补丁命中',
                      val: '命中 / 未召回',
                      delta: '避免引用旧版风险',
                      tone: 'info' as const,
                    },
                    {
                      label: '响应耗时',
                      val: '142 / 72 ms',
                      delta: '多出 70 ms',
                      tone: 'warning' as const,
                    },
                  ];
              return (
                <>
                  <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                    {cards.map((m) => (
                      <div
                        key={m.label}
                        className="flex flex-col gap-1.5 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3.5"
                      >
                        <span className="text-xs text-muted-foreground">{m.label}</span>
                        <span className="text-sm font-semibold text-foreground tabular-nums">
                          {m.val}
                        </span>
                        <StatusBadge tone={m.tone} dense>
                          {m.delta}
                        </StatusBadge>
                      </div>
                    ))}
                  </div>

                  <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2">
                    <div className="flex flex-col gap-2.5">
                      <div className="flex items-center justify-between">
                        <span className="text-ui font-semibold text-foreground">
                          方案 A（{getComparePlanLabel(planA)}）
                        </span>
                        <StatusBadge tone="info" dense>
                          {compareLoading ? '检索中...' : `${hitsA.length} 条命中`}
                        </StatusBadge>
                      </div>
                      {hitsA.length === 0 ? (
                        <div className="rounded-xl border border-border p-4 text-xs text-muted-foreground">
                          暂无命中结果
                        </div>
                      ) : (
                        hitsA.slice(0, 3).map((hit) => (
                          <div
                            key={hit.refKey}
                            className="flex flex-col gap-1.5 rounded-xl border border-border bg-card p-3.5"
                          >
                            <div className="flex items-center justify-between">
                              <span className="text-xs font-semibold text-[var(--nw-type-accent)] tabular-nums">
                                第 {hit.rank} 名 {hit.fusedScore.toFixed(3)}
                              </span>
                              <StatusBadge tone="success" dense>
                                {hit.matchTag}
                              </StatusBadge>
                            </div>
                            <span className="truncate text-xs font-medium text-foreground">
                              {hit.docTitle}
                            </span>
                            <p className="line-clamp-2 text-xs text-muted-foreground">
                              {hit.excerpt}
                            </p>
                          </div>
                        ))
                      )}
                    </div>

                    <div className="flex flex-col gap-2.5">
                      <div className="flex items-center justify-between">
                        <span className="text-ui font-semibold text-foreground">
                          方案 B（{getComparePlanLabel(planB)}）
                        </span>
                        <StatusBadge tone="neutral" dense>
                          {compareLoading
                            ? '检索中...'
                            : isLiveMode
                              ? `${hitsB.length} 条命中`
                              : '纯词法匹配'}
                        </StatusBadge>
                      </div>
                      {isLiveMode ? (
                        hitsB.length === 0 ? (
                          <div className="rounded-xl border border-border p-4 text-xs text-muted-foreground">
                            暂无命中结果
                          </div>
                        ) : (
                          hitsB.slice(0, 3).map((hit) => (
                            <div
                              key={hit.refKey}
                              className="flex flex-col gap-1.5 rounded-xl border border-border bg-card p-3.5"
                            >
                              <div className="flex items-center justify-between">
                                <span className="text-xs font-semibold text-foreground tabular-nums">
                                  第 {hit.rank} 名 {hit.fusedScore.toFixed(3)}
                                </span>
                                <StatusBadge tone="neutral" dense>
                                  {hit.matchTag}
                                </StatusBadge>
                              </div>
                              <span className="truncate text-xs font-medium text-foreground">
                                {hit.docTitle}
                              </span>
                              <p className="line-clamp-2 text-xs text-muted-foreground">
                                {hit.excerpt}
                              </p>
                            </div>
                          ))
                        )
                      ) : (
                        <>
                          <div className="flex flex-col gap-1.5 rounded-xl border border-border bg-card p-3.5">
                            <div className="flex items-center justify-between">
                              <span className="text-xs font-semibold text-foreground tabular-nums">
                                第 1 名 0.812
                              </span>
                              <StatusBadge tone="neutral" dense>
                                同义词未展开
                              </StatusBadge>
                            </div>
                            <span className="truncate text-xs font-medium text-foreground">
                              ENT-SEC-2025-018 访问控制规范.pdf
                            </span>
                            <p className="line-clamp-2 text-xs text-muted-foreground">
                              L3 核心管理账号每月复核一次。
                            </p>
                          </div>
                          <div className="flex flex-col gap-1.5 rounded-xl border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] p-3.5">
                            <div className="flex items-center justify-between">
                              <span className="text-xs font-semibold text-[var(--nw-error)]">
                                第 2 名 0.520
                              </span>
                              <StatusBadge tone="danger" dense>
                                缺失修订补丁
                              </StatusBadge>
                            </div>
                            <span className="truncate text-xs font-medium text-foreground">
                              数据访问规范第 6.2 条局部修改单
                            </span>
                            <p className="text-xs text-muted-foreground">
                              仅按关键词未能排入前 3 名，存在合规漏查风险。
                            </p>
                          </div>
                        </>
                      )}
                    </div>
                  </div>
                </>
              );
            })()}
          </div>
          <SheetFooter className="justify-between">
            <Button
              variant="outline"
              size="sm"
              onClick={() => {
                downloadJsonFile('retrieval-compare-report.json', {
                  query: query.trim() || result.query,
                  includeAbolished,
                  tagFilters: selectedTagFilters,
                  planA: {
                    id: planA,
                    label: getComparePlanLabel(planA),
                    durationMs: isLiveMode
                      ? (compareResA?.totalDurationMs ?? 0)
                      : result.totalDurationMs,
                    hits: isLiveMode ? (compareResA?.hits ?? []) : result.hits.slice(0, 3),
                  },
                  planB: {
                    id: planB,
                    label: getComparePlanLabel(planB),
                    durationMs: isLiveMode ? (compareResB?.totalDurationMs ?? 0) : 72,
                    hits: isLiveMode ? (compareResB?.hits ?? []) : [],
                  },
                });
                toast.success('已导出方案对比报告 JSON');
              }}
            >
              导出对比报告
            </Button>
            <div className="flex flex-wrap items-center gap-2">
              <Button variant="outline" size="sm" onClick={() => onCompareOpenChange(false)}>
                关闭
              </Button>
              <Button
                variant="outline"
                size="sm"
                onClick={() => {
                  setProfile(planB);
                  onCompareOpenChange(false);
                  toast.success(`已切换为方案 B（${getComparePlanLabel(planB)}）`);
                }}
              >
                采用方案 B
              </Button>
              <Button
                size="sm"
                onClick={() => {
                  setProfile(planA);
                  onCompareOpenChange(false);
                  toast.success(`已切换为方案 A（${getComparePlanLabel(planA)}）`);
                }}
              >
                采用方案 A
              </Button>
            </div>
          </SheetFooter>
        </SheetContent>
      </Sheet>
    </div>
  );
}
