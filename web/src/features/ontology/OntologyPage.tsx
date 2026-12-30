import { useEffect, useMemo, useRef, useState } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  Download,
  Minus,
  Plus,
  Sparkles,
  Trash2,
  Upload,
} from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppDialog, AppSheet } from '@/components/ui/overlays';
import { AppInput, AppSelect, AppSwitch, SearchInput } from '@/components/ui/controls';
import { DIMENSION_META, getDimensionMeta, INITIAL_CONCEPTS, INITIAL_EDGES, INITIAL_RULES, INITIAL_TAGS, INITIAL_TOMBSTONES } from '@/data/demo-data';
import {
  downloadTextFile,
  exportLexiconPackage,
  extractErrorTraceId,
  extractLexiconImportErrors,
  fetchLexiconCandidates,
  formatApiError,
  importLexiconPackage,
  kbApi,
  reviewLexiconCandidate,
} from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import { cn } from '@/lib/utils';
import type {
  CanonicalTagRecord,
  DocumentRecord,
  LexiconCandidateRecord,
  LexiconPackageImportError,
  OntologyConceptNode,
  OntologyRelationEdge,
  OntologyRuleItem,
  TombstoneRecord,
} from '@/types/console';

const PREDICATE_LABELS: Record<string, string> = {
  APPLIES_TO: '适用于',
  REQUIRES: '要求',
  EXCLUDES: '排除',
  AMENDS: '修订',
  SUPERSEDES: '替代',
};

const OVERALL_STATUS_LABELS: Record<string, string> = {
  applicable: '规则适用',
  excluded: '命中例外排除',
  mismatched: '条件不匹配',
  pending_confirmation: '待补充条件确认',
  conflict: '存在条款冲突',
  no_rules: '暂无匹配规则',
};

function formatConditionItem(item: unknown): string {
  if (typeof item === 'string') return item;
  if (!item || typeof item !== 'object') return String(item);
  const obj = item as Record<string, unknown>;
  const field = String(obj.field ?? obj.slot ?? '');
  const op = String(obj.op ?? 'eq');
  const val = String(obj.value ?? '');
  const opLabel = op === 'gt' ? '大于' : op === 'gte' ? '不小于' : op === 'lt' ? '小于' : op === 'lte' ? '不大于' : op === 'ne' ? '不等于' : '=';
  return field ? `${field}${opLabel}${val}` : JSON.stringify(obj);
}

function summarizeSchemaAttrs(raw: unknown): Record<string, string> {
  if (!raw || typeof raw !== 'object') return {};
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (v && typeof v === 'object') {
      const def = v as Record<string, unknown>;
      const typeStr = def.type ? String(def.type) : '对象属性';
      const enumStr = Array.isArray(def.enum) ? ` (${def.enum.join('/')})` : '';
      out[k] = `${typeStr}${enumStr}`;
    } else {
      out[k] = String(v ?? '');
    }
  }
  return out;
}

function observeNonZeroElementRect<T extends Element>(
  instance: { scrollElement: T | null },
  cb: (rect: { width: number; height: number }) => void,
) {
  const el = instance.scrollElement;
  if (!el) return;
  const emit = () => {
    const rect = el.getBoundingClientRect();
    if (rect.height > 0 && rect.width > 0) {
      cb({ width: rect.width, height: rect.height });
    }
  };
  emit();
  if (typeof ResizeObserver === 'undefined') return;
  const ro = new ResizeObserver(emit);
  ro.observe(el);
  return () => ro.disconnect();
}

interface VirtualizedRulesTableProps {
  rules: OntologyRuleItem[];
  onReviewRule: (assertionUid: string, action: 'APPROVE' | 'REJECT') => void;
}

function VirtualizedRulesTable({ rules, onReviewRule }: VirtualizedRulesTableProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: rules.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 58,
    overscan: 8,
    initialRect: { width: 900, height: 520 },
    observeElementRect: observeNonZeroElementRect,
  });
  const virtualRows = virtualizer.getVirtualItems();
  const paddingTop = virtualRows.length > 0 ? virtualRows[0].start : 0;
  const paddingBottom =
    virtualRows.length > 0
      ? Math.max(0, virtualizer.getTotalSize() - virtualRows[virtualRows.length - 1].end)
      : 0;

  return (
    <div ref={scrollRef} className="bg-canvas border border-nw-line rounded-[12px] overflow-auto max-h-[560px]">
      <table className="w-full min-w-[640px] border-collapse">
        <thead>
          <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left sticky top-0 z-10">
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">来源条款与关系</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">适用条件</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">例外情况</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">原文出处</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">审核状态</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">操作</th>
          </tr>
        </thead>
        <tbody>
          {rules.length === 0 ? (
            <tr>
              <td colSpan={6} className="py-14 text-center text-[13px] text-nw-muted">
                当前筛选条件下暂无规则记录，可点击右上角新增本体关系提交审核。
              </td>
            </tr>
          ) : (
            <>
              {paddingTop > 0 && (
                <tr aria-hidden="true">
                  <td colSpan={6} style={{ height: `${paddingTop}px`, padding: 0 }} />
                </tr>
              )}
              {virtualRows.map((vRow) => {
                const rule = rules[vRow.index];
                return (
                  <tr
                    key={rule.assertionUid}
                    className={cn(
                      'h-[58px] border-b border-border-row last:border-b-0',
                      rule.hasConflict && 'bg-semantic-warning-bg/35',
                    )}
                  >
                    <td className="px-4 text-[13px] font-medium text-nw-ink whitespace-nowrap">
                      {rule.subjectRef} {rule.predicateLabel}
                    </td>
                    <td className="px-4 text-[12px] text-nw-body max-w-[260px] truncate">{rule.allOfText.join('，')}</td>
                    <td className="px-4 whitespace-nowrap">
                      {rule.exceptIfText.length > 0 ? <AppBadge tone="warning">存在例外</AppBadge> : <span className="text-nw-muted">—</span>}
                    </td>
                    <td className="px-4 text-[12px] text-nw-type-accent whitespace-nowrap">{rule.sourceRef}</td>
                    <td className="px-4 whitespace-nowrap">
                      {rule.hasConflict ? (
                        <AppBadge tone="warning">冲突待核</AppBadge>
                      ) : rule.reviewStatus === 'APPROVED' ? (
                        <AppBadge tone="success">已核对</AppBadge>
                      ) : rule.reviewStatus === 'REJECTED' ? (
                        <AppBadge tone="danger">已驳回</AppBadge>
                      ) : (
                        <AppBadge tone="info">待审核</AppBadge>
                      )}
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <div className="flex items-center gap-3">
                        {rule.reviewStatus !== 'APPROVED' && (
                          <AppButton variant="link" className="text-[12px]" onClick={() => onReviewRule(rule.assertionUid, 'APPROVE')}>
                            通过
                          </AppButton>
                        )}
                        {rule.reviewStatus === 'CANDIDATE' && (
                          <AppButton variant="link" className="text-[12px] text-semantic-danger-ink" onClick={() => onReviewRule(rule.assertionUid, 'REJECT')}>
                            驳回
                          </AppButton>
                        )}
                      </div>
                    </td>
                  </tr>
                );
              })}
              {paddingBottom > 0 && (
                <tr aria-hidden="true">
                  <td colSpan={6} style={{ height: `${paddingBottom}px`, padding: 0 }} />
                </tr>
              )}
            </>
          )}
        </tbody>
      </table>
    </div>
  );
}

interface VirtualizedLexiconTableProps {
  tags: CanonicalTagRecord[];
  onEditTag: (tag: CanonicalTagRecord) => void;
}

function VirtualizedLexiconTable({ tags, onEditTag }: VirtualizedLexiconTableProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: tags.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 48,
    overscan: 8,
    initialRect: { width: 900, height: 520 },
    observeElementRect: observeNonZeroElementRect,
  });
  const virtualRows = virtualizer.getVirtualItems();
  const paddingTop = virtualRows.length > 0 ? virtualRows[0].start : 0;
  const paddingBottom =
    virtualRows.length > 0
      ? Math.max(0, virtualizer.getTotalSize() - virtualRows[virtualRows.length - 1].end)
      : 0;

  return (
    <div ref={scrollRef} className="flex-1 overflow-auto bg-canvas border border-nw-line rounded-[12px]">
      <table className="w-full min-w-[600px] border-collapse">
        <thead>
          <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left sticky top-0 z-10">
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">标签名称</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">分类维度</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">已合并简称 / 同义词</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">命中文档</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">来源</th>
            <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">操作</th>
          </tr>
        </thead>
        <tbody>
          {tags.length === 0 ? (
            <tr>
              <td colSpan={6} className="py-14 text-center text-[13px] text-nw-muted">
                当前维度或搜索条件下暂无标准标签。
              </td>
            </tr>
          ) : (
            <>
              {paddingTop > 0 && (
                <tr aria-hidden="true">
                  <td colSpan={6} style={{ height: `${paddingTop}px`, padding: 0 }} />
                </tr>
              )}
              {virtualRows.map((vRow) => {
                const tag = tags[vRow.index];
                return (
                  <tr
                    key={tag.id}
                    className="h-12 border-b border-border-row last:border-b-0 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-hover"
                  >
                    <td className="px-4 text-[13px] font-medium text-nw-ink whitespace-nowrap">{tag.canonicalName}</td>
                    <td className="px-4 whitespace-nowrap">
                      <AppBadge tone="neutral">{getDimensionMeta(tag.dimension).label}</AppBadge>
                    </td>
                    <td className="px-4 text-[12px] text-nw-body">{tag.aliases.join('，') || '—'}</td>
                    <td className="px-4 text-[12px] text-nw-ink tabular-nums whitespace-nowrap">{tag.docFreq} 篇</td>
                    <td className="px-4 whitespace-nowrap">
                      <AppBadge
                        tone={
                          tag.source === 'review_needed'
                            ? 'warning'
                            : tag.source === 'auto_discover'
                              ? 'info'
                              : tag.source === 'manual'
                                ? 'neutral'
                                : 'success'
                        }
                      >
                        {tag.source === 'auto_extract'
                          ? '系统自动提取'
                          : tag.source === 'auto_discover'
                            ? '文档自动发现'
                            : tag.source === 'manual'
                              ? '人工维护'
                              : '需人工复核'}
                      </AppBadge>
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <AppButton variant="link" className="text-[12px]" onClick={() => onEditTag(tag)}>
                        编辑
                      </AppButton>
                    </td>
                  </tr>
                );
              })}
              {paddingBottom > 0 && (
                <tr aria-hidden="true">
                  <td colSpan={6} style={{ height: `${paddingBottom}px`, padding: 0 }} />
                </tr>
              )}
            </>
          )}
        </tbody>
      </table>
    </div>
  );
}

export interface OntologyPageProps {
  kbId: string;
  isLiveMode: boolean;
  documents: DocumentRecord[];
  activeTab: 'graph' | 'rules' | 'lexicon' | 'versions';
  refreshTick?: number;
  createRelationOpen: boolean;
  onCreateRelationOpenChange: (open: boolean) => void;
  registerSupersedeOpen: boolean;
  onRegisterSupersedeOpenChange: (open: boolean) => void;
}

export function OntologyPage({
  kbId,
  isLiveMode,
  documents,
  activeTab,
  refreshTick = 0,
  createRelationOpen,
  onCreateRelationOpenChange,
  registerSupersedeOpen,
  onRegisterSupersedeOpenChange,
}: OntologyPageProps) {
  const { pushToast } = useToast();
  const [concepts, setConcepts] = useState<OntologyConceptNode[]>(isLiveMode ? [] : INITIAL_CONCEPTS);
  const [edges, setEdges] = useState<OntologyRelationEdge[]>(isLiveMode ? [] : INITIAL_EDGES);
  const [rules, setRules] = useState<OntologyRuleItem[]>(isLiveMode ? [] : INITIAL_RULES);
  const [tags, setTags] = useState<CanonicalTagRecord[]>(isLiveMode ? [] : INITIAL_TAGS);
  const [tombstones, setTombstones] = useState<TombstoneRecord[]>(isLiveMode ? [] : INITIAL_TOMBSTONES);
  const [lineageGroups, setLineageGroups] = useState<Array<{ series_key: string; documents: Array<Record<string, unknown>> }>>([]);
  const [lineageRelations, setLineageRelations] = useState<Array<Record<string, unknown>>>([]);
  const [createConceptOpen, setCreateConceptOpen] = useState(false);
  const [newConceptCode, setNewConceptCode] = useState('');
  const [newConceptLabel, setNewConceptLabel] = useState('');
  const [newConceptParent, setNewConceptParent] = useState('none');
  const [localRefreshTick, setLocalRefreshTick] = useState(0);

  const [graphSearch, setGraphSearch] = useState('');
  const [graphFilter, setGraphFilter] = useState<'all' | 'apply' | 'amend' | 'cite'>('all');
  const [graphZoom, setGraphZoom] = useState(100);
  const [selectedConceptUid, setSelectedConceptUid] = useState<string>(isLiveMode ? '' : 'con-core-system');

  const [selectedRuleConcept, setSelectedRuleConcept] = useState<string>(isLiveMode ? 'all' : 'con-core-system');
  const [evalInput, setEvalInput] = useState('系统等级=L3, 部署模式=生产环境, 账号类型=管理账号');
  const [evalResultText, setEvalResultText] = useState('');
  const [ontologyModules, setOntologyModules] = useState<Array<Record<string, unknown>>>([]);
  const [ontologyProcesses, setOntologyProcesses] = useState<Array<Record<string, unknown>>>([]);
  const [executableRules, setExecutableRules] = useState<Array<Record<string, unknown>>>([]);
  const [ontologyAudits, setOntologyAudits] = useState<Array<Record<string, unknown>>>([]);
  const [loadError, setLoadError] = useState<{ message: string; traceId?: string } | null>(null);
  const [verifyProcessCode, setVerifyProcessCode] = useState('');
  const [verifyAction, setVerifyAction] = useState('approve_release');
  const [verifyStage, setVerifyStage] = useState('');
  const [verifyFactsJson, setVerifyFactsJson] = useState('{}');
  const [verifyResult, setVerifyResult] = useState<Record<string, unknown> | null>(null);

  const [relSubject, setRelSubject] = useState('《访问规范》第 6 条');
  const [relType, setRelType] = useState('APPLIES_TO');
  const [relTarget, setRelTarget] = useState(isLiveMode ? '' : 'con-core-system');
  const [relConditions, setRelConditions] = useState<Array<{ key: string; op: string; val: string }>>([
    { key: '系统等级', op: 'eq', val: 'L3' },
  ]);
  const [relExceptions, setRelExceptions] = useState<Array<{ key: string; op: string; val: string }>>([
    { key: '场景', op: 'eq', val: '应急演练豁免' },
  ]);
  const [relEffective, setRelEffective] = useState('2025-09-01');
  const [relSource, setRelSource] = useState('ENT-SEC-2025-018 第 6.2 条');

  const [activeDim, setActiveDim] = useState<string>('all');
  const [tagSearch, setTagSearch] = useState('');
  const [editingTag, setEditingTag] = useState<CanonicalTagRecord | null>(null);
  const [tagNameInput, setTagNameInput] = useState('');
  const [tagDimInput, setTagDimInput] = useState<string>('subject');
  const [tagAliasInput, setTagAliasInput] = useState('');
  const [tagScopeInput, setTagScopeInput] = useState('全部知识库');

  const [candidates, setCandidates] = useState<LexiconCandidateRecord[]>([]);
  const [reviewingCandidateUid, setReviewingCandidateUid] = useState<string | null>(null);

  const [importOpen, setImportOpen] = useState(false);
  const [importFormat, setImportFormat] = useState<'yaml' | 'csv'>('yaml');
  const [importContent, setImportContent] = useState('');
  const [importInheritedKbs, setImportInheritedKbs] = useState('');
  const [importingPackage, setImportingPackage] = useState(false);
  const [importErrors, setImportErrors] = useState<LexiconPackageImportError[]>([]);
  const [importGeneralError, setImportGeneralError] = useState('');

  const [exportOpen, setExportOpen] = useState(false);
  const [exportFormat, setExportFormat] = useState<'yaml' | 'csv'>('yaml');
  const [exportIncludeInherited, setExportIncludeInherited] = useState(false);
  const [exportingPackage, setExportingPackage] = useState(false);

  const [oldStdCode, setOldStdCode] = useState('ENT-SEC-2022-004');
  const [replacingDocUid, setReplacingDocUid] = useState(documents[0]?.docUid ?? '');
  const [supersedeType, setSupersedeType] = useState<'SUPERSEDES' | 'AMENDS'>('SUPERSEDES');
  const [supersedeDate, setSupersedeDate] = useState('2025-09-01');
  const [cascadeAmend, setCascadeAmend] = useState(true);
  const [blockReingest, setBlockReingest] = useState(true);

  const effectiveReplacingDocUid = replacingDocUid || documents[0]?.docUid || '';

  // 按当前激活页签按需拉取数据，避免每次进入本体页并发触发全部 9 个接口
  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;

    const handleSettledErrors = (results: Array<PromiseSettledResult<unknown>>) => {
      const firstRejected = results.find((res): res is PromiseRejectedResult => res.status === 'rejected');
      if (firstRejected) {
        setLoadError({
          message: formatApiError(firstRejected.reason, '本体与词库数据加载失败'),
          traceId: extractErrorTraceId(firstRejected.reason),
        });
      } else {
        setLoadError(null);
      }
    };

    const applyConceptsResult = (cRes: PromiseSettledResult<{ total: number; items: Array<Record<string, unknown>> }>) => {
      if (cRes.status === 'fulfilled') {
        const mapped = cRes.value.items.map((item, idx) => ({
          conceptUid: String(item.concept_uid),
          conceptCode: String(item.concept_code ?? `c_${idx}`),
          label: String(item.canonical_label ?? item.concept_code ?? '概念'),
          category: String(item.relation_kind === 'part_of' ? '组件' : '受控对象'),
          subtitle: String(item.concept_code ?? ''),
          reviewStatus: String(item.review_status ?? 'APPROVED') as OntologyConceptNode['reviewStatus'],
          parentConceptUid: item.parent_concept_uid ? String(item.parent_concept_uid) : null,
          relationKind: (item.relation_kind === 'part_of' ? 'part_of' : 'is_a') as 'is_a' | 'part_of',
          aliases: [],
          attributes: summarizeSchemaAttrs(item.attributes_schema_json),
          position: { x: 60 + (idx % 3) * 230, y: 60 + Math.floor(idx / 3) * 160 },
          tone: idx === 0 ? ('primary' as const) : ('default' as const),
        }));
        setConcepts(mapped);
        const derivedEdges: OntologyRelationEdge[] = mapped
          .filter((c) => Boolean(c.parentConceptUid))
          .map((c, idx) => ({
            id: `edge-${idx}`,
            sourceUid: c.parentConceptUid!,
            targetUid: c.conceptUid,
            label: c.relationKind === 'part_of' ? '包含组件' : '子概念',
            kind: c.relationKind === 'part_of' ? 'include' : 'apply',
          }));
        setEdges(derivedEdges);
        setSelectedConceptUid(mapped[0]?.conceptUid ?? '');
        setRelTarget(mapped[0]?.conceptUid ?? '');
        setSelectedRuleConcept('all');
      } else {
        setConcepts([]);
        setEdges([]);
      }
    };

    if (activeTab === 'graph') {
      Promise.allSettled([kbApi.listConcepts(kbId)]).then(([cRes]) => {
        if (!active) return;
        applyConceptsResult(cRes);
        handleSettledErrors([cRes]);
      });
    } else if (activeTab === 'rules') {
      Promise.allSettled([
        kbApi.listConcepts(kbId),
        kbApi.listAssertions(kbId),
        kbApi.listOntologyModules(kbId),
        kbApi.listOntologyProcesses(kbId),
        kbApi.listExecutableRules(kbId),
        kbApi.listOntologyAudits(kbId),
      ]).then(([cRes, aRes, mRes, pRes, rRes, auRes]) => {
        if (!active) return;
        applyConceptsResult(cRes);
        if (mRes.status === 'fulfilled') setOntologyModules(mRes.value.items);
        else setOntologyModules([]);
        if (pRes.status === 'fulfilled') {
          setOntologyProcesses(pRes.value.items);
          if (pRes.value.items.length > 0) {
            const firstCode = String(pRes.value.items[0].process_code ?? '');
            setVerifyProcessCode((prev) => prev || firstCode);
          }
        } else {
          setOntologyProcesses([]);
        }
        if (rRes.status === 'fulfilled') setExecutableRules(rRes.value.items);
        else setExecutableRules([]);
        if (auRes.status === 'fulfilled') setOntologyAudits(auRes.value.items);
        else setOntologyAudits([]);
        if (aRes.status === 'fulfilled') {
          setRules(
            aRes.value.items.map((a) => ({
              assertionUid: String(a.assertion_uid),
              conceptUid: String(a.target_concept_uid ?? ''),
              conceptLabel: String(a.subject_ref ?? ''),
              subjectRef: String(a.subject_ref ?? ''),
              predicateLabel: PREDICATE_LABELS[String(a.predicate ?? '')] ?? String(a.predicate ?? '适用于'),
              allOfText: Array.isArray(a.all_of) ? a.all_of.map(formatConditionItem) : [],
              exceptIfText: Array.isArray(a.except_if) ? a.except_if.map(formatConditionItem) : [],
              exceptionNote: Array.isArray(a.except_if) && a.except_if.length > 0 ? '存在例外' : '—',
              sourceRef: String(a.node_id ?? a.doc_uid ?? '来源条款'),
              sourceDocUid: a.doc_uid ? String(a.doc_uid) : undefined,
              reviewStatus: String(a.review_status ?? 'CANDIDATE') as OntologyRuleItem['reviewStatus'],
              conclusion: a.conclusion ? String(a.conclusion) : undefined,
            })),
          );
        } else {
          setRules([]);
        }
        handleSettledErrors([cRes, aRes, mRes, pRes, rRes, auRes]);
      });
    } else if (activeTab === 'lexicon') {
      Promise.allSettled([
        kbApi.getTagPool(kbId),
        fetchLexiconCandidates(kbId, 'ADVISORY'),
      ]).then(([tRes, candRes]) => {
        if (!active) return;
        if (tRes.status === 'fulfilled') {
          setTags(
            (Array.isArray(tRes.value.tags) ? tRes.value.tags : []).map((t) => ({
              id: t.id,
              dimension: String(t.dimension ?? '').trim() || 'subject',
              canonicalName: t.canonical_name,
              aliases: Array.isArray(t.aliases) ? t.aliases : [],
              docFreq: t.doc_freq,
              source: 'auto_extract',
              scopeLabel: '当前知识库',
            })),
          );
        } else {
          setTags([]);
        }
        if (candRes.status === 'fulfilled' && Array.isArray(candRes.value?.items)) {
          setCandidates(candRes.value.items);
        } else {
          setCandidates([]);
        }
        handleSettledErrors([tRes]);
      });
    } else if (activeTab === 'versions') {
      Promise.allSettled([kbApi.getLineage(kbId)]).then(([lRes]) => {
        if (!active) return;
        if (lRes.status === 'fulfilled') {
          setLineageGroups(lRes.value.version_groups ?? []);
          setLineageRelations(lRes.value.relations ?? []);
          if (Array.isArray(lRes.value.tombstones)) {
            setTombstones(
              lRes.value.tombstones.map((tm) => ({
                id: Number(tm.id),
                abolishedStdCode: String(tm.target_std_key ?? ''),
                replacedByCode: String(tm.declared_by_title ?? tm.declared_by_doc_uid ?? ''),
                replacedByDocUid: tm.declared_by_doc_uid ? String(tm.declared_by_doc_uid) : undefined,
                reasonLabel: tm.rel_type === 'AMENDS' ? '局部修订关联' : '标准替代废止',
                interceptCount: 0,
                status: 'active',
                effectiveDate: tm.effective_date ? String(tm.effective_date) : undefined,
                relType: tm.rel_type === 'AMENDS' ? 'AMENDS' : 'SUPERSEDES',
              })),
            );
          }
        } else {
          setLineageGroups([]);
          setLineageRelations([]);
          setTombstones([]);
        }
        handleSettledErrors([lRes]);
      });
    }

    return () => {
      active = false;
    };
  }, [kbId, isLiveMode, activeTab, refreshTick, localRefreshTick]);

  const conceptByUid = useMemo(
    () => new Map(concepts.map((c) => [c.conceptUid, c])),
    [concepts],
  );
  const selectedConcept = conceptByUid.get(selectedConceptUid) ?? concepts[0];

  const handleReviewRule = async (assertionUid: string, action: 'APPROVE' | 'REJECT') => {
    if (isLiveMode) {
      try {
        await kbApi.reviewAssertion(kbId, assertionUid, action);
      } catch (err) {
        pushToast(`规则审核失败：${formatApiError(err)}`, 'danger');
        return;
      }
    }
    setRules((prev) =>
      prev.map((r) =>
        r.assertionUid === assertionUid
          ? { ...r, reviewStatus: action === 'APPROVE' ? 'APPROVED' : 'REJECTED', hasConflict: false }
          : r,
      ),
    );
    pushToast(action === 'APPROVE' ? '规则已核对并生效' : '规则已驳回', 'success');
  };

  const handleEvaluateRules = async () => {
    const facts: Record<string, string> = {};
    for (const part of evalInput.split(/[,，]/)) {
      const [k, v] = part.split('=').map((s) => s.trim());
      if (k && v) facts[k] = v;
    }
    if (!isLiveMode) {
      setEvalResultText('离线演示评估：命中 1 条现行适用规则（每月执行权限复核），例外排除 0 条');
      return;
    }
    try {
      const res = await kbApi.evaluateApplicability(
        kbId,
        facts,
        selectedRuleConcept === 'all' ? undefined : selectedRuleConcept,
      );
      const count = Number(res.evaluated_rule_count ?? 0);
      const statusText = OVERALL_STATUS_LABELS[String(res.overall_status ?? '')] ?? String(res.overall_status ?? '已核验');
      setEvalResultText(`评估完成：${statusText}，共核验 ${count} 条规则`);
    } catch (err) {
      pushToast(`适用性评估失败：${formatApiError(err)}`, 'danger');
    }
  };

  const handleCreateRelation = async () => {
    if (!isLiveMode) {
      const newItem: OntologyRuleItem = {
        assertionUid: `rule-new-${Date.now()}`,
        conceptUid: relTarget,
        conceptLabel: concepts.find((c) => c.conceptUid === relTarget)?.label ?? '核心业务系统',
        subjectRef: relSubject,
        predicateLabel: PREDICATE_LABELS[relType] ?? '适用于',
        allOfText: relConditions.map((c) => `${c.key}=${c.val}`),
        exceptIfText: relExceptions.map((c) => `${c.key}=${c.val}`),
        exceptionNote: relExceptions.length > 0 ? '存在例外' : '—',
        sourceRef: relSource,
        reviewStatus: 'CANDIDATE',
        validFrom: relEffective,
      };
      setRules((prev) => [newItem, ...prev]);
      onCreateRelationOpenChange(false);
      pushToast('已加入离线演示审核队列', 'info');
      return;
    }
    try {
      const created = await kbApi.createAssertion(kbId, {
        subject_ref: relSubject,
        predicate: relType,
        target_concept_uid: relTarget || undefined,
        all_of: relConditions.map((c) => ({ field: c.key, op: c.op, value: c.val })),
        except_if: relExceptions.map((c) => ({ field: c.key, op: c.op, value: c.val })),
        evidence_refs: [relSource],
        valid_from: relEffective ? `${relEffective}T00:00:00+08:00` : undefined,
      });
      const newItem: OntologyRuleItem = {
        assertionUid: String(created.assertion_uid ?? `rule-new-${Date.now()}`),
        conceptUid: relTarget,
        conceptLabel: concepts.find((c) => c.conceptUid === relTarget)?.label ?? '受控概念',
        subjectRef: relSubject,
        predicateLabel: PREDICATE_LABELS[relType] ?? '适用于',
        allOfText: relConditions.map((c) => `${c.key}=${c.val}`),
        exceptIfText: relExceptions.map((c) => `${c.key}=${c.val}`),
        exceptionNote: relExceptions.length > 0 ? '存在例外' : '—',
        sourceRef: relSource,
        reviewStatus: 'CANDIDATE',
        validFrom: relEffective,
      };
      setRules((prev) => [newItem, ...prev]);
      onCreateRelationOpenChange(false);
      pushToast('已提交审核队列，核对通过后正式生效', 'success');
    } catch (err) {
      pushToast(`提交本体关系失败：${formatApiError(err)}`, 'danger');
    }
  };

  const handleBootstrapLexicon = async () => {
    try {
      const res = await kbApi.bootstrapLexicon(kbId);
      pushToast(`文档自动发现完成：新增 ${res.created_terms} 条词条`, 'success');
    } catch (err) {
      if (isLiveMode) {
        pushToast(`词库自动发现失败：${formatApiError(err)}`, 'danger');
        return;
      }
      pushToast('离线演示模式：已完成语料词频与别名扫描（新增 12 条候选）', 'info');
    }
  };

  const handleImportPackageFileChange = async (file: File | null) => {
    if (!file) return;
    if (file.name.toLowerCase().endsWith('.csv')) {
      setImportFormat('csv');
    } else if (/\.ya?ml$/i.test(file.name)) {
      setImportFormat('yaml');
    }
    try {
      const text = await file.text();
      setImportContent(text);
      setImportErrors([]);
      setImportGeneralError('');
    } catch {
      pushToast('读取词包文件失败，请检查文件编码', 'danger');
    }
  };

  const handleImportLexiconPackage = async () => {
    if (!isLiveMode) return;
    if (!importContent.trim()) {
      setImportGeneralError('请粘贴或上传 YAML / CSV 词包内容');
      return;
    }
    setImportingPackage(true);
    setImportErrors([]);
    setImportGeneralError('');
    try {
      const inherited = importInheritedKbs
        .split(/[,，\s]+/)
        .map((s) => s.trim())
        .filter(Boolean);
      const res = await importLexiconPackage(kbId, {
        format: importFormat,
        content: importContent,
        ...(inherited.length > 0 ? { inherited_kb_ids: inherited } : {}),
      });
      setImportOpen(false);
      setImportContent('');
      setImportInheritedKbs('');
      setLocalRefreshTick((t) => t + 1);
      pushToast(
        `词包导入完成：新增 ${res.created}，更新 ${res.updated}，未变更 ${res.unchanged}（共 ${res.total} 条）`,
        'success',
      );
    } catch (err) {
      const rowErrors = extractLexiconImportErrors(err);
      if (rowErrors.length > 0) {
        setImportErrors(rowErrors);
      } else {
        setImportGeneralError(formatApiError(err, '词包导入失败'));
      }
      pushToast('词包校验未通过，整批已回滚，请查看逐行原因', 'danger');
    } finally {
      setImportingPackage(false);
    }
  };

  const handleExportLexiconPackage = async () => {
    if (!isLiveMode) return;
    setExportingPackage(true);
    try {
      const res = await exportLexiconPackage(kbId, exportFormat, exportIncludeInherited);
      const ext = res.format === 'csv' ? 'csv' : 'yaml';
      const mime = ext === 'csv' ? 'text/csv;charset=utf-8' : 'application/x-yaml;charset=utf-8';
      downloadTextFile(`lexicon-${kbId}.${ext}`, res.content, mime);
      setExportOpen(false);
      pushToast(`已导出 ${ext.toUpperCase()} 词包（${res.tag_count} 个标签，${res.synonym_count} 个同义词）`, 'success');
    } catch (err) {
      pushToast(`词包导出失败：${formatApiError(err)}`, 'danger');
    } finally {
      setExportingPackage(false);
    }
  };

  const handleReviewCandidate = async (candidate: LexiconCandidateRecord, action: 'APPROVE' | 'REJECT') => {
    if (!isLiveMode) return;
    setReviewingCandidateUid(candidate.concept_uid);
    try {
      await reviewLexiconCandidate(kbId, candidate.concept_uid, { action });
      setCandidates((prev) => prev.filter((item) => item.concept_uid !== candidate.concept_uid));
      if (action === 'APPROVE') {
        setLocalRefreshTick((t) => t + 1);
      }
      pushToast(
        action === 'APPROVE'
          ? `已审核通过并转正「${candidate.canonical_name}」`
          : `已驳回候选同义词「${candidate.canonical_name}」`,
        action === 'APPROVE' ? 'success' : 'info',
      );
    } catch (err) {
      pushToast(`候选同义词审核失败：${formatApiError(err)}`, 'danger');
    } finally {
      setReviewingCandidateUid(null);
    }
  };

  const openEditTag = (tag: CanonicalTagRecord) => {
    setEditingTag(tag);
    setTagNameInput(tag.canonicalName);
    setTagDimInput(tag.dimension);
    setTagAliasInput(tag.aliases.join('，'));
    setTagScopeInput(tag.scopeLabel);
  };

  const handleCreateConcept = async () => {
    const code = newConceptCode.trim();
    const label = newConceptLabel.trim();
    if (!code || !label) {
      pushToast('请填写概念编码与名称', 'warning');
      return;
    }
    if (isLiveMode) {
      try {
        await kbApi.createConcept(kbId, {
          concept_code: code,
          canonical_label: label,
          parent_concept_uid: newConceptParent === 'none' ? undefined : newConceptParent,
          relation_kind: 'is_a',
          review_status: 'APPROVED',
        });
        setCreateConceptOpen(false);
        setNewConceptCode('');
        setNewConceptLabel('');
        setNewConceptParent('none');
        setLocalRefreshTick((t) => t + 1);
        pushToast(`已创建受控概念「${label}」`, 'success');
      } catch (err) {
        pushToast(`创建概念失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    setConcepts((prev) => [
      ...prev,
      {
        conceptUid: `con-${Date.now()}`,
        conceptCode: code,
        label,
        category: '受控对象',
        subtitle: code,
        reviewStatus: 'APPROVED',
        parentConceptUid: newConceptParent === 'none' ? null : newConceptParent,
        relationKind: 'is_a',
        aliases: [],
        attributes: {},
        position: { x: 60 + (prev.length % 3) * 230, y: 60 + Math.floor(prev.length / 3) * 160 },
        tone: 'default',
      },
    ]);
    setCreateConceptOpen(false);
    pushToast(`已创建概念「${label}」`, 'success');
  };

  const handleSaveTag = async () => {
    if (!editingTag || !tagNameInput.trim()) return;
    const aliases = tagAliasInput
      .split(/[,，]/)
      .map((s) => s.trim())
      .filter(Boolean);
    if (isLiveMode) {
      try {
        await kbApi.updateTag(kbId, editingTag.id, {
          canonical_name: tagNameInput.trim(),
          dimension: tagDimInput,
          aliases,
        });
        setEditingTag(null);
        setLocalRefreshTick((t) => t + 1);
        pushToast('标准标签已持久化更新', 'success');
      } catch (err) {
        pushToast(`更新标签失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    setTags((prev) =>
      prev.map((t) =>
        t.id === editingTag.id
          ? { ...t, canonicalName: tagNameInput.trim(), dimension: tagDimInput, aliases, scopeLabel: tagScopeInput }
          : t,
      ),
    );
    setEditingTag(null);
    pushToast('标准标签已更新', 'success');
  };

  const handleDeleteTag = async (tagId: number) => {
    if (isLiveMode) {
      try {
        await kbApi.deleteTag(kbId, tagId);
        setEditingTag(null);
        setLocalRefreshTick((t) => t + 1);
        pushToast('标准标签已删除', 'success');
      } catch (err) {
        pushToast(`删除标签失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    setTags((prev) => prev.filter((t) => t.id !== tagId));
    setEditingTag(null);
    pushToast('已删除标签', 'info');
  };

  const handleConfirmSupersede = async () => {
    const repDoc = documents.find((d) => d.docUid === effectiveReplacingDocUid);
    if (isLiveMode) {
      if (!oldStdCode.trim() || !effectiveReplacingDocUid) {
        pushToast('请填写被废止旧标准文号并选择替代新文档', 'warning');
        return;
      }
      try {
        await kbApi.createTombstone(kbId, {
          target_std_key: oldStdCode.trim(),
          declared_by_doc_uid: effectiveReplacingDocUid,
          rel_type: supersedeType,
          effective_date: supersedeDate || undefined,
          abolish_matching_docs: cascadeAmend,
        });
        onRegisterSupersedeOpenChange(false);
        setLocalRefreshTick((t) => t + 1);
        pushToast('已持久化登记替代关系与废止拦截名单', 'success');
      } catch (err) {
        pushToast(`登记替代关系失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    setTombstones((prev) => [
      {
        id: Date.now(),
        abolishedStdCode: oldStdCode.trim() || 'ENT-LEGACY-001',
        replacedByCode: repDoc?.stdCode ?? '现行标准',
        replacedByDocUid: repDoc?.docUid,
        reasonLabel: cascadeAmend ? '新旧替代并同步废止关联修订单' : '新旧替代登记',
        interceptCount: 0,
        status: blockReingest ? 'active' : 'lifted',
        effectiveDate: supersedeDate,
        relType: supersedeType,
      },
      ...prev,
    ]);
    onRegisterSupersedeOpenChange(false);
    pushToast('已登记替代关系并更新拦截名单', 'success');
  };

  const handleDeleteTombstone = async (tombstoneId: number) => {
    if (isLiveMode) {
      try {
        await kbApi.deleteTombstone(kbId, tombstoneId);
        setLocalRefreshTick((t) => t + 1);
        pushToast('已解除并删除拦截记录', 'success');
      } catch (err) {
        pushToast(`解除拦截失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    setTombstones((prev) =>
      prev.map((row) =>
        row.id === tombstoneId ? { ...row, status: row.status === 'active' ? 'lifted' : 'active' } : row,
      ),
    );
    pushToast('已更新拦截状态', 'info');
  };

  const renderLoadErrorBanner = () =>
    isLiveMode && loadError ? (
      <div
        role="alert"
        className="px-4 py-2.5 rounded-[10px] bg-semantic-danger-bg border border-semantic-danger-border text-semantic-danger-ink text-[12px] flex items-center gap-2 flex-wrap"
      >
        <AppBadge tone="danger">本体与词库接口异常</AppBadge>
        <span>{loadError.message}</span>
        {loadError.traceId && <span className="font-mono text-[11px]">trace_id: {loadError.traceId}</span>}
      </div>
    ) : null;

  if (activeTab === 'rules') {
    const visibleRules = rules.filter((r) => selectedRuleConcept === 'all' || r.conceptUid === selectedRuleConcept);
    return (
      <div className="flex-1 min-h-0 flex flex-col lg:flex-row overflow-hidden">
        <aside className="hidden lg:flex w-[248px] shrink-0 bg-canvas border-r border-nw-line p-3.5 flex-col gap-2.5 overflow-y-auto scrollbar-thin">
          <span className="text-[13px] font-semibold text-nw-ink px-1">概念与分类</span>
          <button
            type="button"
            onClick={() => setSelectedRuleConcept('all')}
            className={cn(
              'h-8 px-2.5 rounded-[8px] text-left text-[13px] transition-colors',
              selectedRuleConcept === 'all' ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
            )}
          >
            全部规则（{rules.length}）
          </button>
          {concepts.map((c) => (
            <button
              key={c.conceptUid}
              type="button"
              onClick={() => setSelectedRuleConcept(c.conceptUid)}
              className={cn(
                'h-8 px-2.5 rounded-[8px] text-left text-[13px] truncate transition-colors',
                selectedRuleConcept === c.conceptUid ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
              )}
            >
              {c.label}
            </button>
          ))}
        </aside>

        {/* 移动端横向概念筛选条 */}
        <div className="lg:hidden shrink-0 flex items-center gap-1.5 overflow-x-auto no-scrollbar border-b border-nw-line bg-canvas px-3.5 py-2.5">
          <button
            type="button"
            onClick={() => setSelectedRuleConcept('all')}
            className={cn(
              'h-7 px-2.5 rounded-full text-[12px] whitespace-nowrap shrink-0 border transition-colors',
              selectedRuleConcept === 'all'
                ? 'border-border-accent-soft bg-nw-soft text-nw-type-accent font-medium'
                : 'border-nw-line bg-surface-subtle text-nw-body',
            )}
          >
            全部（{rules.length}）
          </button>
          {concepts.map((c) => (
            <button
              key={c.conceptUid}
              type="button"
              onClick={() => setSelectedRuleConcept(c.conceptUid)}
              className={cn(
                'h-7 px-2.5 rounded-full text-[12px] whitespace-nowrap shrink-0 border transition-colors',
                selectedRuleConcept === c.conceptUid
                  ? 'border-border-accent-soft bg-nw-soft text-nw-type-accent font-medium'
                  : 'border-nw-line bg-surface-subtle text-nw-body',
              )}
            >
              {c.label}
            </button>
          ))}
        </div>

        <div className="flex-1 min-w-0 overflow-y-auto scrollbar-thin px-3.5 py-3.5 sm:px-6 sm:py-4 flex flex-col gap-4">
          {renderLoadErrorBanner()}
          <div className="p-3.5 rounded-[10px] border border-nw-line bg-canvas flex flex-wrap items-center gap-2.5">
            <span className="text-[12px] font-semibold text-nw-ink shrink-0">适用性即时评估</span>
            <AppInput
              compact
              value={evalInput}
              onChange={(e) => setEvalInput(e.target.value)}
              placeholder="输入事实条件，例如：系统等级=L3, 部署模式=生产环境"
              className="flex-1 min-w-[180px]"
            />
            <AppButton variant="outline" size="sm" onClick={() => void handleEvaluateRules()}>
              执行评估
            </AppButton>
            {evalResultText && <AppBadge tone="info">{evalResultText}</AppBadge>}
          </div>

          <VirtualizedRulesTable
            rules={visibleRules}
            onReviewRule={(assertionUid, action) => void handleReviewRule(assertionUid, action)}
          />

          {isLiveMode && (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-3 shrink-0">
              <div className="bg-canvas border border-nw-line rounded-[12px] p-3.5 flex flex-col gap-2.5">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-[13px] font-semibold text-nw-ink">可执行本体流程校验（零 LLM 确定性求值）</span>
                  <span className="text-[11px] text-nw-muted">
                    模块 {ontologyModules.length} · 流程 {ontologyProcesses.length} · AST 规则 {executableRules.length}
                  </span>
                </div>
                <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
                  <AppInput
                    value={verifyProcessCode}
                    onChange={(e) => setVerifyProcessCode(e.target.value)}
                    placeholder="process_code"
                  />
                  <AppInput
                    value={verifyStage}
                    onChange={(e) => setVerifyStage(e.target.value)}
                    placeholder="current_stage（可选）"
                  />
                  <AppInput
                    value={verifyAction}
                    onChange={(e) => setVerifyAction(e.target.value)}
                    placeholder="proposed_action"
                  />
                </div>
                <div className="flex items-center gap-2">
                  <AppInput
                    value={verifyFactsJson}
                    onChange={(e) => setVerifyFactsJson(e.target.value)}
                    placeholder='事实 JSON，例如 {"days_since_change": 18}'
                    className="flex-1"
                  />
                  <AppButton
                    size="sm"
                    onClick={() => {
                      void (async () => {
                        if (!verifyProcessCode.trim() || !verifyAction.trim()) {
                          pushToast('请填写 process_code 与 proposed_action', 'warning');
                          return;
                        }
                        try {
                          const parsedFacts = JSON.parse(verifyFactsJson || '{}') as Record<string, unknown>;
                          const res = await kbApi.verifyOntologyProcess(kbId, {
                            process_code: verifyProcessCode.trim(),
                            proposed_action: verifyAction.trim(),
                            current_stage: verifyStage.trim() || undefined,
                            facts: parsedFacts,
                          });
                          setVerifyResult(res);
                          setLocalRefreshTick((t) => t + 1);
                          pushToast(`确定性裁决：${String(res.verdict ?? 'VERIFIED')}`, 'success');
                        } catch (err) {
                          pushToast(`流程校验失败：${formatApiError(err)}`, 'danger');
                        }
                      })();
                    }}
                  >
                    运行校验
                  </AppButton>
                </div>
                {verifyResult && (
                  <div className="text-[12px] bg-surface-subtle border border-nw-line rounded-[8px] px-3 py-2 text-nw-body">
                    裁决：<strong>{String(verifyResult.verdict ?? '')}</strong>（档位 {String(verifyResult.enforcement_mode ?? '')} · audit_id=
                    {String(verifyResult.audit_id ?? '')}）
                  </div>
                )}
              </div>

              <div className="bg-canvas border border-nw-line rounded-[12px] p-3.5 flex flex-col gap-2">
                <div className="flex items-center justify-between">
                  <span className="text-[13px] font-semibold text-nw-ink">审计轨迹与异议纠偏队列</span>
                  <span className="text-[11px] text-nw-muted">{ontologyAudits.length} 条记录</span>
                </div>
                <div className="max-h-[140px] overflow-y-auto flex flex-col gap-1.5">
                  {ontologyAudits.length === 0 ? (
                    <span className="text-[12px] text-nw-muted">暂无确定性流程校验审计记录。</span>
                  ) : (
                    ontologyAudits.slice(0, 6).map((au) => {
                      const auditId = String(au.audit_id ?? au.audit_uid ?? '');
                      const disputeStatus = String(au.dispute_status ?? 'NONE');
                      return (
                        <div key={auditId} className="flex items-center justify-between gap-2 text-[12px] border border-nw-line rounded-[8px] px-2.5 py-1.5">
                          <div className="min-w-0 truncate">
                            <span className="font-medium text-nw-ink">{String(au.process_code ?? '')}</span>
                            <span className="text-nw-muted"> · {String(au.verdict ?? '')} · {disputeStatus}</span>
                          </div>
                          {disputeStatus === 'NONE' && (
                            <AppButton
                              variant="outline"
                              size="sm"
                              onClick={() => {
                                void (async () => {
                                  try {
                                    await kbApi.disputeOntologyAudit(kbId, auditId, { reason: '控制台人工复核上报异议' });
                                    setLocalRefreshTick((t) => t + 1);
                                    pushToast('已登记审计异议单（未直接改写线上本体）', 'success');
                                  } catch (err) {
                                    pushToast(`上报异议失败：${formatApiError(err)}`, 'danger');
                                  }
                                })();
                              }}
                            >
                              上报异议
                            </AppButton>
                          )}
                        </div>
                      );
                    })
                  )}
                </div>
              </div>
            </div>
          )}
        </div>
      </div>
    );
  }

  if (activeTab === 'lexicon') {
    const dynamicDimensions = Array.from(
      new Set([
        ...tags.map((t) => t.dimension).filter(Boolean),
        ...Object.keys(DIMENSION_META),
      ]),
    );
    const effectiveActiveDim = activeDim === 'all' || dynamicDimensions.includes(activeDim) ? activeDim : 'all';
    const filteredTags = tags.filter((t) => {
      if (effectiveActiveDim !== 'all' && t.dimension !== effectiveActiveDim) return false;
      if (tagSearch.trim()) {
        const q = tagSearch.trim().toLowerCase();
        return t.canonicalName.toLowerCase().includes(q) || t.aliases.some((a) => a.toLowerCase().includes(q));
      }
      return true;
    });
    const editDimOptions = Array.from(
      new Set([...dynamicDimensions, ...(tagDimInput ? [tagDimInput] : [])]),
    ).map((d) => ({
      value: d,
      label: getDimensionMeta(d).label,
    }));

    return (
      <div className="flex-1 min-h-0 flex flex-col overflow-hidden px-3.5 py-3.5 sm:px-6 sm:py-4 gap-3.5 sm:gap-4">
        {renderLoadErrorBanner()}
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-2.5 sm:gap-3.5 shrink-0">
          {(() => {
            const candidateCount = isLiveMode ? candidates.length : 12;
            const aliasSeen = new Set<string>();
            let conflictCount = 0;
            for (const t of tags) {
              for (const a of t.aliases) {
                if (aliasSeen.has(a)) conflictCount += 1;
                aliasSeen.add(a);
              }
            }
            return [
              { label: '标准标签总数', value: String(tags.length), cls: 'text-nw-ink' },
              { label: '待审核候选词', value: String(candidateCount), cls: 'text-nw-accent' },
              { label: '疑似冲突项', value: String(isLiveMode ? conflictCount : 2), cls: 'text-semantic-warning-ink' },
              { label: '生效同义词组', value: String(tags.reduce((s, t) => s + t.aliases.length, 0)), cls: 'text-semantic-success-ink' },
            ];
          })().map((k) => (
            <div key={k.label} className="bg-canvas border border-nw-line rounded-[10px] px-[18px] py-3.5 flex flex-col gap-1">
              <span className="text-[12px] font-medium text-nw-muted">{k.label}</span>
              <span className={cn('text-[22px] font-semibold tabular-nums', k.cls)}>{k.value}</span>
            </div>
          ))}
        </div>

        <div className="flex-1 min-h-0 flex flex-col lg:flex-row gap-3 sm:gap-4 overflow-hidden">
          {/* 移动端横向维度筛选条 */}
          <div className="lg:hidden shrink-0 flex items-center gap-1.5 overflow-x-auto no-scrollbar">
            <button
              type="button"
              onClick={() => setActiveDim('all')}
              className={cn(
                'h-7 px-2.5 rounded-full text-[12px] whitespace-nowrap shrink-0 border transition-colors',
                effectiveActiveDim === 'all'
                  ? 'border-border-accent-soft bg-nw-soft text-nw-type-accent font-medium'
                  : 'border-nw-line bg-canvas text-nw-body',
              )}
            >
              全部 ({tags.length})
            </button>
            {dynamicDimensions.map((dim) => (
              <button
                key={dim}
                type="button"
                onClick={() => setActiveDim(dim)}
                className={cn(
                  'h-7 px-2.5 rounded-full text-[12px] whitespace-nowrap shrink-0 border transition-colors',
                  effectiveActiveDim === dim
                    ? 'border-border-accent-soft bg-nw-soft text-nw-type-accent font-medium'
                    : 'border-nw-line bg-canvas text-nw-body',
                )}
              >
                {getDimensionMeta(dim).label} ({tags.filter((t) => t.dimension === dim).length})
              </button>
            ))}
          </div>

          <aside className="hidden lg:flex w-[220px] shrink-0 bg-canvas border border-nw-line rounded-[12px] p-3 flex-col gap-1 overflow-y-auto">
            <span className="text-[12px] font-semibold text-nw-muted px-2 pb-1">按分类维度筛选</span>
            <button
              type="button"
              onClick={() => setActiveDim('all')}
              className={cn(
                'h-8 px-2.5 rounded-[8px] flex items-center justify-between text-[13px]',
                effectiveActiveDim === 'all' ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
              )}
            >
              <span>全部维度</span>
              <span className="text-[12px] tabular-nums">{tags.length}</span>
            </button>
            {dynamicDimensions.map((dim) => (
              <button
                key={dim}
                type="button"
                onClick={() => setActiveDim(dim)}
                className={cn(
                  'h-8 px-2.5 rounded-[8px] flex items-center justify-between text-[13px]',
                  effectiveActiveDim === dim ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
                )}
              >
                <span className="truncate">{getDimensionMeta(dim).label}</span>
                <span className="text-[12px] text-nw-muted tabular-nums">{tags.filter((t) => t.dimension === dim).length}</span>
              </button>
            ))}
          </aside>

          <div className="flex-1 min-w-0 flex flex-col gap-3 overflow-hidden">
            <div className="flex flex-wrap items-center justify-between gap-2.5 shrink-0">
              <SearchInput value={tagSearch} onChange={setTagSearch} placeholder="搜索标准标签或别名..." className="w-full sm:w-[260px]" />
              <div className="flex flex-wrap items-center gap-2">
                <AppButton
                  variant="outline"
                  size="sm"
                  disabled={!isLiveMode}
                  title={!isLiveMode ? '演示模式不支持导入真实词包' : undefined}
                  onClick={() => {
                    setImportErrors([]);
                    setImportGeneralError('');
                    setImportOpen(true);
                  }}
                >
                  <Upload className="w-3.5 h-3.5" strokeWidth={1.75} />
                  导入词包
                </AppButton>
                <AppButton
                  variant="outline"
                  size="sm"
                  disabled={!isLiveMode}
                  title={!isLiveMode ? '演示模式不支持导出真实词包' : undefined}
                  onClick={() => setExportOpen(true)}
                >
                  <Download className="w-3.5 h-3.5" strokeWidth={1.75} />
                  导出词包
                </AppButton>
                <AppButton variant="outline" size="sm" onClick={() => void handleBootstrapLexicon()}>
                  <Sparkles className="w-3.5 h-3.5" strokeWidth={1.75} />
                  文档自动发现
                </AppButton>
              </div>
            </div>

            <VirtualizedLexiconTable tags={filteredTags} onEditTag={openEditTag} />

            {isLiveMode && (
              <section
                aria-label="待审候选同义词"
                className="shrink-0 bg-canvas border border-nw-line rounded-[12px] p-3.5 flex flex-col gap-2.5 max-h-[240px] overflow-hidden"
              >
                <div className="flex items-center justify-between gap-2 flex-wrap shrink-0">
                  <div className="flex items-center gap-2">
                    <h3 className="text-[13px] font-semibold text-nw-ink">待审候选同义词</h3>
                    <AppBadge tone={candidates.length > 0 ? 'info' : 'neutral'}>
                      {candidates.length} 条待审
                    </AppBadge>
                  </div>
                  <span className="text-[11px] text-nw-muted">
                    审核转正后即刻查询生效，驳回词写入负例指纹不复发
                  </span>
                </div>
                {candidates.length === 0 ? (
                  <p className="text-[12px] text-nw-muted py-1">
                    当前暂无待审候选同义词（文档发布后系统会在后台自动抽取术语与缩略语候选）。
                  </p>
                ) : (
                  <div className="overflow-auto scrollbar-thin">
                    <table className="w-full min-w-[540px] border-collapse">
                      <thead>
                        <tr className="h-8 bg-surface-subtle border-b border-nw-line text-left">
                          <th scope="col" className="px-3 text-[11px] font-semibold text-nw-muted">规范词</th>
                          <th scope="col" className="px-3 text-[11px] font-semibold text-nw-muted">分类维度</th>
                          <th scope="col" className="px-3 text-[11px] font-semibold text-nw-muted">候选同义词 / 简称</th>
                          <th scope="col" className="px-3 text-[11px] font-semibold text-nw-muted">频次</th>
                          <th scope="col" className="px-3 text-[11px] font-semibold text-nw-muted">审核操作</th>
                        </tr>
                      </thead>
                      <tbody>
                        {candidates.map((cand) => {
                          const busy = reviewingCandidateUid === cand.concept_uid;
                          return (
                            <tr key={cand.concept_uid} className="h-10 border-b border-border-row last:border-b-0">
                              <td className="px-3 text-[12px] font-medium text-nw-ink whitespace-nowrap">
                                {cand.canonical_name}
                                {cand.description && (
                                  <span className="block text-[11px] font-normal text-nw-muted truncate max-w-[200px]">
                                    {cand.description}
                                  </span>
                                )}
                              </td>
                              <td className="px-3 whitespace-nowrap">
                                <AppBadge tone="neutral" dense>{getDimensionMeta(cand.dimension).label}</AppBadge>
                              </td>
                              <td className="px-3 text-[12px] text-nw-body">
                                {cand.aliases.join('，') || '—'}
                              </td>
                              <td className="px-3 text-[12px] text-nw-muted tabular-nums whitespace-nowrap">
                                {cand.doc_freq} 篇
                              </td>
                              <td className="px-3 whitespace-nowrap">
                                <div className="flex items-center gap-2.5">
                                  <AppButton
                                    variant="link"
                                    disabled={busy}
                                    className="text-[12px]"
                                    onClick={() => void handleReviewCandidate(cand, 'APPROVE')}
                                  >
                                    通过
                                  </AppButton>
                                  <AppButton
                                    variant="link"
                                    disabled={busy}
                                    className="text-[12px] text-semantic-danger-ink"
                                    onClick={() => void handleReviewCandidate(cand, 'REJECT')}
                                  >
                                    驳回
                                  </AppButton>
                                </div>
                              </td>
                            </tr>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                )}
              </section>
            )}
          </div>
        </div>

        {/* PR24 导入词库包弹窗 */}
        <AppDialog
          open={importOpen}
          onOpenChange={(open) => {
            setImportOpen(open);
            if (!open) {
              setImportErrors([]);
              setImportGeneralError('');
            }
          }}
          title="导入词库包（YAML / CSV）"
          description="幂等批量导入分类标签维度与同义词定义；如存在格式错误或 Spec-Diff Veto 规格冲突，将整批回滚并逐行提示。"
          width="lg"
          footer={
            <>
              <AppButton variant="outline" size="sm" onClick={() => setImportOpen(false)}>
                取消
              </AppButton>
              <AppButton
                variant="primary"
                size="sm"
                disabled={importingPackage || !importContent.trim() || !isLiveMode}
                onClick={() => void handleImportLexiconPackage()}
              >
                {importingPackage ? '导入校验中...' : '确认导入'}
              </AppButton>
            </>
          }
        >
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div className="flex flex-col gap-1.5">
              <span className="text-[12px] font-medium text-nw-body">词包格式</span>
              <AppSelect
                value={importFormat}
                onValueChange={(v) => setImportFormat(v === 'csv' ? 'csv' : 'yaml')}
                options={[
                  { value: 'yaml', label: 'YAML (.yaml / .yml)' },
                  { value: 'csv', label: 'CSV (.csv)' },
                ]}
                ariaLabel="词包格式"
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <label htmlFor="lexicon-package-file" className="text-[12px] font-medium text-nw-body">
                从本地文件载入（可选）
              </label>
              <input
                id="lexicon-package-file"
                type="file"
                accept=".yaml,.yml,.csv,.txt"
                onChange={(e) => void handleImportPackageFileChange(e.target.files?.[0] ?? null)}
                className="h-9 w-full text-[12px] text-nw-body file:mr-2 file:h-7 file:px-2.5 file:rounded-[6px] file:border file:border-border-control file:bg-surface-subtle file:text-[12px] file:text-nw-ink"
              />
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <label htmlFor="lexicon-package-content" className="text-[12px] font-medium text-nw-body">
              词包内容（{importFormat.toUpperCase()}）
            </label>
            <textarea
              id="lexicon-package-content"
              rows={8}
              value={importContent}
              onChange={(e) => {
                setImportContent(e.target.value);
                if (importErrors.length > 0) setImportErrors([]);
                if (importGeneralError) setImportGeneralError('');
              }}
              placeholder={
                importFormat === 'yaml'
                  ? 'dimensions:\n  - dimension: voltage_level\n    tags:\n      - canonical_name: 110kV\n        aliases: [110千伏]'
                  : 'dimension,canonical_name,aliases,description\nvoltage_level,110kV,110千伏,高压等级'
              }
              className="w-full rounded-[8px] border border-border-control bg-canvas px-3 py-2 font-mono text-[12px] text-nw-ink placeholder:text-nw-placeholder focus:border-nw-accent focus:outline-none focus:shadow-[0_0_0_2px_#EAF1FF]"
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <label htmlFor="lexicon-inherited-kbs" className="text-[12px] font-medium text-nw-body">
              只读继承公共模板库 ID（可选，逗号分隔）
            </label>
            <AppInput
              id="lexicon-inherited-kbs"
              value={importInheritedKbs}
              onChange={(e) => setImportInheritedKbs(e.target.value)}
              placeholder="例如：tenant-public-template"
            />
          </div>

          {(importErrors.length > 0 || importGeneralError) && (
            <div
              role="alert"
              className="rounded-[10px] bg-semantic-danger-bg border border-semantic-danger-border p-3 flex flex-col gap-1.5 text-[12px] text-semantic-danger-ink"
            >
              <div className="font-semibold">词包校验失败，整批已原子回滚：</div>
              {importGeneralError && <div>{importGeneralError}</div>}
              {importErrors.length > 0 && (
                <ul className="list-disc pl-4 flex flex-col gap-1 max-h-[140px] overflow-y-auto">
                  {importErrors.map((err, idx) => (
                    <li key={`${err.line}-${err.field}-${idx}`}>
                      {err.line > 0 ? `第 ${err.line} 行` : '校验项'}
                      {err.field ? ` · ${err.field}` : ''}：{err.reason}
                    </li>
                  ))}
                </ul>
              )}
            </div>
          )}
        </AppDialog>

        {/* PR24 导出词库包弹窗 */}
        <AppDialog
          open={exportOpen}
          onOpenChange={setExportOpen}
          title="导出词库包"
          description="导出当前知识库的分类维度标签与受控同义词包，可直接迁移导入其他知识库。"
          width="sm"
          footer={
            <>
              <AppButton variant="outline" size="sm" onClick={() => setExportOpen(false)}>
                取消
              </AppButton>
              <AppButton
                variant="primary"
                size="sm"
                disabled={exportingPackage || !isLiveMode}
                onClick={() => void handleExportLexiconPackage()}
              >
                {exportingPackage ? '导出中...' : '导出并下载'}
              </AppButton>
            </>
          }
        >
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">导出格式</span>
            <AppSelect
              value={exportFormat}
              onValueChange={(v) => setExportFormat(v === 'csv' ? 'csv' : 'yaml')}
              options={[
                { value: 'yaml', label: 'YAML (.yaml)' },
                { value: 'csv', label: 'CSV (.csv)' },
              ]}
              ariaLabel="导出格式"
            />
          </div>
          <div className="flex items-center justify-between gap-3 p-3 rounded-[10px] bg-surface-subtle border border-nw-line">
            <div className="flex flex-col">
              <span className="text-[13px] font-medium text-nw-ink">包含继承的公共模板词条</span>
              <span className="text-[12px] text-nw-muted">默认仅导出当前知识库自有定义</span>
            </div>
            <AppSwitch
              checked={exportIncludeInherited}
              onCheckedChange={setExportIncludeInherited}
              ariaLabel="包含继承的公共模板词条"
            />
          </div>
        </AppDialog>

        {/* 03.07 编辑标准标签弹窗 */}
        <AppDialog
          open={Boolean(editingTag)}
          onOpenChange={(open) => {
            if (!open) setEditingTag(null);
          }}
          title="编辑标准标签"
          width="md"
          footer={
            <div className="w-full flex items-center justify-between">
              <AppButton
                variant="danger"
                size="sm"
                onClick={() => {
                  if (editingTag) void handleDeleteTag(editingTag.id);
                }}
              >
                <Trash2 className="w-3.5 h-3.5" strokeWidth={1.75} />
                删除标签
              </AppButton>
              <div className="flex items-center gap-2">
                <AppButton variant="outline" size="sm" onClick={() => setEditingTag(null)}>
                  取消
                </AppButton>
                <AppButton variant="primary" size="sm" onClick={() => void handleSaveTag()}>
                  保存修改
                </AppButton>
              </div>
            </div>
          }
        >
          <div className="flex flex-col gap-1.5">
            <label htmlFor="tag-canonical-input" className="text-[12px] font-medium text-nw-body">标签名称</label>
            <AppInput id="tag-canonical-input" value={tagNameInput} onChange={(e) => setTagNameInput(e.target.value)} />
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">分类维度</span>
            <AppSelect
              value={tagDimInput}
              onValueChange={(v) => setTagDimInput(v)}
              options={editDimOptions}
              ariaLabel="分类维度"
            />
          </div>
          <div className="flex flex-col gap-1.5">
            <label htmlFor="tag-aliases-input" className="text-[12px] font-medium text-nw-body">同义词与简称（逗号分隔）</label>
            <AppInput id="tag-aliases-input" value={tagAliasInput} onChange={(e) => setTagAliasInput(e.target.value)} />
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">适用范围</span>
            <AppSelect
              value={tagScopeInput}
              onValueChange={setTagScopeInput}
              options={[
                { value: '全部知识库', label: '全部知识库' },
                { value: '企业制度与合规库', label: '企业制度与合规库' },
                { value: '数据治理与质量', label: '数据治理与质量' },
              ]}
              ariaLabel="适用范围"
            />
          </div>
        </AppDialog>
      </div>
    );
  }

  if (activeTab === 'versions') {
    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-3.5 py-4 sm:px-6 sm:py-5 flex flex-col gap-5">
        {renderLoadErrorBanner()}
        <section className="bg-canvas border border-nw-line rounded-[12px] p-5 flex flex-col gap-4">
          <div className="flex items-center justify-between gap-3">
            <h2 className="text-[14px] font-semibold text-nw-ink">
              {isLiveMode ? '当前知识库文档版本与血缘关系' : '标准版本关系：ISO/IEC 27001 信息安全管理体系要求'}
            </h2>
            <AppBadge tone="info">版本链自动校验</AppBadge>
          </div>
          {isLiveMode ? (
            lineageGroups.length === 0 && lineageRelations.length === 0 ? (
              <div className="py-8 text-center text-[13px] text-nw-muted">
                当前知识库暂无文档版本链，可上传文档或点击右上角「登记替代关系」。
              </div>
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
                {lineageGroups.flatMap((g) => g.documents).slice(0, 6).map((d) => {
                  const isAbolished = String(d.lifecycle_status) === 'ABOLISHED';
                  return (
                    <div
                      key={String(d.doc_uid)}
                      className={cn(
                        'p-4 rounded-[10px] border flex flex-col gap-1.5',
                        isAbolished ? 'border-nw-line bg-surface-subtle' : 'border-nw-accent bg-surface-hover',
                      )}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-mono text-[12px] text-nw-type-accent truncate">{String(d.std_code ?? 'DOC')}</span>
                        <AppBadge tone={isAbolished ? 'neutral' : 'success'}>
                          {isAbolished ? '已废止' : `现行 v${Number(d.active_version ?? 1)}`}
                        </AppBadge>
                      </div>
                      <span className="text-[13px] font-semibold text-nw-ink truncate">{String(d.title ?? '')}</span>
                      <span className="text-[12px] text-nw-muted">
                        {d.effective_date ? `生效日期 ${String(d.effective_date)}` : '已纳入版本校验'}
                      </span>
                    </div>
                  );
                })}
              </div>
            )
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-3 gap-4 items-center">
              <div className="p-4 rounded-[10px] border border-nw-line bg-surface-subtle flex flex-col gap-1.5">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-[12px] text-nw-muted">ISO/IEC 27001-2013</span>
                  <AppBadge tone="neutral">已废止</AppBadge>
                </div>
                <span className="text-[13px] font-semibold text-nw-body">信息安全管理体系要求（旧版）</span>
                <span className="text-[12px] text-nw-muted tabular-nums">118 切片 历史归档</span>
              </div>

              <div className="p-4 rounded-[10px] border-2 border-nw-accent bg-surface-hover flex flex-col gap-1.5">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-[12px] text-nw-type-accent">ISO/IEC 27001-2022</span>
                  <AppBadge tone="success">现行有效 v4</AppBadge>
                </div>
                <span className="text-[13px] font-semibold text-nw-ink">信息安全管理体系要求</span>
                <span className="text-[12px] text-nw-muted tabular-nums">136 切片 4 表（整体替代旧版）</span>
              </div>

              <div className="p-4 rounded-[10px] border border-semantic-warning-border bg-semantic-warning-bg/50 flex flex-col gap-1.5">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-[12px] text-semantic-warning-ink">ENT-AMD-2025-001</span>
                  <AppBadge tone="warning">局部修订</AppBadge>
                </div>
                <span className="text-[13px] font-semibold text-nw-ink">第 6.2 条局部修改单（2025 第 1 号）</span>
                <span className="text-[12px] text-nw-muted tabular-nums">2025-09-01 生效 联动置顶</span>
              </div>
            </div>
          )}
        </section>

        <section className="flex flex-col gap-2.5">
          <h2 className="text-[14px] font-semibold text-nw-ink">已废止标准拦截名单</h2>
          <div className="bg-canvas border border-nw-line rounded-[12px] overflow-x-auto">
            <table className="w-full min-w-[600px] border-collapse">
              <thead>
                <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">被禁止的旧标准文号</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">替代新标准</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">关联说明</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">已拦截次数</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">状态</th>
                  <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">操作</th>
                </tr>
              </thead>
              <tbody>
                {tombstones.length === 0 ? (
                  <tr>
                    <td colSpan={6} className="py-12 text-center text-[13px] text-nw-muted">
                      当前知识库暂无已废止标准拦截记录。
                    </td>
                  </tr>
                ) : (
                  tombstones.map((tm) => (
                  <tr key={tm.id} className="h-12 border-b border-border-row last:border-b-0">
                    <td className="px-4 font-mono text-[12px] font-medium text-nw-ink whitespace-nowrap">{tm.abolishedStdCode}</td>
                    <td className="px-4 font-mono text-[12px] text-nw-type-accent whitespace-nowrap">{tm.replacedByCode}</td>
                    <td className="px-4 text-[12px] text-nw-body">{tm.reasonLabel}</td>
                    <td className="px-4 whitespace-nowrap">
                      {tm.interceptCount > 0 ? <AppBadge tone="warning">已拦截 {tm.interceptCount} 次</AppBadge> : <span className="text-nw-muted">无拦截</span>}
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <AppBadge tone={tm.status === 'active' ? 'success' : 'neutral'}>
                        {tm.status === 'active' ? '拦截生效中' : '已解除'}
                      </AppBadge>
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <AppButton
                        variant="link"
                        className="text-[12px]"
                        onClick={() => void handleDeleteTombstone(tm.id)}
                      >
                        {isLiveMode ? '删除拦截' : tm.status === 'active' ? '解除拦截' : '重新启用'}
                      </AppButton>
                    </td>
                  </tr>
                )))}
              </tbody>
            </table>
          </div>
        </section>

        {/* 03.06 登记替代关系弹窗 */}
        <AppDialog
          open={registerSupersedeOpen}
          onOpenChange={onRegisterSupersedeOpenChange}
          title="登记标准替代关系"
          width="md"
          footer={
            <>
              <AppButton variant="outline" size="sm" onClick={() => onRegisterSupersedeOpenChange(false)}>
                取消
              </AppButton>
              <AppButton variant="primary" size="sm" onClick={() => void handleConfirmSupersede()}>
                确认登记
              </AppButton>
            </>
          }
        >
          <div className="flex flex-col gap-1.5">
            <label htmlFor="old-std-input" className="text-[12px] font-medium text-nw-body">被废止的旧标准文号</label>
            <AppInput id="old-std-input" value={oldStdCode} onChange={(e) => setOldStdCode(e.target.value)} />
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">替代新标准</span>
            <AppSelect
              value={effectiveReplacingDocUid}
              onValueChange={setReplacingDocUid}
              options={documents.map((d) => ({ value: d.docUid, label: d.title }))}
              ariaLabel="替代新标准"
            />
          </div>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
            <div className="flex flex-col gap-1.5">
              <span className="text-[12px] font-medium text-nw-body">关系类型</span>
              <AppSelect
                value={supersedeType}
                onValueChange={(v) => setSupersedeType(v as 'SUPERSEDES' | 'AMENDS')}
                options={[
                  { value: 'SUPERSEDES', label: '整体替代' },
                  { value: 'AMENDS', label: '局部修订' },
                ]}
                ariaLabel="关系类型"
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <label htmlFor="supersede-date" className="text-[12px] font-medium text-nw-body">生效日期</label>
              <AppInput id="supersede-date" value={supersedeDate} onChange={(e) => setSupersedeDate(e.target.value)} />
            </div>
          </div>
          <div className="flex items-center justify-between gap-3 p-3 rounded-[10px] bg-surface-subtle border border-nw-line">
            <div className="flex flex-col">
              <span className="text-[13px] font-medium text-nw-ink">同步废止关联修订单</span>
              <span className="text-[12px] text-nw-muted">将旧版附属局部修订单一并标记为已废止</span>
            </div>
            <AppSwitch checked={cascadeAmend} onCheckedChange={setCascadeAmend} ariaLabel="同步废止关联修订单" />
          </div>
          <div className="flex items-center justify-between gap-3 p-3 rounded-[10px] bg-surface-subtle border border-nw-line">
            <div className="flex flex-col">
              <span className="text-[13px] font-medium text-nw-ink">禁止旧版再次入库</span>
              <span className="text-[12px] text-nw-muted">后续重复上传旧版文件时自动拦截并提示</span>
            </div>
            <AppSwitch checked={blockReingest} onCheckedChange={setBlockReingest} ariaLabel="禁止旧版再次入库" />
          </div>
        </AppDialog>
      </div>
    );
  }

  // 03.01 本体图谱 + 03.03 新建本体关系抽屉
  const filteredConcepts = concepts.filter((c) => !graphSearch.trim() || c.label.includes(graphSearch.trim()));
  const visibleEdges = edges.filter((e) => graphFilter === 'all' || e.kind === graphFilter);

  return (
    <div className="flex-1 min-h-0 flex flex-col lg:flex-row overflow-y-auto lg:overflow-hidden">
      <div className="flex-1 min-w-0 bg-page-bg p-3.5 sm:p-5 flex flex-col gap-3 lg:overflow-hidden">
        {renderLoadErrorBanner()}
        <div className="flex flex-wrap items-center justify-between gap-2.5 shrink-0">
          <div className="flex flex-wrap items-center gap-2 w-full sm:w-auto">
            <SearchInput value={graphSearch} onChange={setGraphSearch} placeholder="定位概念或条款..." className="w-full sm:w-[220px]" />
            <div className="inline-flex items-center h-8 p-0.5 rounded-[8px] bg-surface-muted border border-nw-line overflow-x-auto no-scrollbar max-w-full">
              {(
                [
                  ['all', '全部'],
                  ['apply', '适用'],
                  ['amend', '修订'],
                  ['cite', '引用'],
                ] as const
              ).map(([k, label]) => (
                <button
                  key={k}
                  type="button"
                  onClick={() => setGraphFilter(k)}
                  className={cn(
                    'h-7 px-3 rounded-[6px] text-[12px] font-medium transition-colors',
                    graphFilter === k ? 'bg-canvas text-nw-ink' : 'text-nw-muted',
                  )}
                >
                  {label}
                </button>
              ))}
            </div>
          </div>
          <div className="flex items-center gap-2">
            <AppButton variant="outline" size="sm" onClick={() => setCreateConceptOpen(true)}>
              <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
              新增概念
            </AppButton>
            <div className="inline-flex items-center border border-border-control rounded-[8px] h-8 px-1 gap-1 bg-canvas">
              <button type="button" aria-label="缩小图谱" onClick={() => setGraphZoom((z) => Math.max(80, z - 10))} className="w-6 h-6 inline-flex items-center justify-center">
                <Minus className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
              <span className="text-[12px] tabular-nums w-10 text-center">{graphZoom}%</span>
              <button type="button" aria-label="放大图谱" onClick={() => setGraphZoom((z) => Math.min(130, z + 10))} className="w-6 h-6 inline-flex items-center justify-center">
                <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
            </div>
          </div>
        </div>

        <div className="flex-1 min-h-[320px] sm:min-h-[400px] rounded-[12px] border border-nw-line bg-canvas overflow-auto scrollbar-thin relative p-4 sm:p-6">
          <div
            style={{ transform: `scale(${graphZoom / 100})`, transformOrigin: 'top left' }}
            className="relative w-[760px] h-[440px]"
          >
            <svg className="absolute inset-0 w-full h-full pointer-events-none" viewBox="0 0 760 440">
              {visibleEdges.map((edge) => {
                const src = conceptByUid.get(edge.sourceUid);
                const dst = conceptByUid.get(edge.targetUid);
                if (!src || !dst) return null;
                const x1 = src.position.x + 92;
                const y1 = src.position.y + 38;
                const x2 = dst.position.x + 92;
                const y2 = dst.position.y + 38;
                const color =
                  edge.kind === 'apply' ? '#2264E5' : edge.kind === 'amend' ? '#B45309' : edge.kind === 'cite' ? '#7050D8' : '#65758C';
                return (
                  <g key={edge.id}>
                    <line x1={x1} y1={y1} x2={x2} y2={y2} stroke={color} strokeWidth="2" />
                    <rect x={(x1 + x2) / 2 - 32} y={(y1 + y2) / 2 - 11} width="64" height="22" rx="6" fill="#FFFFFF" stroke={color} strokeWidth="1" />
                    <text x={(x1 + x2) / 2} y={(y1 + y2) / 2 + 4} textAnchor="middle" fill={color} fontSize="11" fontWeight="500">
                      {edge.label}
                    </text>
                  </g>
                );
              })}
            </svg>

            {filteredConcepts.map((node) => {
              const selected = node.conceptUid === selectedConceptUid;
              return (
                <button
                  key={node.conceptUid}
                  type="button"
                  onClick={() => setSelectedConceptUid(node.conceptUid)}
                  style={{ left: node.position.x, top: node.position.y }}
                  className={cn(
                    'absolute w-[184px] p-3.5 rounded-[10px] border text-left transition-colors bg-canvas shadow-[0_2px_8px_rgba(16,31,69,0.04)] flex flex-col gap-1',
                    selected
                      ? 'border-2 border-nw-accent bg-surface-hover'
                      : node.tone === 'warning'
                        ? 'border-semantic-warning-border bg-semantic-warning-bg/35'
                        : node.tone === 'violet'
                          ? 'border-semantic-violet-border bg-semantic-violet-bg/35'
                          : 'border-nw-line [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover',
                  )}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-[13px] font-semibold text-nw-ink truncate">{node.label}</span>
                    <AppBadge
                      dense
                      tone={node.tone === 'primary' ? 'info' : node.tone === 'warning' ? 'warning' : node.tone === 'violet' ? 'violet' : 'neutral'}
                    >
                      {node.category}
                    </AppBadge>
                  </div>
                  <span className="text-[11px] text-nw-muted truncate">{node.subtitle}</span>
                </button>
              );
            })}
          </div>
        </div>
      </div>

      {selectedConcept && (
        <aside className="w-full lg:w-[312px] shrink-0 bg-canvas border-t lg:border-t-0 lg:border-l border-nw-line p-4 sm:p-5 flex flex-col gap-4 lg:overflow-y-auto scrollbar-thin">
          <div className="flex items-start justify-between gap-2">
            <div className="min-w-0">
              <h2 className="text-[16px] font-semibold text-nw-ink truncate">{selectedConcept.label}</h2>
              <span className="text-[12px] text-nw-muted">{selectedConcept.category}</span>
            </div>
            <AppBadge tone={selectedConcept.reviewStatus === 'APPROVED' ? 'success' : 'info'}>
              {selectedConcept.reviewStatus === 'APPROVED' ? '已生效' : '待审核'}
            </AppBadge>
          </div>

          <div className="p-3.5 rounded-[10px] bg-surface-subtle border border-nw-line flex flex-col gap-2">
            <span className="text-[12px] font-semibold text-nw-ink">概念属性</span>
            {Object.entries(selectedConcept.attributes).length === 0 ? (
              <span className="text-[12px] text-nw-muted">暂无扩展属性</span>
            ) : (
              Object.entries(selectedConcept.attributes).map(([k, v]) => (
                <div key={k} className="flex items-center justify-between gap-2 text-[12px]">
                  <span className="text-nw-muted">{k}</span>
                  <span className="font-medium text-nw-ink truncate">{String(v)}</span>
                </div>
              ))
            )}
          </div>

          <div className="flex flex-col gap-2">
            <span className="text-[12px] font-semibold text-nw-ink">同义词与简称</span>
            <div className="flex flex-wrap gap-1.5">
              {selectedConcept.aliases.length > 0 ? (
                selectedConcept.aliases.map((a) => <AppBadge key={a} tone="neutral">{a}</AppBadge>)
              ) : (
                <span className="text-[12px] text-nw-muted">暂无别名</span>
              )}
            </div>
          </div>

          <div className="mt-auto pt-3 border-t border-nw-line flex gap-2">
            <AppButton variant="primary" size="sm" className="flex-1" onClick={() => onCreateRelationOpenChange(true)}>
              新增关系
            </AppButton>
          </div>
        </aside>
      )}

      {/* 03.03 新建本体关系抽屉 */}
      <AppSheet
        open={createRelationOpen}
        onOpenChange={onCreateRelationOpenChange}
        title="新建本体关系"
        width="sm"
        footer={
          <>
            <AppButton variant="outline" size="sm" onClick={() => onCreateRelationOpenChange(false)}>
              取消
            </AppButton>
            <AppButton variant="primary" size="sm" onClick={() => void handleCreateRelation()}>
              提交审核
            </AppButton>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <label htmlFor="rel-subject" className="text-[12px] font-medium text-nw-body">主体节点</label>
          <AppInput id="rel-subject" value={relSubject} onChange={(e) => setRelSubject(e.target.value)} />
        </div>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">关系类型</span>
            <AppSelect
              value={relType}
              onValueChange={setRelType}
              options={[
                { value: 'APPLIES_TO', label: '适用于' },
                { value: 'AMENDS', label: '修订' },
                { value: 'EXCLUDES', label: '排除' },
              ]}
              ariaLabel="关系类型"
            />
          </div>
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">目标概念</span>
            <AppSelect
              value={relTarget}
              onValueChange={setRelTarget}
              options={concepts.map((c) => ({ value: c.conceptUid, label: c.label }))}
              ariaLabel="目标概念"
            />
          </div>
        </div>

        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between">
            <span className="text-[12px] font-medium text-nw-body">适用前提条件（需同时满足）</span>
            <AppButton
              variant="outline"
              size="sm"
              className="h-7 text-[12px]"
              onClick={() => setRelConditions((prev) => [...prev, { key: '部署模式', op: 'eq', val: '生产环境' }])}
            >
              <Plus className="w-3 h-3" strokeWidth={1.75} />
              添加条件
            </AppButton>
          </div>
          {relConditions.map((c, idx) => (
            <div key={idx} className="grid grid-cols-[1fr_74px_1fr_28px] gap-2 items-center">
              <AppInput
                compact
                value={c.key}
                onChange={(e) => setRelConditions((prev) => prev.map((row, i) => (i === idx ? { ...row, key: e.target.value } : row)))}
              />
              <AppSelect
                compact
                value={c.op}
                onValueChange={(v) => setRelConditions((prev) => prev.map((row, i) => (i === idx ? { ...row, op: v } : row)))}
                options={[{ value: 'eq', label: '等于' }, { value: 'gt', label: '大于' }]}
                ariaLabel="比较运算"
              />
              <AppInput
                compact
                value={c.val}
                onChange={(e) => setRelConditions((prev) => prev.map((row, i) => (i === idx ? { ...row, val: e.target.value } : row)))}
              />
              <button
                type="button"
                aria-label="删除条件"
                onClick={() => setRelConditions((prev) => prev.filter((_, i) => i !== idx))}
                className="h-7 w-7 rounded-[6px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-semantic-danger-bg [@media(hover:hover)_and_(pointer:fine)]:hover:text-semantic-danger-ink"
              >
                <Trash2 className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
            </div>
          ))}
        </div>

        <div className="flex flex-col gap-2">
          <div className="flex items-center justify-between">
            <span className="text-[12px] font-medium text-nw-body">例外排除条件（满足即排除）</span>
            <AppButton
              variant="outline"
              size="sm"
              className="h-7 text-[12px]"
              onClick={() => setRelExceptions((prev) => [...prev, { key: '场景', op: 'eq', val: '测试环境' }])}
            >
              <Plus className="w-3 h-3" strokeWidth={1.75} />
              添加例外
            </AppButton>
          </div>
          {relExceptions.map((c, idx) => (
            <div key={idx} className="grid grid-cols-[1fr_74px_1fr_28px] gap-2 items-center">
              <AppInput
                compact
                value={c.key}
                onChange={(e) => setRelExceptions((prev) => prev.map((row, i) => (i === idx ? { ...row, key: e.target.value } : row)))}
              />
              <AppSelect
                compact
                value={c.op}
                onValueChange={(v) => setRelExceptions((prev) => prev.map((row, i) => (i === idx ? { ...row, op: v } : row)))}
                options={[{ value: 'eq', label: '等于' }, { value: 'ne', label: '不等于' }]}
                ariaLabel="例外运算"
              />
              <AppInput
                compact
                value={c.val}
                onChange={(e) => setRelExceptions((prev) => prev.map((row, i) => (i === idx ? { ...row, val: e.target.value } : row)))}
              />
              <button
                type="button"
                aria-label="删除例外"
                onClick={() => setRelExceptions((prev) => prev.filter((_, i) => i !== idx))}
                className="h-7 w-7 rounded-[6px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:bg-semantic-danger-bg [@media(hover:hover)_and_(pointer:fine)]:hover:text-semantic-danger-ink"
              >
                <Trash2 className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
            </div>
          ))}
        </div>

        <div className="flex flex-col gap-1.5">
          <label htmlFor="rel-effective" className="text-[12px] font-medium text-nw-body">生效日期</label>
          <AppInput id="rel-effective" value={relEffective} onChange={(e) => setRelEffective(e.target.value)} />
        </div>
        <div className="flex flex-col gap-1.5">
          <label htmlFor="rel-source" className="text-[12px] font-medium text-nw-body">原文出处</label>
          <AppInput id="rel-source" value={relSource} onChange={(e) => setRelSource(e.target.value)} />
        </div>
      </AppSheet>

      <AppDialog
        open={createConceptOpen}
        onOpenChange={setCreateConceptOpen}
        title="新增受控本体概念"
        width="sm"
        footer={
          <>
            <AppButton variant="outline" size="sm" onClick={() => setCreateConceptOpen(false)}>
              取消
            </AppButton>
            <AppButton variant="primary" size="sm" onClick={() => void handleCreateConcept()}>
              创建概念
            </AppButton>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <label htmlFor="new-concept-code" className="text-[12px] font-medium text-nw-body">概念编码（英文标识）</label>
          <AppInput
            id="new-concept-code"
            value={newConceptCode}
            onChange={(e) => setNewConceptCode(e.target.value)}
            placeholder="例如：data_export_control"
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <label htmlFor="new-concept-label" className="text-[12px] font-medium text-nw-body">概念规范名称</label>
          <AppInput
            id="new-concept-label"
            value={newConceptLabel}
            onChange={(e) => setNewConceptLabel(e.target.value)}
            placeholder="例如：敏感数据导出控制"
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <span className="text-[12px] font-medium text-nw-body">父级概念（可选）</span>
          <AppSelect
            value={newConceptParent}
            onValueChange={setNewConceptParent}
            options={[
              { value: 'none', label: '无（顶级概念）' },
              ...concepts.map((c) => ({ value: c.conceptUid, label: c.label })),
            ]}
            ariaLabel="父级概念"
          />
        </div>
      </AppDialog>
    </div>
  );
}
