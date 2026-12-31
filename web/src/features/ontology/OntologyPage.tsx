import { Plus, Trash2 } from 'lucide-react';
import { useEffect, useState } from 'react';
import { toast } from 'sonner';
import { extractErrorTraceId, fetchLexiconCandidates, formatApiError, kbApi } from '@/api/client';
import { confirmDialog } from '@/components/ConfirmDialog';
import { CopyActionButton } from '@/components/CopyActionButton';
import { FormField } from '@/components/FieldLabel';
import { StatusBadge } from '@/components/StatusBadge';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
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
import { Skeleton } from '@/components/ui/skeleton';
import {
  INITIAL_CONCEPTS,
  INITIAL_EDGES,
  INITIAL_RULES,
  INITIAL_TAGS,
  INITIAL_TOMBSTONES,
} from '@/data/demo-data';
import type {
  CanonicalTagRecord,
  DocumentRecord,
  LexiconCandidateRecord,
  OntologyConceptNode,
  OntologyRelationEdge,
  OntologyRuleItem,
  TombstoneRecord,
} from '@/types/console';
import { OntologyGraphTab } from './OntologyGraphTab';
import { OntologyLexiconTab } from './OntologyLexiconTab';
import { OntologyRulesTab } from './OntologyRulesTab';
import { formatConditionItem, PREDICATE_LABELS, summarizeSchemaAttrs } from './ontologyShared';
import { OntologyVersionsTab } from './OntologyVersionsTab';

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
  const [concepts, setConcepts] = useState<OntologyConceptNode[]>(
    isLiveMode ? [] : INITIAL_CONCEPTS,
  );
  const [edges, setEdges] = useState<OntologyRelationEdge[]>(isLiveMode ? [] : INITIAL_EDGES);
  const [rules, setRules] = useState<OntologyRuleItem[]>(isLiveMode ? [] : INITIAL_RULES);
  const [tags, setTags] = useState<CanonicalTagRecord[]>(isLiveMode ? [] : INITIAL_TAGS);
  const [tombstones, setTombstones] = useState<TombstoneRecord[]>(
    isLiveMode ? [] : INITIAL_TOMBSTONES,
  );
  const [lineageGroups, setLineageGroups] = useState<
    Array<{ series_key: string; documents: Array<Record<string, unknown>> }>
  >([]);
  const [lineageRelations, setLineageRelations] = useState<Array<Record<string, unknown>>>([]);
  const [candidates, setCandidates] = useState<LexiconCandidateRecord[]>([]);
  const [ontologyModules, setOntologyModules] = useState<Array<Record<string, unknown>>>([]);
  const [ontologyProcesses, setOntologyProcesses] = useState<Array<Record<string, unknown>>>([]);
  const [executableRules, setExecutableRules] = useState<Array<Record<string, unknown>>>([]);
  const [ontologyAudits, setOntologyAudits] = useState<Array<Record<string, unknown>>>([]);
  const [initialVerifyProcessCode, setInitialVerifyProcessCode] = useState('');
  const [loadError, setLoadError] = useState<{ message: string; traceId?: string } | null>(null);
  const [localRefreshTick, setLocalRefreshTick] = useState(0);
  const requestKey = `${kbId}:${activeTab}:${refreshTick}:${localRefreshTick}`;
  const [loadedKey, setLoadedKey] = useState('');
  const loading = isLiveMode && loadedKey !== requestKey;

  const [relSubject, setRelSubject] = useState(isLiveMode ? '' : '《访问规范》第 6 条');
  const [relType, setRelType] = useState('APPLIES_TO');
  const [relTarget, setRelTarget] = useState(isLiveMode ? '' : 'con-core-system');
  const [relConditions, setRelConditions] = useState<
    Array<{ key: string; op: string; val: string }>
  >(isLiveMode ? [] : [{ key: '系统等级', op: 'eq', val: 'L3' }]);
  const [relExceptions, setRelExceptions] = useState<
    Array<{ key: string; op: string; val: string }>
  >(isLiveMode ? [] : [{ key: '场景', op: 'eq', val: '应急演练豁免' }]);
  const [relEffective, setRelEffective] = useState(isLiveMode ? '' : '2025-09-01');
  const [relSource, setRelSource] = useState(isLiveMode ? '' : 'ENT-SEC-2025-018 第 6.2 条');
  const [submittingRel, setSubmittingRel] = useState(false);

  const triggerRefresh = () => setLocalRefreshTick((t) => t + 1);

  const effectiveRelTarget = concepts.some((c) => c.conceptUid === relTarget)
    ? relTarget
    : (concepts[0]?.conceptUid ?? '');

  const handleCreateRelation = async () => {
    if (!relSubject.trim()) {
      toast.warning('请填写主体条款或概念');
      return;
    }
    setSubmittingRel(true);
    try {
      if (!isLiveMode) {
        setRules((prev) => [
          {
            assertionUid: `rule-new-${Date.now()}`,
            conceptUid: effectiveRelTarget,
            conceptLabel:
              concepts.find((c) => c.conceptUid === effectiveRelTarget)?.label ?? '核心业务系统',
            subjectRef: relSubject.trim(),
            predicateLabel: PREDICATE_LABELS[relType] ?? '适用于',
            allOfText: relConditions.map((c) => `${c.key}=${c.val}`),
            exceptIfText: relExceptions.map((c) => `${c.key}=${c.val}`),
            exceptionNote: relExceptions.length > 0 ? '存在例外' : '—',
            sourceRef: relSource.trim() || '来源条款',
            reviewStatus: 'CANDIDATE',
            validFrom: relEffective || undefined,
          },
          ...prev,
        ]);
        onCreateRelationOpenChange(false);
        toast.info('已加入离线演示审核队列');
        return;
      }
      const created = await kbApi.createAssertion(kbId, {
        subject_ref: relSubject.trim(),
        predicate: relType,
        target_concept_uid: effectiveRelTarget || undefined,
        all_of: relConditions.map((c) => ({ field: c.key, op: c.op, value: c.val })),
        except_if: relExceptions.map((c) => ({ field: c.key, op: c.op, value: c.val })),
        evidence_refs: relSource.trim() ? [relSource.trim()] : [],
        valid_from: relEffective ? `${relEffective}T00:00:00+08:00` : undefined,
      });
      setRules((prev) => [
        {
          assertionUid: String(created.assertion_uid ?? `rule-new-${Date.now()}`),
          conceptUid: effectiveRelTarget,
          conceptLabel:
            concepts.find((c) => c.conceptUid === effectiveRelTarget)?.label ?? '受控概念',
          subjectRef: relSubject.trim(),
          predicateLabel: PREDICATE_LABELS[relType] ?? '适用于',
          allOfText: relConditions.map((c) => `${c.key}=${c.val}`),
          exceptIfText: relExceptions.map((c) => `${c.key}=${c.val}`),
          exceptionNote: relExceptions.length > 0 ? '存在例外' : '—',
          sourceRef: relSource.trim() || '来源条款',
          reviewStatus: 'CANDIDATE',
          validFrom: relEffective || undefined,
        },
        ...prev,
      ]);
      onCreateRelationOpenChange(false);
      toast.success('已提交审核队列，核对通过后正式生效');
    } catch (err) {
      toast.error(`提交关系失败：${formatApiError(err)}`);
    } finally {
      setSubmittingRel(false);
    }
  };

  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;

    const handleSettledErrors = (results: Array<PromiseSettledResult<unknown>>) => {
      if (!active) return;
      setLoadedKey(requestKey);
      const firstRejected = results.find(
        (res): res is PromiseRejectedResult => res.status === 'rejected',
      );
      if (firstRejected) {
        setLoadError({
          message: formatApiError(firstRejected.reason, '概念与词库数据加载失败'),
          traceId: extractErrorTraceId(firstRejected.reason),
        });
      } else {
        setLoadError(null);
      }
    };

    const applyConceptsResult = (
      cRes: PromiseSettledResult<{ total: number; items: Array<Record<string, unknown>> }>,
    ) => {
      if (cRes.status === 'fulfilled') {
        const mapped = cRes.value.items.map((item, idx) => ({
          conceptUid: String(item.concept_uid),
          conceptCode: String(item.concept_code ?? `c_${idx}`),
          label: String(item.canonical_label ?? item.concept_code ?? '概念'),
          category: String(item.relation_kind === 'part_of' ? '组件' : '受控对象'),
          subtitle: String(item.concept_code ?? ''),
          reviewStatus: String(
            item.review_status ?? 'APPROVED',
          ) as OntologyConceptNode['reviewStatus'],
          parentConceptUid: item.parent_concept_uid ? String(item.parent_concept_uid) : null,
          relationKind: (item.relation_kind === 'part_of' ? 'part_of' : 'is_a') as
            'is_a' | 'part_of',
          aliases: [],
          attributes: summarizeSchemaAttrs(item.attributes_schema_json),
          position: { x: 60 + (idx % 3) * 230, y: 60 + Math.floor(idx / 3) * 160 },
          tone: idx === 0 ? ('primary' as const) : ('default' as const),
        }));
        setConcepts(mapped);
        setEdges(
          mapped
            .filter((c) => Boolean(c.parentConceptUid))
            .map((c, idx) => ({
              id: `edge-${idx}`,
              sourceUid: c.parentConceptUid!,
              targetUid: c.conceptUid,
              label: c.relationKind === 'part_of' ? '包含组件' : '子概念',
              kind: c.relationKind === 'part_of' ? 'include' : 'apply',
            })),
        );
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
        setOntologyModules(mRes.status === 'fulfilled' ? mRes.value.items : []);
        if (pRes.status === 'fulfilled') {
          setOntologyProcesses(pRes.value.items);
          if (pRes.value.items.length > 0) {
            const firstCode = String(pRes.value.items[0].process_code ?? '');
            setInitialVerifyProcessCode((prev) => prev || firstCode);
          }
        } else {
          setOntologyProcesses([]);
        }
        setExecutableRules(rRes.status === 'fulfilled' ? rRes.value.items : []);
        setOntologyAudits(auRes.status === 'fulfilled' ? auRes.value.items : []);
        if (aRes.status === 'fulfilled') {
          setRules(
            aRes.value.items.map((a) => ({
              assertionUid: String(a.assertion_uid),
              conceptUid: String(a.target_concept_uid ?? ''),
              conceptLabel: String(a.subject_ref ?? ''),
              subjectRef: String(a.subject_ref ?? ''),
              predicateLabel:
                PREDICATE_LABELS[String(a.predicate ?? '')] ?? String(a.predicate ?? '适用于'),
              allOfText: Array.isArray(a.all_of) ? a.all_of.map(formatConditionItem) : [],
              exceptIfText: Array.isArray(a.except_if) ? a.except_if.map(formatConditionItem) : [],
              exceptionNote:
                Array.isArray(a.except_if) && a.except_if.length > 0 ? '存在例外' : '—',
              sourceRef: String(a.node_id ?? a.doc_uid ?? '来源条款'),
              sourceDocUid: a.doc_uid ? String(a.doc_uid) : undefined,
              reviewStatus: String(
                a.review_status ?? 'CANDIDATE',
              ) as OntologyRuleItem['reviewStatus'],
              conclusion: a.conclusion ? String(a.conclusion) : undefined,
            })),
          );
        } else {
          setRules([]);
        }
        handleSettledErrors([cRes, aRes, mRes, pRes, rRes, auRes]);
      });
    } else if (activeTab === 'lexicon') {
      Promise.allSettled([kbApi.getTagPool(kbId), fetchLexiconCandidates(kbId, 'ADVISORY')]).then(
        ([tRes, candRes]) => {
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
        },
      );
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
                replacedByDocUid: tm.declared_by_doc_uid
                  ? String(tm.declared_by_doc_uid)
                  : undefined,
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
  }, [kbId, isLiveMode, activeTab, refreshTick, localRefreshTick, requestKey]);

  const handleReviewRule = async (assertionUid: string, action: 'APPROVE' | 'REJECT') => {
    if (action === 'REJECT') {
      const ok = await confirmDialog({
        title: '驳回该条规则',
        description: '驳回后该规则将不会参与适用性评估，确定要驳回吗？',
        confirmText: '确认驳回',
        destructive: true,
      });
      if (!ok) return;
    }
    if (isLiveMode) {
      try {
        await kbApi.reviewAssertion(kbId, assertionUid, action);
      } catch (err) {
        toast.error(`规则审核失败：${formatApiError(err)}`);
        return;
      }
    }
    setRules((prev) =>
      prev.map((r) =>
        r.assertionUid === assertionUid
          ? {
              ...r,
              reviewStatus: action === 'APPROVE' ? 'APPROVED' : 'REJECTED',
              hasConflict: false,
            }
          : r,
      ),
    );
    toast.success(action === 'APPROVE' ? '规则已核对并生效' : '规则已驳回');
  };

  const errorBanner =
    isLiveMode && loadError ? (
      <Alert variant="destructive" className="py-2.5">
        <AlertDescription className="flex w-full flex-wrap items-center justify-between gap-2 text-xs">
          <div className="flex flex-wrap items-center gap-2">
            <StatusBadge tone="danger">数据加载异常</StatusBadge>
            <span>{loadError.message}</span>
            {loadError.traceId && (
              <span className="inline-flex items-center gap-1 font-mono text-[11px]">
                追踪编号：{loadError.traceId}
                <CopyActionButton text={loadError.traceId} label="复制追踪编号" />
              </span>
            )}
          </div>
          <Button variant="outline" size="xs" onClick={triggerRefresh}>
            重试
          </Button>
        </AlertDescription>
      </Alert>
    ) : isLiveMode && loading ? (
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
        <Skeleton className="h-10 rounded-lg" />
        <Skeleton className="h-10 rounded-lg" />
        <Skeleton className="h-10 rounded-lg" />
      </div>
    ) : null;

  return (
    <>
      {activeTab === 'rules' ? (
        <OntologyRulesTab
          kbId={kbId}
          isLiveMode={isLiveMode}
          concepts={concepts}
          rules={rules}
          ontologyModules={ontologyModules}
          ontologyProcesses={ontologyProcesses}
          executableRules={executableRules}
          ontologyAudits={ontologyAudits}
          initialVerifyProcessCode={initialVerifyProcessCode}
          errorBanner={errorBanner}
          onReviewRule={(uid, action) => void handleReviewRule(uid, action)}
          onRefresh={triggerRefresh}
        />
      ) : activeTab === 'lexicon' ? (
        <OntologyLexiconTab
          kbId={kbId}
          isLiveMode={isLiveMode}
          tags={tags}
          candidates={candidates}
          errorBanner={errorBanner}
          onTagsChange={setTags}
          onCandidatesChange={setCandidates}
          onRefresh={triggerRefresh}
        />
      ) : activeTab === 'versions' ? (
        <OntologyVersionsTab
          kbId={kbId}
          isLiveMode={isLiveMode}
          documents={documents}
          lineageGroups={lineageGroups}
          lineageRelations={lineageRelations}
          tombstones={tombstones}
          errorBanner={errorBanner}
          registerSupersedeOpen={registerSupersedeOpen}
          onRegisterSupersedeOpenChange={onRegisterSupersedeOpenChange}
          onTombstonesChange={setTombstones}
          onRefresh={triggerRefresh}
        />
      ) : (
        <OntologyGraphTab
          kbId={kbId}
          isLiveMode={isLiveMode}
          concepts={concepts}
          edges={edges}
          errorBanner={errorBanner}
          onOpenCreateRelation={() => onCreateRelationOpenChange(true)}
          onConceptsChange={setConcepts}
          onRefresh={triggerRefresh}
        />
      )}

      <Sheet open={createRelationOpen} onOpenChange={onCreateRelationOpenChange}>
        <SheetContent className="sm:max-w-[520px]">
          <SheetHeader>
            <SheetTitle>新增概念关系</SheetTitle>
            <SheetDescription>配置条款与目标概念的适用关系，提交审核后生效。</SheetDescription>
          </SheetHeader>
          <div className="flex flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-6 py-5">
            <FormField id="rel-subject" label="主体条款或概念" required>
              <Input
                id="rel-subject"
                value={relSubject}
                onChange={(e) => setRelSubject(e.target.value)}
                placeholder="例如：《访问控制规范》第 6 条"
              />
            </FormField>
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">关系类型</span>
                <Select
                  value={relType}
                  items={[
                    { value: 'APPLIES_TO', label: '适用于' },
                    { value: 'AMENDS', label: '修订' },
                    { value: 'EXCLUDES', label: '排除' },
                  ]}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setRelType(next);
                  }}
                >
                  <SelectTrigger aria-label="关系类型" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="APPLIES_TO">适用于</SelectItem>
                    <SelectItem value="AMENDS">修订</SelectItem>
                    <SelectItem value="EXCLUDES">排除</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">目标概念</span>
                <Select
                  value={effectiveRelTarget}
                  items={concepts.map((c) => ({ value: c.conceptUid, label: c.label }))}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setRelTarget(next);
                  }}
                >
                  <SelectTrigger aria-label="目标概念" className="w-full">
                    <SelectValue placeholder="请选择目标概念" />
                  </SelectTrigger>
                  <SelectContent>
                    {concepts.map((c) => (
                      <SelectItem key={c.conceptUid} value={c.conceptUid}>
                        {c.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>

            <div className="flex flex-col gap-2">
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium text-muted-foreground">
                  适用前提条件（需同时满足）
                </span>
                <Button
                  variant="outline"
                  size="xs"
                  onClick={() =>
                    setRelConditions((prev) => [...prev, { key: '', op: 'eq', val: '' }])
                  }
                >
                  <Plus className="size-3" />
                  添加条件
                </Button>
              </div>
              {relConditions.map((c, idx) => (
                <div key={idx} className="grid grid-cols-[1fr_76px_1fr_28px] items-center gap-2">
                  <Input
                    value={c.key}
                    placeholder="属性名"
                    onChange={(e) =>
                      setRelConditions((prev) =>
                        prev.map((row, i) => (i === idx ? { ...row, key: e.target.value } : row)),
                      )
                    }
                    className="h-8 text-ui"
                  />
                  <Select
                    value={c.op}
                    items={[
                      { value: 'eq', label: '等于' },
                      { value: 'gt', label: '大于' },
                    ]}
                    onValueChange={(v) => {
                      if (typeof v === 'string') {
                        setRelConditions((prev) =>
                          prev.map((row, i) => (i === idx ? { ...row, op: v } : row)),
                        );
                      }
                    }}
                  >
                    <SelectTrigger size="sm" aria-label="比较运算" className="w-full">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="eq">等于</SelectItem>
                      <SelectItem value="gt">大于</SelectItem>
                    </SelectContent>
                  </Select>
                  <Input
                    value={c.val}
                    placeholder="目标值"
                    onChange={(e) =>
                      setRelConditions((prev) =>
                        prev.map((row, i) => (i === idx ? { ...row, val: e.target.value } : row)),
                      )
                    }
                    className="h-8 text-ui"
                  />
                  <button
                    type="button"
                    aria-label="删除条件"
                    onClick={() => setRelConditions((prev) => prev.filter((_, i) => i !== idx))}
                    className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-[var(--nw-error-bg)] hover:text-destructive"
                  >
                    <Trash2 className="size-3.5" />
                  </button>
                </div>
              ))}
            </div>

            <div className="flex flex-col gap-2">
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium text-muted-foreground">
                  例外排除条件（满足即排除）
                </span>
                <Button
                  variant="outline"
                  size="xs"
                  onClick={() =>
                    setRelExceptions((prev) => [...prev, { key: '', op: 'eq', val: '' }])
                  }
                >
                  <Plus className="size-3" />
                  添加例外
                </Button>
              </div>
              {relExceptions.map((c, idx) => (
                <div key={idx} className="grid grid-cols-[1fr_76px_1fr_28px] items-center gap-2">
                  <Input
                    value={c.key}
                    placeholder="属性名"
                    onChange={(e) =>
                      setRelExceptions((prev) =>
                        prev.map((row, i) => (i === idx ? { ...row, key: e.target.value } : row)),
                      )
                    }
                    className="h-8 text-ui"
                  />
                  <Select
                    value={c.op}
                    items={[
                      { value: 'eq', label: '等于' },
                      { value: 'ne', label: '不等于' },
                    ]}
                    onValueChange={(v) => {
                      if (typeof v === 'string') {
                        setRelExceptions((prev) =>
                          prev.map((row, i) => (i === idx ? { ...row, op: v } : row)),
                        );
                      }
                    }}
                  >
                    <SelectTrigger size="sm" aria-label="例外运算" className="w-full">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="eq">等于</SelectItem>
                      <SelectItem value="ne">不等于</SelectItem>
                    </SelectContent>
                  </Select>
                  <Input
                    value={c.val}
                    placeholder="目标值"
                    onChange={(e) =>
                      setRelExceptions((prev) =>
                        prev.map((row, i) => (i === idx ? { ...row, val: e.target.value } : row)),
                      )
                    }
                    className="h-8 text-ui"
                  />
                  <button
                    type="button"
                    aria-label="删除例外"
                    onClick={() => setRelExceptions((prev) => prev.filter((_, i) => i !== idx))}
                    className="inline-flex size-7 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-[var(--nw-error-bg)] hover:text-destructive"
                  >
                    <Trash2 className="size-3.5" />
                  </button>
                </div>
              ))}
            </div>

            <FormField id="rel-effective" label="生效日期（可选）">
              <Input
                id="rel-effective"
                value={relEffective}
                placeholder="例如：2025-09-01"
                onChange={(e) => setRelEffective(e.target.value)}
              />
            </FormField>
            <FormField id="rel-source" label="原文出处（可选）">
              <Input
                id="rel-source"
                value={relSource}
                placeholder="例如：文档文号或章节条款"
                onChange={(e) => setRelSource(e.target.value)}
              />
            </FormField>
          </div>
          <SheetFooter>
            <Button
              variant="outline"
              size="sm"
              disabled={submittingRel}
              onClick={() => onCreateRelationOpenChange(false)}
            >
              取消
            </Button>
            <Button size="sm" loading={submittingRel} onClick={() => void handleCreateRelation()}>
              提交审核
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>
    </>
  );
}
