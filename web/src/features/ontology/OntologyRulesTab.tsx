import { useVirtualizer } from '@tanstack/react-virtual';
import { useRef, useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import { formatApiError, kbApi } from '@/api/client';
import { promptDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { StatusBadge } from '@/components/StatusBadge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  getDisputeStatusDisplay,
  getReviewStatusDisplay,
  getVerdictDisplay,
} from '@/lib/status-labels';
import { cn } from '@/lib/utils';
import type { OntologyConceptNode, OntologyRuleItem } from '@/types/console';
import { observeNonZeroElementRect, OVERALL_STATUS_LABELS } from './ontologyShared';

interface Props {
  kbId: string;
  isLiveMode: boolean;
  concepts: OntologyConceptNode[];
  rules: OntologyRuleItem[];
  ontologyModules: Array<Record<string, unknown>>;
  ontologyProcesses: Array<Record<string, unknown>>;
  executableRules: Array<Record<string, unknown>>;
  ontologyAudits: Array<Record<string, unknown>>;
  initialVerifyProcessCode: string;
  errorBanner: ReactNode;
  onReviewRule: (assertionUid: string, action: 'APPROVE' | 'REJECT') => void;
  onRefresh: () => void;
}

function VirtualizedRulesTable({
  rules,
  onReviewRule,
}: {
  rules: OntologyRuleItem[];
  onReviewRule: (assertionUid: string, action: 'APPROVE' | 'REJECT') => void;
}) {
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
    <div
      ref={scrollRef}
      className="max-h-[560px] overflow-auto overscroll-contain rounded-xl border border-border bg-card"
    >
      <table className="w-full min-w-[640px] border-collapse">
        <thead>
          <tr className="sticky top-0 z-10 h-10 border-b border-border bg-[var(--nw-surface-muted)] text-left">
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              来源条款与关系
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              适用条件
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              例外情况
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              原文出处
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              审核状态
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              操作
            </th>
          </tr>
        </thead>
        <tbody>
          {rules.length === 0 ? (
            <tr>
              <td colSpan={6} className="p-0">
                <EmptyState
                  compact
                  title="暂无规则记录"
                  description="可点击右上角新增概念关系提交审核。"
                />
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
                const reviewDisplay = getReviewStatusDisplay(rule.reviewStatus);
                return (
                  <tr
                    key={rule.assertionUid}
                    className={cn(
                      'h-[58px] border-b border-[var(--nw-border-subtle)] last:border-b-0',
                      rule.hasConflict && 'bg-[var(--nw-warning-bg)]',
                    )}
                  >
                    <td className="px-4 text-ui font-medium whitespace-nowrap text-foreground">
                      {rule.subjectRef} {rule.predicateLabel}
                    </td>
                    <td className="max-w-[260px] truncate px-4 text-xs text-muted-foreground">
                      {rule.allOfText.join('，') || '—'}
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      {rule.exceptIfText.length > 0 ? (
                        <Popover>
                          <PopoverTrigger
                            render={
                              <button
                                type="button"
                                className="cursor-pointer rounded-full focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                              />
                            }
                          >
                            <StatusBadge tone="warning">
                              存在 {rule.exceptIfText.length} 项例外
                            </StatusBadge>
                          </PopoverTrigger>
                          <PopoverContent className="w-72 p-3 text-xs">
                            <div className="mb-1.5 font-semibold text-foreground">例外排除条件</div>
                            <ul className="flex list-disc flex-col gap-1 pl-4 text-muted-foreground">
                              {rule.exceptIfText.map((item, i) => (
                                <li key={i}>{item}</li>
                              ))}
                            </ul>
                          </PopoverContent>
                        </Popover>
                      ) : (
                        <span className="text-muted-foreground">—</span>
                      )}
                    </td>
                    <td className="px-4 text-xs whitespace-nowrap text-[var(--nw-type-accent)]">
                      {rule.sourceRef}
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      {rule.hasConflict ? (
                        <StatusBadge tone="warning">冲突待核</StatusBadge>
                      ) : (
                        <StatusBadge tone={reviewDisplay.tone}>{reviewDisplay.label}</StatusBadge>
                      )}
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <div className="flex items-center gap-3">
                        {rule.reviewStatus !== 'APPROVED' && (
                          <Button
                            variant="link"
                            size="xs"
                            className="h-auto p-0"
                            onClick={() => onReviewRule(rule.assertionUid, 'APPROVE')}
                          >
                            通过
                          </Button>
                        )}
                        {rule.reviewStatus === 'CANDIDATE' && (
                          <Button
                            variant="link"
                            size="xs"
                            className="h-auto p-0 text-destructive"
                            onClick={() => onReviewRule(rule.assertionUid, 'REJECT')}
                          >
                            驳回
                          </Button>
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

export function OntologyRulesTab({
  kbId,
  isLiveMode,
  concepts,
  rules,
  ontologyModules,
  ontologyProcesses,
  executableRules,
  ontologyAudits,
  initialVerifyProcessCode,
  errorBanner,
  onReviewRule,
  onRefresh,
}: Props) {
  const [selectedRuleConcept, setSelectedRuleConcept] = useState<string>(
    isLiveMode ? 'all' : 'con-core-system',
  );
  const [evalInput, setEvalInput] = useState('系统等级=L3, 部署模式=生产环境, 账号类型=管理账号');
  const [evalResultText, setEvalResultText] = useState('');
  const [verifyProcessCode, setVerifyProcessCode] = useState(initialVerifyProcessCode);
  const [verifyAction, setVerifyAction] = useState('approve_release');
  const [verifyStage, setVerifyStage] = useState('');
  const [verifyFactsJson, setVerifyFactsJson] = useState('{}');
  const [verifyResult, setVerifyResult] = useState<Record<string, unknown> | null>(null);
  const [evaluating, setEvaluating] = useState(false);
  const [verifying, setVerifying] = useState(false);

  const visibleRules = rules.filter(
    (r) => selectedRuleConcept === 'all' || r.conceptUid === selectedRuleConcept,
  );
  const effectiveProcessCode = verifyProcessCode || initialVerifyProcessCode;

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
    setEvaluating(true);
    try {
      const res = await kbApi.evaluateApplicability(
        kbId,
        facts,
        selectedRuleConcept === 'all' ? undefined : selectedRuleConcept,
      );
      const count = Number(res.evaluated_rule_count ?? 0);
      const statusText =
        OVERALL_STATUS_LABELS[String(res.overall_status ?? '')] ??
        String(res.overall_status ?? '已核验');
      setEvalResultText(`评估完成：${statusText}，共核验 ${count} 条规则`);
    } catch (err) {
      toast.error(`适用性评估失败：${formatApiError(err)}`);
    } finally {
      setEvaluating(false);
    }
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden lg:flex-row">
      <aside className="hidden w-[248px] shrink-0 flex-col gap-2 overflow-y-auto overscroll-contain border-r border-border bg-card p-3.5 lg:flex">
        <span className="px-1 text-ui font-semibold text-foreground">概念与分类</span>
        <button
          type="button"
          onClick={() => setSelectedRuleConcept('all')}
          className={cn(
            'h-8 cursor-pointer rounded-lg px-2.5 text-left text-ui transition-colors',
            selectedRuleConcept === 'all'
              ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
              : 'text-muted-foreground hover:bg-muted',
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
              'h-8 cursor-pointer truncate rounded-lg px-2.5 text-left text-ui transition-colors',
              selectedRuleConcept === c.conceptUid
                ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
                : 'text-muted-foreground hover:bg-muted',
            )}
          >
            {c.label}
          </button>
        ))}
      </aside>

      <div className="no-scrollbar flex shrink-0 items-center gap-1.5 overflow-x-auto border-b border-border bg-card px-3.5 py-2.5 lg:hidden">
        <button
          type="button"
          onClick={() => setSelectedRuleConcept('all')}
          className={cn(
            'h-7 shrink-0 cursor-pointer rounded-full border px-2.5 text-xs whitespace-nowrap transition-colors',
            selectedRuleConcept === 'all'
              ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
              : 'border-border bg-[var(--nw-surface-muted)] text-foreground',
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
              'h-7 shrink-0 cursor-pointer rounded-full border px-2.5 text-xs whitespace-nowrap transition-colors',
              selectedRuleConcept === c.conceptUid
                ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                : 'border-border bg-[var(--nw-surface-muted)] text-foreground',
            )}
          >
            {c.label}
          </button>
        ))}
      </div>

      <div className="flex min-w-0 flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-3.5 py-3.5 sm:px-6 sm:py-4">
        {errorBanner}
        <div className="flex flex-wrap items-center gap-2.5 rounded-xl border border-border bg-card p-3.5">
          <span className="shrink-0 text-xs font-semibold text-foreground">适用性即时评估</span>
          <Input
            value={evalInput}
            onChange={(e) => setEvalInput(e.target.value)}
            placeholder="输入事实条件，例如：系统等级=L3, 部署模式=生产环境"
            className="h-8 min-w-[180px] flex-1 text-ui"
          />
          <Button
            variant="outline"
            size="sm"
            loading={evaluating}
            onClick={() => void handleEvaluateRules()}
          >
            执行评估
          </Button>
          {evalResultText && <StatusBadge tone="info">{evalResultText}</StatusBadge>}
        </div>

        <VirtualizedRulesTable rules={visibleRules} onReviewRule={onReviewRule} />

        {isLiveMode && (
          <div className="grid shrink-0 grid-cols-1 gap-3 lg:grid-cols-2">
            <div className="flex flex-col gap-2.5 rounded-xl border border-border bg-card p-3.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-ui font-semibold text-foreground">业务流程合规校验</span>
                <span className="text-[11px] text-muted-foreground tabular-nums">
                  {ontologyModules.length} 个模块 · {ontologyProcesses.length} 条流程 ·{' '}
                  {executableRules.length} 条规则
                </span>
              </div>
              <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
                {ontologyProcesses.length > 0 ? (
                  <Select
                    value={effectiveProcessCode}
                    items={ontologyProcesses.map((p) => {
                      const code = String(p.process_code ?? '');
                      return { value: code, label: String(p.title ?? p.name ?? code) };
                    })}
                    onValueChange={(next) => {
                      if (typeof next === 'string') setVerifyProcessCode(next);
                    }}
                  >
                    <SelectTrigger size="sm" aria-label="选择业务流程" className="w-full">
                      <SelectValue placeholder="选择业务流程" />
                    </SelectTrigger>
                    <SelectContent>
                      {ontologyProcesses.map((p) => {
                        const code = String(p.process_code ?? '');
                        return (
                          <SelectItem key={code} value={code}>
                            {String(p.title ?? p.name ?? code)}
                          </SelectItem>
                        );
                      })}
                    </SelectContent>
                  </Select>
                ) : (
                  <Input
                    value={effectiveProcessCode}
                    onChange={(e) => setVerifyProcessCode(e.target.value)}
                    placeholder="流程编码"
                    className="h-8 font-mono text-xs md:text-xs"
                    {...IDENTIFIER_INPUT_PROPS}
                  />
                )}
                <Input
                  value={verifyStage}
                  onChange={(e) => setVerifyStage(e.target.value)}
                  placeholder="当前阶段（可选）"
                  className="h-8 text-xs"
                />
                <Input
                  value={verifyAction}
                  onChange={(e) => setVerifyAction(e.target.value)}
                  placeholder="待检查动作"
                  className="h-8 text-xs"
                />
              </div>
              <div className="flex items-center gap-2">
                <Input
                  value={verifyFactsJson}
                  onChange={(e) => setVerifyFactsJson(e.target.value)}
                  placeholder='业务条件 JSON，例如 {"days_since_change": 18}'
                  className="h-8 flex-1 font-mono text-xs md:text-xs"
                  {...IDENTIFIER_INPUT_PROPS}
                />
                <Button
                  size="sm"
                  loading={verifying}
                  onClick={() => {
                    void (async () => {
                      if (!effectiveProcessCode.trim() || !verifyAction.trim()) {
                        toast.warning('请选择或填写流程编码与待检查动作');
                        return;
                      }
                      setVerifying(true);
                      try {
                        const parsedFacts = JSON.parse(verifyFactsJson || '{}') as Record<
                          string,
                          unknown
                        >;
                        const res = await kbApi.verifyOntologyProcess(kbId, {
                          process_code: effectiveProcessCode.trim(),
                          proposed_action: verifyAction.trim(),
                          current_stage: verifyStage.trim() || undefined,
                          facts: parsedFacts,
                        });
                        setVerifyResult(res);
                        onRefresh();
                        const vd = getVerdictDisplay(String(res.verdict ?? ''));
                        toast.success(`校验结果：${vd.label}`);
                      } catch (err) {
                        toast.error(`流程校验失败：${formatApiError(err)}`);
                      } finally {
                        setVerifying(false);
                      }
                    })();
                  }}
                >
                  运行校验
                </Button>
              </div>
              {verifyResult &&
                (() => {
                  const vd = getVerdictDisplay(String(verifyResult.verdict ?? ''));
                  return (
                    <div className="flex flex-wrap items-center gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2 text-xs text-muted-foreground">
                      <span>校验结论：</span>
                      <StatusBadge tone={vd.tone} dense>
                        {vd.label}
                      </StatusBadge>
                      {verifyResult.audit_id ? (
                        <span className="font-mono text-[11px]">
                          记录编号 {String(verifyResult.audit_id).slice(0, 12)}
                        </span>
                      ) : null}
                    </div>
                  );
                })()}
            </div>

            <div className="flex flex-col gap-2 rounded-xl border border-border bg-card p-3.5">
              <div className="flex items-center justify-between">
                <span className="text-ui font-semibold text-foreground">校验记录与异议反馈</span>
                <span className="text-[11px] text-muted-foreground tabular-nums">
                  {ontologyAudits.length} 条记录
                </span>
              </div>
              <div className="flex max-h-[140px] flex-col gap-1.5 overflow-y-auto overscroll-contain">
                {ontologyAudits.length === 0 ? (
                  <span className="text-xs text-muted-foreground">暂无流程校验记录。</span>
                ) : (
                  ontologyAudits.slice(0, 6).map((au) => {
                    const auditId = String(au.audit_id ?? au.audit_uid ?? '');
                    const disputeStatus = String(au.dispute_status ?? 'NONE');
                    const vd = getVerdictDisplay(String(au.verdict ?? ''));
                    const dd = getDisputeStatusDisplay(disputeStatus);
                    return (
                      <div
                        key={auditId}
                        className="flex items-center justify-between gap-2 rounded-lg border border-border px-2.5 py-1.5 text-xs"
                      >
                        <div className="flex min-w-0 items-center gap-2 truncate">
                          <span className="truncate font-medium text-foreground">
                            {String(au.process_code ?? '')}
                          </span>
                          <StatusBadge tone={vd.tone} dense>
                            {vd.label}
                          </StatusBadge>
                          <StatusBadge tone={dd.tone} dense>
                            {dd.label}
                          </StatusBadge>
                        </div>
                        {disputeStatus === 'NONE' && (
                          <Button
                            variant="outline"
                            size="xs"
                            onClick={() => {
                              void (async () => {
                                const reason = await promptDialog({
                                  title: '上报异议',
                                  description:
                                    '说明本次校验结论与实际业务规则不符之处，供管理员复核。',
                                  label: '异议原因',
                                  placeholder: '例如：该场景符合最新修订单中的豁免条件',
                                  confirmText: '提交异议',
                                });
                                if (!reason) return;
                                try {
                                  await kbApi.disputeOntologyAudit(kbId, auditId, { reason });
                                  onRefresh();
                                  toast.success('已登记异议反馈，等待管理员复核');
                                } catch (err) {
                                  toast.error(`上报异议失败：${formatApiError(err)}`);
                                }
                              })();
                            }}
                          >
                            上报异议
                          </Button>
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
