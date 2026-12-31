import { useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import { formatApiError, kbApi } from '@/api/client';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { PageShell } from '@/components/PageShell';
import { StatusBadge } from '@/components/StatusBadge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { cn } from '@/lib/utils';
import type { DocumentRecord, TombstoneRecord } from '@/types/console';

interface Props {
  kbId: string;
  isLiveMode: boolean;
  documents: DocumentRecord[];
  lineageGroups: Array<{ series_key: string; documents: Array<Record<string, unknown>> }>;
  lineageRelations: Array<Record<string, unknown>>;
  tombstones: TombstoneRecord[];
  errorBanner: ReactNode;
  registerSupersedeOpen: boolean;
  onRegisterSupersedeOpenChange: (open: boolean) => void;
  onTombstonesChange: (updater: (prev: TombstoneRecord[]) => TombstoneRecord[]) => void;
  onRefresh: () => void;
}

export function OntologyVersionsTab({
  kbId,
  isLiveMode,
  documents,
  lineageGroups,
  lineageRelations,
  tombstones,
  errorBanner,
  registerSupersedeOpen,
  onRegisterSupersedeOpenChange,
  onTombstonesChange,
  onRefresh,
}: Props) {
  const [oldStdCode, setOldStdCode] = useState(isLiveMode ? '' : 'ENT-SEC-2022-004');
  const [replacingDocUid, setReplacingDocUid] = useState(documents[0]?.docUid ?? '');
  const [supersedeType, setSupersedeType] = useState<'SUPERSEDES' | 'AMENDS'>('SUPERSEDES');
  const [supersedeDate, setSupersedeDate] = useState(isLiveMode ? '' : '2025-09-01');
  const [cascadeAmend, setCascadeAmend] = useState(true);
  const [blockReingest, setBlockReingest] = useState(true);
  const [submitting, setSubmitting] = useState(false);

  const effectiveReplacingDocUid = replacingDocUid || documents[0]?.docUid || '';

  const handleConfirmSupersede = async () => {
    const repDoc = documents.find((d) => d.docUid === effectiveReplacingDocUid);
    if (isLiveMode) {
      if (!oldStdCode.trim() || !effectiveReplacingDocUid) {
        toast.warning('请填写被废止旧标准文号并选择替代新文档');
        return;
      }
      setSubmitting(true);
      try {
        await kbApi.createTombstone(kbId, {
          target_std_key: oldStdCode.trim(),
          declared_by_doc_uid: effectiveReplacingDocUid,
          rel_type: supersedeType,
          effective_date: supersedeDate || undefined,
          abolish_matching_docs: cascadeAmend,
        });
        onRegisterSupersedeOpenChange(false);
        setOldStdCode('');
        onRefresh();
        toast.success('已登记替代关系与废止拦截名单');
      } catch (err) {
        toast.error(`登记替代关系失败：${formatApiError(err, '请求异常')}`);
      } finally {
        setSubmitting(false);
      }
      return;
    }
    onTombstonesChange((prev) => [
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
    toast.success('已登记替代关系并更新拦截名单');
  };

  const handleDeleteTombstone = async (tm: TombstoneRecord) => {
    if (isLiveMode) {
      const ok = await confirmDialog({
        title: '删除废止拦截记录',
        description: `删除后旧标准“${tm.abolishedStdCode}”将不再自动拦截。`,
        confirmText: '确认删除',
        destructive: true,
      });
      if (!ok) return;
      try {
        await kbApi.deleteTombstone(kbId, tm.id);
        onRefresh();
        toast.success('已解除并删除拦截记录');
      } catch (err) {
        toast.error(`解除拦截失败：${formatApiError(err, '请求异常')}`);
      }
      return;
    }
    onTombstonesChange((prev) =>
      prev.map((row) =>
        row.id === tm.id ? { ...row, status: row.status === 'active' ? 'lifted' : 'active' } : row,
      ),
    );
    toast.info('已更新拦截状态');
  };

  return (
    <div className="flex-1 overflow-y-auto overscroll-contain">
      <PageShell className="gap-5">
        {errorBanner}
        <section className="flex flex-col gap-4 rounded-xl border border-border bg-card p-5">
          <div className="flex items-center justify-between gap-3">
            <h2 className="text-sm font-semibold text-foreground">
              {isLiveMode
                ? '当前知识库文档版本与血缘关系'
                : '标准版本关系：ISO/IEC 27001 信息安全管理体系要求'}
            </h2>
            <StatusBadge tone="info">版本链自动校验</StatusBadge>
          </div>
          {isLiveMode ? (
            lineageGroups.length === 0 && lineageRelations.length === 0 ? (
              <EmptyState
                compact
                title="暂无文档版本关系"
                description="可上传文档或点击右上角「登记替代关系」。"
              />
            ) : (
              <div className="flex flex-col gap-3">
                {lineageGroups.length > 0 && (
                  <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
                    {lineageGroups
                      .flatMap((g) => g.documents)
                      .slice(0, 9)
                      .map((d) => {
                        const isAbolished = String(d.lifecycle_status) === 'ABOLISHED';
                        return (
                          <div
                            key={String(d.doc_uid)}
                            className={cn(
                              'flex flex-col gap-1.5 rounded-xl border p-4',
                              isAbolished
                                ? 'border-border bg-[var(--nw-surface-muted)]'
                                : 'border-primary bg-[var(--nw-primary-subtle)]',
                            )}
                          >
                            <div className="flex items-center justify-between gap-2">
                              <span className="truncate font-mono text-xs text-[var(--nw-type-accent)]">
                                {String(d.std_code ?? 'DOC')}
                              </span>
                              <StatusBadge tone={isAbolished ? 'neutral' : 'success'}>
                                {isAbolished ? '已废止' : `现行 v${Number(d.active_version ?? 1)}`}
                              </StatusBadge>
                            </div>
                            <span className="truncate text-ui font-semibold text-foreground">
                              {String(d.title ?? '')}
                            </span>
                            <span className="text-xs text-muted-foreground">
                              {d.effective_date
                                ? `生效日期 ${String(d.effective_date)}`
                                : '已纳入版本校验'}
                            </span>
                          </div>
                        );
                      })}
                  </div>
                )}
                {lineageRelations.length > 0 && (
                  <div className="flex flex-col gap-1.5 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3 text-xs">
                    <span className="font-semibold text-foreground">已登记的文档关系</span>
                    {lineageRelations.slice(0, 8).map((rel, idx) => (
                      <div
                        key={idx}
                        className="flex flex-wrap items-center gap-2 text-muted-foreground"
                      >
                        <span className="font-medium text-foreground">
                          {String(rel.source_title ?? rel.from_doc_uid ?? '新文档')}
                        </span>
                        <StatusBadge tone="info" dense>
                          {String(rel.rel_type) === 'AMENDS' ? '局部修订' : '整体替代'}
                        </StatusBadge>
                        <span>
                          {String(
                            rel.target_title ?? rel.target_std_key ?? rel.to_doc_uid ?? '旧文档',
                          )}
                        </span>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            )
          ) : (
            <div className="grid grid-cols-1 items-center gap-4 md:grid-cols-3">
              <div className="flex flex-col gap-1.5 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-4">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-xs text-muted-foreground">
                    ISO/IEC 27001-2013
                  </span>
                  <StatusBadge tone="neutral">已废止</StatusBadge>
                </div>
                <span className="text-ui font-semibold text-muted-foreground">
                  信息安全管理体系要求（旧版）
                </span>
                <span className="text-xs text-muted-foreground tabular-nums">
                  118 切片 历史归档
                </span>
              </div>

              <div className="flex flex-col gap-1.5 rounded-xl border-2 border-primary bg-[var(--nw-surface-muted)] p-4">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-xs text-[var(--nw-type-accent)]">
                    ISO/IEC 27001-2022
                  </span>
                  <StatusBadge tone="success">现行有效 v4</StatusBadge>
                </div>
                <span className="text-ui font-semibold text-foreground">信息安全管理体系要求</span>
                <span className="text-xs text-muted-foreground tabular-nums">
                  136 切片 4 表（整体替代旧版）
                </span>
              </div>

              <div className="flex flex-col gap-1.5 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] p-4">
                <div className="flex items-center justify-between">
                  <span className="font-mono text-xs text-[var(--nw-warning-strong)]">
                    ENT-AMD-2025-001
                  </span>
                  <StatusBadge tone="warning">局部修订</StatusBadge>
                </div>
                <span className="text-ui font-semibold text-foreground">
                  第 6.2 条局部修改单（2025 第 1 号）
                </span>
                <span className="text-xs text-muted-foreground tabular-nums">
                  2025-09-01 生效 联动置顶
                </span>
              </div>
            </div>
          )}
        </section>

        <section className="flex flex-col gap-2.5">
          <h2 className="text-sm font-semibold text-foreground">已废止标准拦截名单</h2>
          <div className="overflow-x-auto rounded-xl border border-border bg-card">
            <table className="w-full min-w-[600px] border-collapse">
              <thead>
                <tr className="h-10 border-b border-border bg-[var(--nw-surface-muted)] text-left">
                  <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                    被禁止的旧标准文号
                  </th>
                  <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                    替代新标准
                  </th>
                  <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                    关联说明
                  </th>
                  <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                    已拦截次数
                  </th>
                  <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                    状态
                  </th>
                  <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                    操作
                  </th>
                </tr>
              </thead>
              <tbody>
                {tombstones.length === 0 ? (
                  <tr>
                    <td colSpan={6} className="p-0">
                      <EmptyState compact title="暂无已废止标准拦截记录" />
                    </td>
                  </tr>
                ) : (
                  tombstones.map((tm) => (
                    <tr
                      key={tm.id}
                      className="h-12 border-b border-[var(--nw-border-subtle)] last:border-b-0"
                    >
                      <td className="px-4 font-mono text-xs font-medium whitespace-nowrap text-foreground">
                        {tm.abolishedStdCode}
                      </td>
                      <td className="px-4 font-mono text-xs whitespace-nowrap text-[var(--nw-type-accent)]">
                        {tm.replacedByCode}
                      </td>
                      <td className="px-4 text-xs text-muted-foreground">{tm.reasonLabel}</td>
                      <td className="px-4 whitespace-nowrap">
                        {tm.interceptCount > 0 ? (
                          <StatusBadge tone="warning">已拦截 {tm.interceptCount} 次</StatusBadge>
                        ) : (
                          <span className="text-muted-foreground">
                            {isLiveMode ? '暂未统计' : '无拦截'}
                          </span>
                        )}
                      </td>
                      <td className="px-4 whitespace-nowrap">
                        <StatusBadge tone={tm.status === 'active' ? 'success' : 'neutral'}>
                          {tm.status === 'active' ? '拦截生效中' : '已解除'}
                        </StatusBadge>
                      </td>
                      <td className="px-4 whitespace-nowrap">
                        <Button
                          variant="link"
                          size="xs"
                          className="h-auto p-0"
                          onClick={() => void handleDeleteTombstone(tm)}
                        >
                          {isLiveMode
                            ? '删除拦截'
                            : tm.status === 'active'
                              ? '解除拦截'
                              : '重新启用'}
                        </Button>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </section>
      </PageShell>

      <Dialog open={registerSupersedeOpen} onOpenChange={onRegisterSupersedeOpenChange}>
        <DialogContent className="sm:max-w-[500px]">
          <DialogHeader>
            <DialogTitle>登记标准替代关系</DialogTitle>
            <DialogDescription>
              登记新版对旧版的替代或局部修订关系，避免检索继续引用已废止标准。
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-4">
            <FormField id="old-std-input" label="被废止的旧标准文号" required>
              <Input
                id="old-std-input"
                value={oldStdCode}
                placeholder="例如：ENT-SEC-2022-004"
                onChange={(e) => setOldStdCode(e.target.value)}
                {...IDENTIFIER_INPUT_PROPS}
              />
            </FormField>
            <div className="flex flex-col gap-1.5">
              <span className="text-xs font-medium text-muted-foreground">替代新标准</span>
              <Select
                value={effectiveReplacingDocUid}
                items={documents.map((d) => ({ value: d.docUid, label: d.title }))}
                onValueChange={(next) => {
                  if (typeof next === 'string') setReplacingDocUid(next);
                }}
              >
                <SelectTrigger aria-label="替代新标准" className="w-full">
                  <SelectValue placeholder="请选择替代新标准" />
                </SelectTrigger>
                <SelectContent>
                  {documents.map((d) => (
                    <SelectItem key={d.docUid} value={d.docUid}>
                      {d.title}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2">
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">关系类型</span>
                <Select
                  value={supersedeType}
                  items={[
                    { value: 'SUPERSEDES', label: '整体替代' },
                    { value: 'AMENDS', label: '局部修订' },
                  ]}
                  onValueChange={(v) => {
                    if (v === 'SUPERSEDES' || v === 'AMENDS') setSupersedeType(v);
                  }}
                >
                  <SelectTrigger aria-label="关系类型" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="SUPERSEDES">整体替代</SelectItem>
                    <SelectItem value="AMENDS">局部修订</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <FormField id="supersede-date" label="生效日期（可选）">
                <Input
                  id="supersede-date"
                  value={supersedeDate}
                  placeholder="例如：2025-09-01"
                  onChange={(e) => setSupersedeDate(e.target.value)}
                />
              </FormField>
            </div>
            <div className="flex items-center justify-between gap-3 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
              <div className="flex flex-col">
                <span className="text-ui font-medium text-foreground">同步废止关联修订单</span>
                <span className="text-xs text-muted-foreground">
                  将旧版附属局部修订单一并标记为已废止
                </span>
              </div>
              <Switch
                checked={cascadeAmend}
                onCheckedChange={setCascadeAmend}
                aria-label="同步废止关联修订单"
              />
            </div>
            {!isLiveMode && (
              <div className="flex items-center justify-between gap-3 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
                <div className="flex flex-col">
                  <span className="text-ui font-medium text-foreground">禁止旧版再次入库</span>
                  <span className="text-xs text-muted-foreground">
                    后续重复上传旧版文件时自动拦截并提示
                  </span>
                </div>
                <Switch
                  checked={blockReingest}
                  onCheckedChange={setBlockReingest}
                  aria-label="禁止旧版再次入库"
                />
              </div>
            )}
          </div>
          <DialogFooter>
            <Button
              variant="outline"
              size="sm"
              disabled={submitting}
              onClick={() => onRegisterSupersedeOpenChange(false)}
            >
              取消
            </Button>
            <Button size="sm" loading={submitting} onClick={() => void handleConfirmSupersede()}>
              确认登记
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
