import { useVirtualizer } from '@tanstack/react-virtual';
import { Download, Sparkles, Trash2, Upload } from 'lucide-react';
import { useRef, useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import {
  downloadTextFile,
  exportLexiconPackage,
  extractLexiconImportErrors,
  formatApiError,
  importLexiconPackage,
  kbApi,
  reviewLexiconCandidate,
} from '@/api/client';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FormField } from '@/components/FieldLabel';
import { SearchInput } from '@/components/SearchInput';
import { StatusBadge } from '@/components/StatusBadge';
import { Alert, AlertDescription } from '@/components/ui/alert';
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
import { Textarea } from '@/components/ui/textarea';
import { DIMENSION_META, getDimensionMeta } from '@/data/demo-data';
import { cn } from '@/lib/utils';
import type {
  CanonicalTagRecord,
  LexiconCandidateRecord,
  LexiconPackageImportError,
} from '@/types/console';
import { observeNonZeroElementRect } from './ontologyShared';

interface Props {
  kbId: string;
  isLiveMode: boolean;
  tags: CanonicalTagRecord[];
  candidates: LexiconCandidateRecord[];
  errorBanner: ReactNode;
  onTagsChange: (updater: (prev: CanonicalTagRecord[]) => CanonicalTagRecord[]) => void;
  onCandidatesChange: (
    updater: (prev: LexiconCandidateRecord[]) => LexiconCandidateRecord[],
  ) => void;
  onRefresh: () => void;
}

function VirtualizedLexiconTable({
  tags,
  onEditTag,
}: {
  tags: CanonicalTagRecord[];
  onEditTag: (tag: CanonicalTagRecord) => void;
}) {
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
    <div
      ref={scrollRef}
      className="flex-1 overflow-auto overscroll-contain rounded-xl border border-border bg-card"
    >
      <table className="w-full min-w-[600px] border-collapse">
        <thead>
          <tr className="sticky top-0 z-10 h-10 border-b border-border bg-[var(--nw-surface-muted)] text-left">
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              标签名称
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              分类维度
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              已合并简称 / 同义词
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              命中文档
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              来源
            </th>
            <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
              操作
            </th>
          </tr>
        </thead>
        <tbody>
          {tags.length === 0 ? (
            <tr>
              <td colSpan={6} className="p-0">
                <EmptyState
                  compact
                  title="暂无标准标签"
                  description="可清空筛选条件，或使用「导入词包」「文档自动发现」补充词库。"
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
                const tag = tags[vRow.index];
                return (
                  <tr
                    key={tag.id}
                    className="h-12 border-b border-[var(--nw-border-subtle)] last:border-b-0 hover:bg-[var(--nw-surface-muted)]"
                  >
                    <td className="px-4 text-ui font-medium whitespace-nowrap text-foreground">
                      {tag.canonicalName}
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <StatusBadge tone="neutral">
                        {getDimensionMeta(tag.dimension).label}
                      </StatusBadge>
                    </td>
                    <td className="px-4 text-xs text-muted-foreground">
                      {tag.aliases.join('，') || '—'}
                    </td>
                    <td className="px-4 text-xs whitespace-nowrap text-foreground tabular-nums">
                      {tag.docFreq} 篇
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <StatusBadge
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
                      </StatusBadge>
                    </td>
                    <td className="px-4 whitespace-nowrap">
                      <Button
                        variant="link"
                        size="xs"
                        className="h-auto p-0"
                        onClick={() => onEditTag(tag)}
                      >
                        编辑
                      </Button>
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

export function OntologyLexiconTab({
  kbId,
  isLiveMode,
  tags,
  candidates,
  errorBanner,
  onTagsChange,
  onCandidatesChange,
  onRefresh,
}: Props) {
  const [activeDim, setActiveDim] = useState<string>('all');
  const [tagSearch, setTagSearch] = useState('');
  const [editingTag, setEditingTag] = useState<CanonicalTagRecord | null>(null);
  const [editTagOpen, setEditTagOpen] = useState(false);
  const [tagNameInput, setTagNameInput] = useState('');
  const [tagDimInput, setTagDimInput] = useState<string>('subject');
  const [tagAliasInput, setTagAliasInput] = useState('');
  const [savingTag, setSavingTag] = useState(false);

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

  const dynamicDimensions = Array.from(
    new Set([...tags.map((t) => t.dimension).filter(Boolean), ...Object.keys(DIMENSION_META)]),
  );
  const effectiveActiveDim =
    activeDim === 'all' || dynamicDimensions.includes(activeDim) ? activeDim : 'all';
  const filteredTags = tags.filter((t) => {
    if (effectiveActiveDim !== 'all' && t.dimension !== effectiveActiveDim) return false;
    if (tagSearch.trim()) {
      const q = tagSearch.trim().toLowerCase();
      return (
        t.canonicalName.toLowerCase().includes(q) ||
        t.aliases.some((a) => a.toLowerCase().includes(q))
      );
    }
    return true;
  });
  const editDimOptions = Array.from(
    new Set([...dynamicDimensions, ...(tagDimInput ? [tagDimInput] : [])]),
  ).map((d) => ({
    value: d,
    label: getDimensionMeta(d).label,
  }));

  const aliasSeen = new Set<string>();
  let conflictCount = 0;
  for (const t of tags) {
    for (const a of t.aliases) {
      if (aliasSeen.has(a)) conflictCount += 1;
      aliasSeen.add(a);
    }
  }

  const openEditTag = (tag: CanonicalTagRecord) => {
    setEditingTag(tag);
    setTagNameInput(tag.canonicalName);
    setTagDimInput(tag.dimension);
    setTagAliasInput(tag.aliases.join('，'));
    setEditTagOpen(true);
  };

  const handleBootstrapLexicon = async () => {
    try {
      const res = await kbApi.bootstrapLexicon(kbId);
      toast.success(`文档自动发现完成：新增 ${res.created_terms} 条词条`);
    } catch (err) {
      if (isLiveMode) {
        toast.error(`词库自动发现失败：${formatApiError(err)}`);
        return;
      }
      toast.info('离线演示模式：已完成语料词频与别名扫描（新增 12 条候选）');
    }
  };

  const handleImportPackageFileChange = async (file: File | null) => {
    if (!file) return;
    if (file.name.toLowerCase().endsWith('.csv')) setImportFormat('csv');
    else if (/\.ya?ml$/i.test(file.name)) setImportFormat('yaml');
    try {
      const text = await file.text();
      setImportContent(text);
      setImportErrors([]);
      setImportGeneralError('');
    } catch {
      toast.error('读取词包文件失败，请检查文件编码');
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
      onRefresh();
      toast.success(
        `词包导入完成：新增 ${res.created}，更新 ${res.updated}，未变更 ${res.unchanged}（共 ${res.total} 条）`,
      );
    } catch (err) {
      const rowErrors = extractLexiconImportErrors(err);
      if (rowErrors.length > 0) setImportErrors(rowErrors);
      else setImportGeneralError(formatApiError(err, '词包导入失败'));
      toast.error('词包校验未通过，整批已回滚，请查看逐行原因');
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
      toast.success(
        `已导出 ${ext.toUpperCase()} 词包（${res.tag_count} 个标签，${res.synonym_count} 个同义词）`,
      );
    } catch (err) {
      toast.error(`词包导出失败：${formatApiError(err)}`);
    } finally {
      setExportingPackage(false);
    }
  };

  const handleReviewCandidate = async (
    candidate: LexiconCandidateRecord,
    action: 'APPROVE' | 'REJECT',
  ) => {
    if (!isLiveMode) return;
    if (action === 'REJECT') {
      const ok = await confirmDialog({
        title: `驳回候选词「${candidate.canonical_name}」`,
        description: '驳回后系统将记住该决策，避免重复推荐同一候选词。',
        confirmText: '确认驳回',
        destructive: true,
      });
      if (!ok) return;
    }
    setReviewingCandidateUid(candidate.concept_uid);
    try {
      await reviewLexiconCandidate(kbId, candidate.concept_uid, { action });
      onCandidatesChange((prev) =>
        prev.filter((item) => item.concept_uid !== candidate.concept_uid),
      );
      if (action === 'APPROVE') onRefresh();
      if (action === 'APPROVE') toast.success(`已审核通过并转正「${candidate.canonical_name}」`);
      else toast.info(`已驳回候选同义词「${candidate.canonical_name}」`);
    } catch (err) {
      toast.error(`候选同义词审核失败：${formatApiError(err)}`);
    } finally {
      setReviewingCandidateUid(null);
    }
  };

  const handleSaveTag = async () => {
    if (!editingTag || !tagNameInput.trim()) return;
    const aliases = tagAliasInput
      .split(/[,，]/)
      .map((s) => s.trim())
      .filter(Boolean);
    setSavingTag(true);
    try {
      if (isLiveMode) {
        await kbApi.updateTag(kbId, editingTag.id, {
          canonical_name: tagNameInput.trim(),
          dimension: tagDimInput,
          aliases,
        });
        setEditTagOpen(false);
        onRefresh();
        toast.success('标准标签已更新');
      } else {
        onTagsChange((prev) =>
          prev.map((t) =>
            t.id === editingTag.id
              ? {
                  ...t,
                  canonicalName: tagNameInput.trim(),
                  dimension: tagDimInput,
                  aliases,
                }
              : t,
          ),
        );
        setEditTagOpen(false);
        toast.success('标准标签已更新');
      }
    } catch (err) {
      toast.error(`更新标签失败：${formatApiError(err, '请求异常')}`);
    } finally {
      setSavingTag(false);
    }
  };

  const handleDeleteTag = async (tag: CanonicalTagRecord) => {
    const ok = await confirmDialog({
      title: `删除标签「${tag.canonicalName}」`,
      description: '删除后该标签及其同义词映射将被移除，且不可恢复。',
      confirmText: '确认删除',
      destructive: true,
    });
    if (!ok) return;
    if (isLiveMode) {
      try {
        await kbApi.deleteTag(kbId, tag.id);
        setEditTagOpen(false);
        onRefresh();
        toast.success('标准标签已删除');
      } catch (err) {
        toast.error(`删除标签失败：${formatApiError(err, '请求异常')}`);
      }
      return;
    }
    onTagsChange((prev) => prev.filter((t) => t.id !== tag.id));
    setEditTagOpen(false);
    toast.info('已删除标签');
  };

  return (
    <div className="flex min-h-0 flex-1 flex-col gap-3.5 overflow-hidden px-3.5 py-3.5 sm:gap-4 sm:px-6 sm:py-4">
      {errorBanner}
      <div className="grid shrink-0 grid-cols-2 gap-2.5 sm:gap-3.5 lg:grid-cols-4">
        {[
          { label: '标准标签总数', value: String(tags.length), cls: 'text-foreground' },
          {
            label: '待审核候选词',
            value: String(isLiveMode ? candidates.length : 12),
            cls: 'text-primary',
          },
          {
            label: '疑似冲突项',
            value: String(isLiveMode ? conflictCount : 2),
            cls: 'text-[var(--nw-warning-strong)]',
          },
          {
            label: '生效同义词组',
            value: String(tags.reduce((s, t) => s + t.aliases.length, 0)),
            cls: 'text-[var(--nw-success)]',
          },
        ].map((k) => (
          <div
            key={k.label}
            className="flex flex-col gap-1 rounded-xl border border-border bg-card px-4.5 py-3.5"
          >
            <span className="text-xs font-medium text-muted-foreground">{k.label}</span>
            <span className={cn('text-xl font-semibold tabular-nums', k.cls)}>{k.value}</span>
          </div>
        ))}
      </div>

      <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-hidden sm:gap-4 lg:flex-row">
        <div className="no-scrollbar flex shrink-0 items-center gap-1.5 overflow-x-auto lg:hidden">
          <button
            type="button"
            onClick={() => setActiveDim('all')}
            className={cn(
              'h-7 shrink-0 cursor-pointer rounded-full border px-2.5 text-xs whitespace-nowrap transition-colors',
              effectiveActiveDim === 'all'
                ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                : 'border-border bg-card text-foreground',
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
                'h-7 shrink-0 cursor-pointer rounded-full border px-2.5 text-xs whitespace-nowrap transition-colors',
                effectiveActiveDim === dim
                  ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                  : 'border-border bg-card text-foreground',
              )}
            >
              {getDimensionMeta(dim).label} ({tags.filter((t) => t.dimension === dim).length})
            </button>
          ))}
        </div>

        <aside className="hidden w-[220px] shrink-0 flex-col gap-1 overflow-y-auto overscroll-contain rounded-xl border border-border bg-card p-3 lg:flex">
          <span className="px-2 pb-1 text-xs font-semibold text-muted-foreground">
            按分类维度筛选
          </span>
          <button
            type="button"
            onClick={() => setActiveDim('all')}
            className={cn(
              'flex h-8 cursor-pointer items-center justify-between rounded-lg px-2.5 text-ui transition-colors',
              effectiveActiveDim === 'all'
                ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
                : 'text-muted-foreground hover:bg-muted',
            )}
          >
            <span>全部维度</span>
            <span className="text-xs tabular-nums">{tags.length}</span>
          </button>
          {dynamicDimensions.map((dim) => (
            <button
              key={dim}
              type="button"
              onClick={() => setActiveDim(dim)}
              className={cn(
                'flex h-8 cursor-pointer items-center justify-between rounded-lg px-2.5 text-ui transition-colors',
                effectiveActiveDim === dim
                  ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
                  : 'text-muted-foreground hover:bg-muted',
              )}
            >
              <span className="truncate">{getDimensionMeta(dim).label}</span>
              <span className="text-xs text-muted-foreground tabular-nums">
                {tags.filter((t) => t.dimension === dim).length}
              </span>
            </button>
          ))}
        </aside>

        <div className="flex min-w-0 flex-1 flex-col gap-3 overflow-hidden">
          <div className="flex shrink-0 flex-wrap items-center justify-between gap-2.5">
            <SearchInput
              value={tagSearch}
              onChange={setTagSearch}
              placeholder="搜索标准标签或别名..."
              className="w-full sm:w-[260px]"
            />
            <div className="flex flex-wrap items-center gap-2">
              <Button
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
                <Upload className="size-3.5" />
                导入词包
              </Button>
              <Button
                variant="outline"
                size="sm"
                disabled={!isLiveMode}
                title={!isLiveMode ? '演示模式不支持导出真实词包' : undefined}
                onClick={() => setExportOpen(true)}
              >
                <Download className="size-3.5" />
                导出词包
              </Button>
              <Button variant="outline" size="sm" onClick={() => void handleBootstrapLexicon()}>
                <Sparkles className="size-3.5" />
                文档自动发现
              </Button>
            </div>
          </div>

          <VirtualizedLexiconTable tags={filteredTags} onEditTag={openEditTag} />

          {isLiveMode && (
            <section
              aria-label="待审候选同义词"
              className="flex max-h-[240px] shrink-0 flex-col gap-2.5 overflow-hidden rounded-xl border border-border bg-card p-3.5"
            >
              <div className="flex shrink-0 flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <h3 className="text-ui font-semibold text-foreground">待审候选同义词</h3>
                  <StatusBadge tone={candidates.length > 0 ? 'info' : 'neutral'}>
                    {candidates.length} 条待审
                  </StatusBadge>
                </div>
                <span className="text-[11px] text-muted-foreground">
                  通过后立即生效；驳回后自动忽略，避免重复推荐
                </span>
              </div>
              {candidates.length === 0 ? (
                <p className="py-1 text-xs text-muted-foreground">
                  当前暂无待审候选同义词（文档发布后系统会在后台自动抽取术语与缩略语候选）。
                </p>
              ) : (
                <div className="overflow-auto overscroll-contain">
                  <table className="w-full min-w-[540px] border-collapse">
                    <thead>
                      <tr className="h-8 border-b border-border bg-[var(--nw-surface-muted)] text-left">
                        <th
                          scope="col"
                          className="px-3 text-[11px] font-semibold text-muted-foreground"
                        >
                          规范词
                        </th>
                        <th
                          scope="col"
                          className="px-3 text-[11px] font-semibold text-muted-foreground"
                        >
                          分类维度
                        </th>
                        <th
                          scope="col"
                          className="px-3 text-[11px] font-semibold text-muted-foreground"
                        >
                          候选同义词 / 简称
                        </th>
                        <th
                          scope="col"
                          className="px-3 text-[11px] font-semibold text-muted-foreground"
                        >
                          频次
                        </th>
                        <th
                          scope="col"
                          className="px-3 text-[11px] font-semibold text-muted-foreground"
                        >
                          审核操作
                        </th>
                      </tr>
                    </thead>
                    <tbody>
                      {candidates.map((cand) => {
                        const busy = reviewingCandidateUid === cand.concept_uid;
                        return (
                          <tr
                            key={cand.concept_uid}
                            className="h-10 border-b border-[var(--nw-border-subtle)] last:border-b-0"
                          >
                            <td className="px-3 text-xs font-medium whitespace-nowrap text-foreground">
                              {cand.canonical_name}
                              {cand.description && (
                                <span className="block max-w-[200px] truncate text-[11px] font-normal text-muted-foreground">
                                  {cand.description}
                                </span>
                              )}
                            </td>
                            <td className="px-3 whitespace-nowrap">
                              <StatusBadge tone="neutral" dense>
                                {getDimensionMeta(cand.dimension).label}
                              </StatusBadge>
                            </td>
                            <td className="px-3 text-xs text-muted-foreground">
                              {cand.aliases.join('，') || '—'}
                            </td>
                            <td className="px-3 text-xs whitespace-nowrap text-muted-foreground tabular-nums">
                              {cand.doc_freq} 篇
                            </td>
                            <td className="px-3 whitespace-nowrap">
                              <div className="flex items-center gap-2.5">
                                <Button
                                  variant="link"
                                  size="xs"
                                  className="h-auto p-0"
                                  disabled={busy}
                                  onClick={() => void handleReviewCandidate(cand, 'APPROVE')}
                                >
                                  通过
                                </Button>
                                <Button
                                  variant="link"
                                  size="xs"
                                  className="h-auto p-0 text-destructive"
                                  disabled={busy}
                                  onClick={() => void handleReviewCandidate(cand, 'REJECT')}
                                >
                                  驳回
                                </Button>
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

      <Dialog
        open={importOpen}
        onOpenChange={(open) => {
          setImportOpen(open);
          if (!open) {
            setImportErrors([]);
            setImportGeneralError('');
          }
        }}
      >
        <DialogContent className="sm:max-w-[520px]">
          <DialogHeader>
            <DialogTitle>导入词库包（YAML / CSV）</DialogTitle>
            <DialogDescription>
              批量导入分类标签维度与同义词定义；如存在格式错误或规格冲突，将整批回滚并逐行提示。
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-4">
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">词包格式</span>
                <Select
                  value={importFormat}
                  items={[
                    { value: 'yaml', label: 'YAML (.yaml / .yml)' },
                    { value: 'csv', label: 'CSV (.csv)' },
                  ]}
                  onValueChange={(v) => setImportFormat(v === 'csv' ? 'csv' : 'yaml')}
                >
                  <SelectTrigger aria-label="词包格式" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="yaml">YAML (.yaml / .yml)</SelectItem>
                    <SelectItem value="csv">CSV (.csv)</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="flex flex-col gap-1.5">
                <label
                  htmlFor="lexicon-package-file"
                  className="text-xs font-medium text-muted-foreground"
                >
                  从本地文件载入（可选）
                </label>
                <input
                  id="lexicon-package-file"
                  type="file"
                  accept=".yaml,.yml,.csv,.txt"
                  onChange={(e) => void handleImportPackageFileChange(e.target.files?.[0] ?? null)}
                  className="h-9 w-full text-xs text-muted-foreground file:mr-2 file:h-7 file:rounded-md file:border file:border-[var(--nw-border-strong)] file:bg-[var(--nw-surface-muted)] file:px-2.5 file:text-xs file:text-foreground"
                />
              </div>
            </div>

            <div className="flex flex-col gap-1.5">
              <label
                htmlFor="lexicon-package-content"
                className="text-xs font-medium text-muted-foreground"
              >
                词包内容（{importFormat.toUpperCase()}）
              </label>
              <Textarea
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
                className="font-mono text-xs md:text-xs"
              />
            </div>

            <div className="flex flex-col gap-1.5">
              <label
                htmlFor="lexicon-inherited-kbs"
                className="text-xs font-medium text-muted-foreground"
              >
                只读继承公共模板库 ID（可选，逗号分隔）
              </label>
              <Input
                id="lexicon-inherited-kbs"
                value={importInheritedKbs}
                onChange={(e) => setImportInheritedKbs(e.target.value)}
                placeholder="例如：tenant-public-template"
              />
            </div>

            {(importErrors.length > 0 || importGeneralError) && (
              <Alert variant="destructive" className="p-3">
                <AlertDescription className="flex flex-col gap-1.5 text-xs">
                  <div className="font-semibold">词包校验失败，整批已原子回滚：</div>
                  {importGeneralError && <div>{importGeneralError}</div>}
                  {importErrors.length > 0 && (
                    <ul className="flex max-h-[140px] list-disc flex-col gap-1 overflow-y-auto pl-4">
                      {importErrors.map((err, idx) => (
                        <li key={`${err.line}-${err.field}-${idx}`}>
                          {err.line > 0 ? `第 ${err.line} 行` : '校验项'}
                          {err.field ? ` ${err.field}` : ''}：{err.reason}
                        </li>
                      ))}
                    </ul>
                  )}
                </AlertDescription>
              </Alert>
            )}
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setImportOpen(false)}>
              取消
            </Button>
            <Button
              size="sm"
              loading={importingPackage}
              disabled={!importContent.trim() || !isLiveMode}
              onClick={() => void handleImportLexiconPackage()}
            >
              {importingPackage ? '导入校验中...' : '确认导入'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={exportOpen} onOpenChange={setExportOpen}>
        <DialogContent className="sm:max-w-[460px]">
          <DialogHeader>
            <DialogTitle>导出词库包</DialogTitle>
            <DialogDescription>
              导出当前知识库的分类维度标签与受控同义词包，可直接迁移导入其他知识库。
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-4">
            <div className="flex flex-col gap-1.5">
              <span className="text-xs font-medium text-muted-foreground">导出格式</span>
              <Select
                value={exportFormat}
                items={[
                  { value: 'yaml', label: 'YAML (.yaml)' },
                  { value: 'csv', label: 'CSV (.csv)' },
                ]}
                onValueChange={(v) => setExportFormat(v === 'csv' ? 'csv' : 'yaml')}
              >
                <SelectTrigger aria-label="导出格式" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="yaml">YAML (.yaml)</SelectItem>
                  <SelectItem value="csv">CSV (.csv)</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="flex items-center justify-between gap-3 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
              <div className="flex flex-col">
                <span className="text-ui font-medium text-foreground">包含继承的公共模板词条</span>
                <span className="text-xs text-muted-foreground">默认仅导出当前知识库自有定义</span>
              </div>
              <Switch
                checked={exportIncludeInherited}
                onCheckedChange={setExportIncludeInherited}
                aria-label="包含继承的公共模板词条"
              />
            </div>
          </div>
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setExportOpen(false)}>
              取消
            </Button>
            <Button
              size="sm"
              loading={exportingPackage}
              disabled={!isLiveMode}
              onClick={() => void handleExportLexiconPackage()}
            >
              {exportingPackage ? '导出中...' : '导出并下载'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={editTagOpen} onOpenChange={setEditTagOpen}>
        <DialogContent className="sm:max-w-[500px]">
          <DialogHeader>
            <DialogTitle>编辑标准标签</DialogTitle>
            <DialogDescription>修改当前知识库内的标签名称、分类维度与同义词。</DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-4">
            <FormField id="tag-canonical-input" label="标签名称" required>
              <Input
                id="tag-canonical-input"
                value={tagNameInput}
                onChange={(e) => setTagNameInput(e.target.value)}
              />
            </FormField>
            <div className="flex flex-col gap-1.5">
              <span className="text-xs font-medium text-muted-foreground">分类维度</span>
              <Select
                value={tagDimInput}
                items={editDimOptions}
                onValueChange={(v) => {
                  if (typeof v === 'string') setTagDimInput(v);
                }}
              >
                <SelectTrigger aria-label="分类维度" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {editDimOptions.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <FormField id="tag-aliases-input" label="同义词与简称（逗号分隔）">
              <Input
                id="tag-aliases-input"
                value={tagAliasInput}
                onChange={(e) => setTagAliasInput(e.target.value)}
              />
            </FormField>
          </div>
          <DialogFooter className="sm:justify-between">
            <Button
              variant="ghost"
              size="sm"
              disabled={savingTag}
              className="text-destructive hover:bg-[var(--nw-error-bg)] hover:text-destructive"
              onClick={() => {
                if (editingTag) void handleDeleteTag(editingTag);
              }}
            >
              <Trash2 className="size-3.5" />
              删除标签
            </Button>
            <div className="flex items-center gap-2">
              <Button
                variant="outline"
                size="sm"
                disabled={savingTag}
                onClick={() => setEditTagOpen(false)}
              >
                取消
              </Button>
              <Button size="sm" loading={savingTag} onClick={() => void handleSaveTag()}>
                保存修改
              </Button>
            </div>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
