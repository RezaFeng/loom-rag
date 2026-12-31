import {
  Activity,
  ChevronRight,
  Database,
  FileText,
  Plug,
  Plus,
  Search,
  Sparkles,
} from 'lucide-react';
import { useMemo } from 'react';
import { EmptyState } from '@/components/EmptyState';
import { PageShell } from '@/components/PageShell';
import { StatusBadge } from '@/components/StatusBadge';
import { Button } from '@/components/ui/button';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { getIngestStatusDisplay } from '@/lib/status-labels';
import { cn, formatRelativeTime } from '@/lib/utils';
import type { DocumentRecord, KnowledgeBaseSummary, NavSection } from '@/types/console';

export interface HomePageProps {
  kbs: KnowledgeBaseSummary[];
  documents: DocumentRecord[];
  onlineEngineText: string;
  onOpenCreateKb: () => void;
  onSelectDocument?: (doc: DocumentRecord) => void;
  onEnterKb: (kbId: string, initialTab?: 'docs' | 'config') => void;
  onNavigate: (section: NavSection, subTab?: string) => void;
}

export function HomePage({
  kbs,
  documents,
  onlineEngineText,
  onOpenCreateKb,
  onSelectDocument,
  onEnterKb,
  onNavigate,
}: HomePageProps) {
  const sortedKbs = useMemo(
    () => kbs.toSorted((a, b) => (b.updatedAt || '').localeCompare(a.updatedAt || '')),
    [kbs],
  );
  const totalDocs = kbs.reduce((sum, kb) => sum + kb.docCount, 0);
  const parsingCount = documents.filter(
    (d) => d.ingestStatus === 'PROCESSING' || d.ingestStatus === 'QUEUED',
  ).length;
  const recentDocs = documents.slice(0, 6);
  const engineHealthy =
    onlineEngineText !== '不可用' &&
    onlineEngineText !== '依赖异常' &&
    !onlineEngineText.startsWith('0/');

  const kpis = [
    {
      label: '知识库总数',
      value: String(kbs.length),
      hint: kbs.length > 0 ? '点击下方卡片进入管理' : '点击「新建知识库」创建',
      icon: Database,
      tone: 'bg-[var(--nw-primary-subtle)] text-primary',
      onClick: undefined,
    },
    {
      label: '有效文档',
      value: String(totalDocs),
      hint: '全部知识库文档合计',
      icon: FileText,
      tone: 'bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
      onClick: undefined,
    },
    {
      label: '解析中任务',
      value: String(parsingCount),
      hint: '近期文档处理队列',
      icon: Activity,
      tone: 'bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
      onClick: () => onNavigate('monitor'),
    },
    {
      label: '服务引擎',
      value: onlineEngineText,
      hint: engineHealthy ? '点击查看运行监控' : '请前往监控页排查异常',
      icon: Sparkles,
      tone: engineHealthy
        ? 'bg-[var(--nw-private-bg)] text-[var(--nw-private)]'
        : 'bg-[var(--nw-danger-bg)] text-destructive',
      onClick: () => onNavigate('monitor'),
    },
  ];

  return (
    <div className="flex-1 overflow-y-auto overscroll-contain">
      <PageShell className="gap-4 sm:gap-5">
        <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 lg:grid-cols-4">
          {kpis.map((item) => {
            const Icon = item.icon;
            const body = (
              <>
                <div className="flex min-w-0 flex-col gap-1 text-left">
                  <span className="text-xs font-medium text-muted-foreground">{item.label}</span>
                  <span className="text-xl leading-tight font-semibold tracking-tight text-foreground tabular-nums">
                    {item.value}
                  </span>
                  <span className="text-xs text-muted-foreground">{item.hint}</span>
                </div>
                <span
                  className={cn(
                    'inline-flex size-9 shrink-0 items-center justify-center rounded-lg',
                    item.tone,
                  )}
                >
                  <Icon className="size-4" aria-hidden="true" />
                </span>
              </>
            );
            return item.onClick ? (
              <button
                key={item.label}
                type="button"
                onClick={item.onClick}
                className="flex cursor-pointer items-start justify-between gap-3 rounded-xl border border-border bg-card px-4.5 py-4 transition-colors hover:border-[var(--nw-border-strong)] hover:bg-[var(--nw-surface-muted)]"
              >
                {body}
              </button>
            ) : (
              <div
                key={item.label}
                className="flex items-start justify-between gap-3 rounded-xl border border-border bg-card px-4.5 py-4"
              >
                {body}
              </div>
            );
          })}
        </div>

        <section className="flex flex-col gap-3">
          <div className="flex items-center justify-between gap-3">
            <h1 className="text-base font-semibold text-foreground">我的知识库</h1>
            <span className="text-xs text-muted-foreground">按最近更新时间排序</span>
          </div>

          {sortedKbs.length === 0 ? (
            <div className="rounded-xl border border-border bg-card">
              <EmptyState
                compact
                title="暂无知识库"
                description="新建知识库后即可上传文档、检索测试和配置对外接口。"
                action={
                  <Button size="sm" onClick={onOpenCreateKb}>
                    <Plus className="size-3.5" />
                    新建知识库
                  </Button>
                }
              />
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-3.5 md:grid-cols-2">
              {sortedKbs.map((kb) => (
                <article
                  key={kb.kbId}
                  className="flex flex-col gap-3.5 rounded-xl border border-border bg-card px-5 py-4.5 transition-colors hover:border-[var(--nw-border-strong)]"
                >
                  <div className="flex items-center justify-between gap-3">
                    <div className="flex min-w-0 items-center gap-3">
                      <span className="inline-flex size-9 shrink-0 items-center justify-center rounded-lg bg-[var(--nw-primary-subtle)] text-primary">
                        <Database className="size-4" aria-hidden="true" />
                      </span>
                      <h2 className="truncate text-base font-semibold text-foreground">
                        {kb.name}
                      </h2>
                    </div>
                    <StatusBadge tone={kb.status === 'parsing' ? 'warning' : 'success'}>
                      {kb.status === 'parsing' ? '解析中' : '正常'}
                    </StatusBadge>
                  </div>

                  <div className="flex flex-wrap items-center gap-1.5">
                    <StatusBadge tone="neutral">{kb.docCount} 篇</StatusBadge>
                    <StatusBadge tone="neutral">{kb.configVersion}</StatusBadge>
                    {kb.ontologyEnabled && <StatusBadge tone="violet">已开启本体规则</StatusBadge>}
                  </div>

                  <div className="flex flex-wrap items-center justify-between gap-2.5 pt-1 sm:gap-3">
                    <div className="flex min-w-0 flex-col">
                      <span className="truncate text-xs text-foreground">{kb.templateName}</span>
                      <span
                        title={kb.updatedAt}
                        className="text-xs text-muted-foreground tabular-nums"
                      >
                        {formatRelativeTime(kb.updatedAt)} 更新
                      </span>
                    </div>
                    <div className="flex shrink-0 items-center gap-2">
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() => onEnterKb(kb.kbId, 'config')}
                      >
                        库配置
                      </Button>
                      <Button size="sm" onClick={() => onEnterKb(kb.kbId, 'docs')}>
                        进入库
                      </Button>
                    </div>
                  </div>
                </article>
              ))}
            </div>
          )}
        </section>

        <div className="grid grid-cols-1 gap-4 lg:grid-cols-[minmax(0,1fr)_320px]">
          <section className="flex flex-col overflow-hidden rounded-xl border border-border bg-card">
            <div className="flex items-center justify-between border-b border-border px-5 py-3.5">
              <h2 className="text-sm font-semibold text-foreground">最近解析动态</h2>
              <span className="text-xs text-muted-foreground">点击行查看原文与解析详情</span>
            </div>
            <Table className="min-w-[540px]">
              <TableHeader className="bg-[var(--nw-surface-muted)]">
                <TableRow className="hover:bg-transparent">
                  <TableHead className="px-4">文档名称</TableHead>
                  <TableHead className="px-4">所属知识库</TableHead>
                  <TableHead className="px-4">状态</TableHead>
                  <TableHead className="px-4">更新时间</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {recentDocs.length === 0 ? (
                  <TableRow className="hover:bg-transparent">
                    <TableCell
                      colSpan={4}
                      className="py-10 text-center text-xs text-muted-foreground"
                    >
                      暂无文档解析记录，进入知识库上传文档后将在此显示进度。
                    </TableCell>
                  </TableRow>
                ) : (
                  recentDocs.map((doc) => {
                    const kbName = kbs.find((k) => k.kbId === doc.kbId)?.name ?? doc.kbId;
                    const activeVer =
                      doc.activeVersion ?? (doc.lifecycleStatus === 'ACTIVE' ? 1 : 0);
                    const isVisible =
                      doc.visible ?? (activeVer > 0 && doc.lifecycleStatus === 'ACTIVE');
                    const hasLive =
                      isVisible && activeVer > 0 && doc.lifecycleStatus !== 'ABOLISHED';
                    const latestRunStatus =
                      doc.latestRun?.runStatus ?? doc.runStatus ?? doc.ingestStatus;
                    const latestOutcome = doc.latestRun?.outcome;
                    const isDegraded =
                      latestOutcome === 'DEGRADED' ||
                      doc.ingestStatus === 'COMPLETED_WITH_DEGRADATION';
                    const runDisp = isDegraded
                      ? getIngestStatusDisplay('COMPLETED_WITH_DEGRADATION')
                      : getIngestStatusDisplay(latestRunStatus);
                    const hasNewerUpdateIssue = [
                      'FAILED',
                      'POISONED',
                      'RUNNING',
                      'PROCESSING',
                      'QUEUED',
                      'RETRY_WAIT',
                      'CANCELLED',
                    ].includes(String(latestRunStatus).toUpperCase());
                    return (
                      <TableRow
                        key={doc.docUid}
                        onClick={() => onSelectDocument?.(doc)}
                        className={cn(
                          onSelectDocument && 'cursor-pointer hover:bg-[var(--nw-surface-muted)]',
                        )}
                      >
                        <TableCell className="max-w-[280px] truncate px-4 text-ui font-medium text-foreground">
                          {doc.title}
                        </TableCell>
                        <TableCell className="px-4 text-xs text-muted-foreground">
                          {kbName}
                        </TableCell>
                        <TableCell className="px-4">
                          {doc.lifecycleStatus === 'ABOLISHED' ? (
                            <StatusBadge tone="neutral">已废止</StatusBadge>
                          ) : hasLive ? (
                            <div className="flex flex-wrap items-center gap-1.5">
                              <StatusBadge tone={isDegraded ? 'warning' : 'success'}>
                                {isDegraded ? '降级可检索' : '可检索'}
                              </StatusBadge>
                              {hasNewerUpdateIssue && (
                                <StatusBadge tone={runDisp.tone}>新版{runDisp.label}</StatusBadge>
                              )}
                              {doc.latestRun?.errorCode && (
                                <span
                                  className="font-mono text-[11px] text-destructive"
                                  title={doc.latestRun.errorDetail || doc.latestRun.errorCode}
                                  onClick={(e) => e.stopPropagation()}
                                >
                                  {doc.latestRun.errorCode}
                                </span>
                              )}
                            </div>
                          ) : (
                            <div className="flex flex-wrap items-center gap-1.5">
                              <StatusBadge tone={runDisp.tone}>{runDisp.label}</StatusBadge>
                              {doc.latestRun?.errorCode && (
                                <span
                                  className="font-mono text-[11px] text-destructive"
                                  title={doc.latestRun.errorDetail || doc.latestRun.errorCode}
                                  onClick={(e) => e.stopPropagation()}
                                >
                                  {doc.latestRun.errorCode}
                                </span>
                              )}
                            </div>
                          )}
                        </TableCell>
                        <TableCell
                          title={doc.updatedAt}
                          className="px-4 text-xs whitespace-nowrap text-muted-foreground tabular-nums"
                        >
                          {formatRelativeTime(doc.updatedAt)}
                        </TableCell>
                      </TableRow>
                    );
                  })
                )}
              </TableBody>
            </Table>
          </section>

          <section className="flex flex-col gap-2.5 rounded-xl border border-border bg-card p-4">
            <h2 className="px-1 pb-1 text-sm font-semibold text-foreground">快捷入口</h2>
            {[
              {
                title: '检索测试',
                desc: '输入问题验证召回结果与检索链路',
                icon: Search,
                tone: 'bg-[var(--nw-primary-subtle)] text-primary',
                onClick: () => onNavigate('retrieval', 'diagnostics'),
              },
              {
                title: '开放接入',
                desc: '选择知识库并复制接口地址供外部应用调用',
                icon: Plug,
                tone: 'bg-[var(--nw-private-bg)] text-[var(--nw-private)]',
                onClick: () => onNavigate('integrations', 'mcp'),
              },
            ].map((entry) => {
              const Icon = entry.icon;
              return (
                <button
                  key={entry.title}
                  type="button"
                  onClick={entry.onClick}
                  className="flex w-full cursor-pointer items-center gap-3 rounded-lg border border-border bg-card p-3 text-left transition-[background-color,border-color] hover:border-[var(--nw-border-strong)] hover:bg-[var(--nw-surface-muted)]"
                >
                  <span
                    className={cn(
                      'inline-flex size-9 shrink-0 items-center justify-center rounded-lg',
                      entry.tone,
                    )}
                  >
                    <Icon className="size-4" aria-hidden="true" />
                  </span>
                  <span className="flex min-w-0 flex-1 flex-col">
                    <span className="text-ui font-semibold text-foreground">{entry.title}</span>
                    <span className="truncate text-xs text-muted-foreground">{entry.desc}</span>
                  </span>
                  <ChevronRight
                    className="size-4 shrink-0 text-[var(--nw-folder)]"
                    aria-hidden="true"
                  />
                </button>
              );
            })}
          </section>
        </div>
      </PageShell>
    </div>
  );
}
