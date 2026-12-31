import { Play, Plus, RefreshCw } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  formatApiError,
  formatEventTypeLabel,
  getSavedApiKey,
  kbApi,
  mapCredentialRow,
  mapTableMeta,
  setSavedApiKey,
} from '@/api/client';
import { callMcpTool, type McpCallResponse, type McpToolName } from '@/api/mcp-client';
import { confirmDialog } from '@/components/ConfirmDialog';
import { CopyActionButton } from '@/components/CopyActionButton';
import { EmptyState } from '@/components/EmptyState';
import { FormField, IDENTIFIER_INPUT_PROPS } from '@/components/FieldLabel';
import { PageShell } from '@/components/PageShell';
import { SegmentedControl } from '@/components/SegmentedControl';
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
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table';
import { INITIAL_CREDENTIALS, INITIAL_EVENTS, INITIAL_STRUCTURED_TABLES } from '@/data/demo-data';
import { cn } from '@/lib/utils';
import type {
  ApiCredentialRow,
  DocumentRecord,
  KnowledgeBaseSummary,
  StructuredTableMeta,
  SystemEventRow,
} from '@/types/console';

const TOOL_CARDS: Array<{ name: McpToolName; title: string; desc: string }> = [
  { name: 'kb_list_kbs', title: '列出知识库', desc: '查看已授权知识库' },
  { name: 'kb_search', title: '检索文档', desc: '关键词与语义混合检索' },
  { name: 'kb_inspect_doc', title: '查看目录', desc: '获取文档章节结构' },
  { name: 'kb_read', title: '精读正文', desc: '读取指定条款原文' },
  { name: 'kb_query_table', title: '查询表格', desc: '按条件筛选表格行' },
  { name: 'kb_verify_process', title: '校验流程', desc: '按规则检查操作合规' },
];

export interface IntegrationsPageProps {
  kbId: string;
  kbs?: KnowledgeBaseSummary[];
  onChangeKb?: (kbId: string) => void;
  isLiveMode: boolean;
  documents?: DocumentRecord[];
  activeTab: 'mcp' | 'rest' | 'events';
  keysOpen: boolean;
  onKeysOpenChange: (open: boolean) => void;
}

export function IntegrationsPage({
  kbId,
  kbs = [],
  onChangeKb,
  isLiveMode,
  documents = [],
  activeTab,
  keysOpen,
  onKeysOpenChange,
}: IntegrationsPageProps) {
  const [mcpScopeMode, setMcpScopeMode] = useState<'single' | 'all'>('single');
  const [selectedTool, setSelectedTool] = useState<McpToolName>('kb_search');
  const [kbKeywordInput, setKbKeywordInput] = useState('');
  const [tables, setTables] = useState<StructuredTableMeta[]>(
    isLiveMode ? [] : INITIAL_STRUCTURED_TABLES,
  );
  const [selectedTableUid, setSelectedTableUid] = useState(
    isLiveMode ? '' : INITIAL_STRUCTURED_TABLES[0].tableUid,
  );
  const [searchQuery, setSearchQuery] = useState(isLiveMode ? '' : 'L3 核心系统权限复核周期');
  const [docUidInput, setDocUidInput] = useState(
    isLiveMode ? (documents[0]?.docUid ?? '') : 'doc-access-policy-2025',
  );
  const [nodeIdInput, setNodeIdInput] = useState(isLiveMode ? '' : 'n-2-2');
  const [filtersJson, setFiltersJson] = useState(
    isLiveMode ? '[]' : '[{"column":"权限级别","op":"contains","value":"L3"}]',
  );
  const [limitInput, setLimitInput] = useState('20');
  const [processCodeInput, setProcessCodeInput] = useState(
    isLiveMode ? '' : 'proc_data_export_approval',
  );
  const [proposedActionInput, setProposedActionInput] = useState(
    isLiveMode ? 'approve' : 'export_batch',
  );
  const [currentStageInput, setCurrentStageInput] = useState(isLiveMode ? '' : 'department_review');
  const [actorRoleInput, setActorRoleInput] = useState('');
  const [factsJsonInput, setFactsJsonInput] = useState(
    isLiveMode ? '{}' : '{"export_rows":1200,"cross_department":true}',
  );

  const [calling, setCalling] = useState(false);
  const [response, setResponse] = useState<McpCallResponse | null>(null);
  const [events, setEvents] = useState<SystemEventRow[]>(isLiveMode ? [] : INITIAL_EVENTS);
  const [eventsLoading, setEventsLoading] = useState(false);
  const [eventsError, setEventsError] = useState<string | null>(null);

  const [credentials, setCredentials] = useState<ApiCredentialRow[]>(
    isLiveMode ? [] : INITIAL_CREDENTIALS,
  );
  const [newKeyName, setNewKeyName] = useState('');
  const [localTokenInput, setLocalTokenInput] = useState(getSavedApiKey());
  const [revealedSecret, setRevealedSecret] = useState<{ name: string; secret: string } | null>(
    null,
  );
  const [secretCopied, setSecretCopied] = useState(false);

  const originBase =
    typeof window !== 'undefined' ? window.location.origin : 'http://127.0.0.1:8080';
  const mcpScopeValue = mcpScopeMode === 'all' ? '*' : kbId;
  const boundMcpUrl =
    mcpScopeMode === 'all'
      ? `${originBase}/mcp?kb_id=*`
      : `${originBase}/mcp?kb_id=${encodeURIComponent(kbId)}`;
  const activeKbName = kbs.find((item) => item.kbId === kbId)?.name ?? kbId;

  const loadEvents = useCallback(() => {
    setEventsLoading(true);
    setEventsError(null);
    kbApi
      .getEvents(kbId, 0, 50)
      .then((res) => {
        const list = (res.events ?? []) as Array<Record<string, unknown>>;
        setEvents(
          list.map((ev, idx) => ({
            seq: Number(ev.seq ?? idx + 1),
            time: ev.created_at ? String(ev.created_at) : `—`,
            queueLabel: formatEventTypeLabel(String(ev.event_type ?? '变更事件')),
            title: `文档 ${String(ev.doc_uid ?? '')} 版本 ${String(ev.doc_version ?? 1)}`,
            statusLabel:
              Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? '已完成' : '待投递',
            tone: Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? 'success' : 'info',
            durationLabel: '实时',
          })),
        );
      })
      .catch((err) => {
        if (isLiveMode) {
          setEvents([]);
          setEventsError(formatApiError(err, '加载变更事件失败'));
        }
      })
      .finally(() => {
        setEventsLoading(false);
      });
  }, [kbId, isLiveMode]);

  const effectiveDocUid =
    docUidInput || (isLiveMode ? (documents[0]?.docUid ?? '') : 'doc-access-policy-2025');
  const effectiveSearchQuery =
    searchQuery ||
    (isLiveMode ? (documents[0]?.title.replace(/\.[^.]+$/, '') ?? '') : 'L3 核心系统权限复核周期');

  useEffect(() => {
    let active = true;
    kbApi
      .listTables(kbId)
      .then((rows) => {
        if (!active) return;
        const mapped = mapTableMeta(rows);
        setTables(mapped);
        setSelectedTableUid(mapped[0]?.tableUid ?? '');
        if (isLiveMode) setFiltersJson('[]');
      })
      .catch(() => {
        if (active && isLiveMode) {
          setTables([]);
          setSelectedTableUid('');
        }
      });
    if (isLiveMode) {
      kbApi
        .listCredentials()
        .then((rows) => {
          if (active) setCredentials(rows.map(mapCredentialRow));
        })
        .catch(() => {
          if (active) setCredentials([]);
        });
    }
    if (activeTab === 'events') {
      kbApi
        .getEvents(kbId, 0, 50)
        .then((res) => {
          if (!active) return;
          setEventsError(null);
          const list = (res.events ?? []) as Array<Record<string, unknown>>;
          setEvents(
            list.map((ev, idx) => ({
              seq: Number(ev.seq ?? idx + 1),
              time: ev.created_at ? String(ev.created_at) : `—`,
              queueLabel: formatEventTypeLabel(String(ev.event_type ?? '变更事件')),
              title: `文档 ${String(ev.doc_uid ?? '')} 版本 ${String(ev.doc_version ?? 1)}`,
              statusLabel:
                Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? '已完成' : '待投递',
              tone: Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? 'success' : 'info',
              durationLabel: '实时',
            })),
          );
        })
        .catch((err) => {
          if (active && isLiveMode) {
            setEvents([]);
            setEventsError(formatApiError(err, '加载变更事件失败'));
          }
        });
    }
    return () => {
      active = false;
    };
  }, [kbId, activeTab, isLiveMode]);

  const handleInvoke = async () => {
    setCalling(true);
    let args: Record<string, unknown> = {};
    if (selectedTool === 'kb_list_kbs') {
      args = kbKeywordInput.trim() ? { keyword: kbKeywordInput.trim() } : {};
    } else if (selectedTool === 'kb_search') {
      args = { query: effectiveSearchQuery, top_k: 5 };
    } else if (selectedTool === 'kb_inspect_doc') {
      args = { doc_uid: effectiveDocUid };
    } else if (selectedTool === 'kb_read') {
      args = { doc_uid: effectiveDocUid, node_id: nodeIdInput || undefined };
    } else if (selectedTool === 'kb_verify_process') {
      let parsedFacts: Record<string, unknown> = {};
      try {
        const candidate = JSON.parse(factsJsonInput);
        if (candidate && typeof candidate === 'object' && !Array.isArray(candidate)) {
          parsedFacts = candidate as Record<string, unknown>;
        }
      } catch {
        toast.warning('事实上下文 JSON 格式不正确，已按空对象执行');
      }
      args = {
        process_code: processCodeInput.trim(),
        proposed_action: proposedActionInput.trim(),
        ...(currentStageInput.trim() ? { current_stage: currentStageInput.trim() } : {}),
        ...(actorRoleInput.trim() ? { actor_role: actorRoleInput.trim() } : {}),
        facts: parsedFacts,
      };
    } else {
      let parsedFilters: unknown[] = [];
      try {
        parsedFilters = JSON.parse(filtersJson);
      } catch {
        toast.warning('过滤条件 JSON 格式不正确，已按空筛选执行');
      }
      args = {
        table_uid: selectedTableUid,
        filters: parsedFilters,
        limit: Math.min(50, Math.max(1, Number(limitInput) || 20)),
        auto_correct_columns: true,
      };
    }
    const res = await callMcpTool(mcpScopeValue, selectedTool, args, {
      allowOfflineFallback: !isLiveMode,
    });
    setResponse(res);
    setCalling(false);
  };

  const handleCreateCredential = async () => {
    const label = newKeyName.trim() || `接入凭证 ${credentials.length + 1}`;
    if (isLiveMode) {
      try {
        const created = await kbApi.createCredential({ name: label, scope: 'retrieve_only' });
        setCredentials((prev) => [mapCredentialRow(created), ...prev]);
        setNewKeyName('');
        const secretOnce =
          typeof created.secret_once === 'string' ? created.secret_once.trim() : '';
        if (secretOnce) {
          setRevealedSecret({ name: label, secret: secretOnce });
          setSecretCopied(false);
          toast.warning('凭证已创建，请立即复制保存一次性明文密钥');
        } else {
          toast.success('已创建并持久化开放接入凭证');
        }
      } catch (err) {
        toast.error(`创建凭证失败：${err instanceof Error ? err.message : '请求异常'}`);
      }
      return;
    }
    const rand = Math.random().toString(16).slice(2, 6);
    const tail = Math.random().toString(16).slice(2, 6);
    const demoSecret = `rk_demo_${rand}${tail}${Date.now().toString(16)}`;
    setCredentials((prev) => [
      {
        id: `cred-${Date.now()}`,
        name: label,
        prefix: `lk-rag-${rand}...${tail}`,
        scope: 'retrieve_only',
        scopeLabel: '仅限检索',
        createdAt: new Date().toISOString().slice(0, 10),
        revoked: false,
      },
      ...prev,
    ]);
    setRevealedSecret({ name: label, secret: demoSecret });
    setSecretCopied(false);
    setNewKeyName('');
    toast.success('已生成本地测试凭证，请及时复制保存');
  };

  const handleCloseKeysSheet = async () => {
    if (revealedSecret && !secretCopied) {
      const ok = await confirmDialog({
        title: '确认关闭密钥窗口',
        description: '一次性明文密钥尚未标记保存，关闭后将无法再次查看完整密钥。',
        confirmText: '确认关闭',
        cancelText: '返回复制',
        destructive: true,
      });
      if (!ok) return;
    }
    setRevealedSecret(null);
    setSecretCopied(false);
    onKeysOpenChange(false);
  };

  const handleRevokeCredential = async (cred: ApiCredentialRow) => {
    const ok = await confirmDialog({
      title: '吊销接入凭证',
      description: `吊销后“${cred.name}”将立即失效，使用该密钥的外部应用将无法继续检索。`,
      confirmText: '确认吊销',
      destructive: true,
    });
    if (!ok) return;
    if (isLiveMode) {
      try {
        await kbApi.revokeCredential(cred.id);
        setCredentials((prev) => prev.map((c) => (c.id === cred.id ? { ...c, revoked: true } : c)));
        toast.warning('已吊销该凭证');
      } catch (err) {
        toast.error(`吊销失败：${formatApiError(err, '请求异常')}`);
      }
      return;
    }
    setCredentials((prev) => prev.map((c) => (c.id === cred.id ? { ...c, revoked: true } : c)));
    toast.warning('已吊销该凭证');
  };

  const difySnippet = useMemo(
    () =>
      `Authorization: Bearer <API_KEY>\nContent-Type: application/json\n\n${JSON.stringify(
        {
          knowledge_id: kbId,
          query: 'L3 核心系统权限复核周期',
          retrieval_setting: { top_k: 5, score_threshold: 0.2 },
        },
        null,
        2,
      )}`,
    [kbId],
  );
  const metaJson = useMemo(
    () => JSON.stringify(response?.metaCitations ?? { citations: {} }, null, 2),
    [response?.metaCitations],
  );
  const responseResultJson = useMemo(
    () => (response ? JSON.stringify(response.result, null, 2) : null),
    [response],
  );

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      {activeTab === 'rest' ? (
        <div className="flex-1 overflow-y-auto overscroll-contain">
          <PageShell className="max-w-[960px] gap-4">
            {[
              { label: 'MCP 服务地址（当前目标知识库）', tag: 'Streamable HTTP', url: boundMcpUrl },
              {
                label: 'MCP 服务地址（授权全部知识库）',
                tag: 'Streamable HTTP',
                url: `${originBase}/mcp?kb_id=*`,
              },
              {
                label: 'Dify 外部知识库接口',
                tag: 'REST JSON',
                url: `${originBase}/v1/dify/retrieval`,
              },
              { label: '标准混合检索接口', tag: 'REST JSON', url: `${originBase}/v1/retrieve` },
            ].map((ep) => (
              <div
                key={ep.label}
                className="flex flex-col gap-2 rounded-xl border border-border bg-card p-4"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="text-ui font-semibold text-foreground">{ep.label}</span>
                  <StatusBadge tone="info">{ep.tag}</StatusBadge>
                </div>
                <div className="flex items-center justify-between gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2">
                  <code className="truncate font-mono text-xs text-foreground">{ep.url}</code>
                  <CopyActionButton text={ep.url} buttonText="复制" label={`复制 ${ep.label}`} />
                </div>
              </div>
            ))}

            <div className="flex flex-col gap-2.5 rounded-xl border border-border bg-card p-4">
              <div className="flex items-center justify-between">
                <span className="text-ui font-semibold text-foreground">
                  Dify 检索请求示例（需携带 Bearer 密钥）
                </span>
                <CopyActionButton text={difySnippet} buttonText="复制示例" label="复制示例" />
              </div>
              <pre className="overflow-x-auto rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5 font-mono text-xs leading-relaxed text-foreground">
                {difySnippet}
              </pre>
            </div>
          </PageShell>
        </div>
      ) : activeTab === 'events' ? (
        <div className="flex-1 overflow-y-auto overscroll-contain">
          <PageShell className="gap-4">
            {eventsError && (
              <Alert variant="destructive">
                <AlertDescription>{eventsError}</AlertDescription>
              </Alert>
            )}
            <div className="overflow-hidden rounded-xl border border-border bg-card">
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-4 py-3.5 sm:px-5">
                <h2 className="text-sm font-semibold text-foreground">变更事件记录</h2>
                <div className="flex items-center gap-2">
                  <StatusBadge tone="info">支持按序号增量拉取</StatusBadge>
                  <Button variant="outline" size="sm" loading={eventsLoading} onClick={loadEvents}>
                    {!eventsLoading && <RefreshCw className="size-3.5" />}
                    刷新
                  </Button>
                </div>
              </div>
              <Table className="min-w-[540px]">
                <TableHeader className="bg-[var(--nw-surface-muted)]">
                  <TableRow className="hover:bg-transparent">
                    <TableHead className="px-4">序号</TableHead>
                    <TableHead className="px-4">事件类型</TableHead>
                    <TableHead className="px-4">变更摘要</TableHead>
                    <TableHead className="px-4">时间</TableHead>
                    <TableHead className="px-4">状态</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {events.length === 0 ? (
                    <TableRow className="hover:bg-transparent">
                      <TableCell colSpan={5} className="p-0">
                        <EmptyState compact title="暂无变更事件记录" />
                      </TableCell>
                    </TableRow>
                  ) : (
                    events.map((ev) => (
                      <TableRow key={ev.seq}>
                        <TableCell className="px-4 font-mono text-xs text-muted-foreground tabular-nums">
                          {ev.seq}
                        </TableCell>
                        <TableCell className="px-4">
                          <StatusBadge tone="neutral">{ev.queueLabel}</StatusBadge>
                        </TableCell>
                        <TableCell className="px-4 text-ui text-foreground">{ev.title}</TableCell>
                        <TableCell className="px-4 text-xs text-muted-foreground tabular-nums">
                          {ev.time}
                        </TableCell>
                        <TableCell className="px-4">
                          <StatusBadge tone={ev.tone === 'success' ? 'success' : 'info'}>
                            {ev.statusLabel}
                          </StatusBadge>
                        </TableCell>
                      </TableRow>
                    ))
                  )}
                </TableBody>
              </Table>
            </div>
          </PageShell>
        </div>
      ) : (
        <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto overscroll-contain bg-[var(--nw-page-bg)] p-3.5 sm:p-5 lg:overflow-hidden">
          <section className="flex shrink-0 flex-col gap-3 rounded-xl border border-border bg-card p-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-sm font-semibold text-foreground">
                  MCP 服务接入与目标知识库绑定
                </h2>
                <StatusBadge tone="info">Streamable HTTP</StatusBadge>
                <StatusBadge tone={mcpScopeMode === 'all' ? 'violet' : 'success'}>
                  {mcpScopeMode === 'all' ? '全部授权知识库' : `锁定：${activeKbName}`}
                </StatusBadge>
              </div>
              <span className="text-xs text-muted-foreground">
                将下方地址粘贴到外部应用或智能体平台的 MCP 配置中，即可调用知识库工具
              </span>
            </div>

            <div className="flex flex-wrap items-center gap-2.5">
              <SegmentedControl
                value={mcpScopeMode}
                onChange={setMcpScopeMode}
                size="sm"
                aria-label="MCP 授权范围"
                options={[
                  { value: 'single', label: '锁定单个目标知识库' },
                  { value: 'all', label: '授权全部知识库（自动选库）' },
                ]}
              />

              {mcpScopeMode === 'single' && kbs.length > 0 && onChangeKb && (
                <div className="flex items-center gap-2">
                  <span className="text-xs text-muted-foreground">目标知识库</span>
                  <Select
                    value={kbId}
                    items={kbs.map((item) => ({
                      value: item.kbId,
                      label: `${item.name} (${item.kbId})`,
                    }))}
                    onValueChange={(next) => {
                      if (typeof next === 'string') onChangeKb(next);
                    }}
                  >
                    <SelectTrigger size="sm" aria-label="MCP 目标知识库" className="min-w-48">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {kbs.map((item) => (
                        <SelectItem key={item.kbId} value={item.kbId}>
                          {item.name} ({item.kbId})
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              )}
            </div>

            <div className="flex flex-wrap items-center justify-between gap-2.5 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2 sm:flex-nowrap">
              <code className="truncate font-mono text-xs text-foreground">{boundMcpUrl}</code>
              <CopyActionButton
                text={boundMcpUrl}
                buttonText="复制 MCP 地址"
                label="复制 MCP 地址"
              />
            </div>
          </section>

          <div className="flex min-h-0 flex-1 flex-col gap-4 lg:flex-row lg:overflow-hidden">
            <section className="flex w-full shrink-0 flex-col gap-4 rounded-xl border border-border bg-card p-4 lg:w-[380px] lg:overflow-y-auto lg:overscroll-contain">
              <div className="flex flex-col gap-2">
                <span className="text-ui font-semibold text-foreground">可用工具</span>
                <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                  {TOOL_CARDS.map((card) => {
                    const active = selectedTool === card.name;
                    return (
                      <button
                        key={card.name}
                        type="button"
                        onClick={() => setSelectedTool(card.name)}
                        className={cn(
                          'flex cursor-pointer flex-col gap-0.5 rounded-xl border p-3 text-left transition-colors',
                          active
                            ? 'border-primary bg-primary text-primary-foreground'
                            : 'border-border bg-card text-foreground hover:bg-[var(--nw-surface-muted)]',
                        )}
                      >
                        <span className="text-xs font-semibold">{card.title}</span>
                        <span
                          className={cn(
                            'text-[11px]',
                            active ? 'text-primary-foreground/90' : 'text-muted-foreground',
                          )}
                        >
                          {card.desc}
                        </span>
                        <span
                          className={cn(
                            'font-mono text-[10px] opacity-75',
                            active ? 'text-primary-foreground' : 'text-muted-foreground',
                          )}
                        >
                          {card.name}
                        </span>
                      </button>
                    );
                  })}
                </div>
              </div>

              <div className="flex flex-col gap-3 border-t border-border pt-3">
                <span className="text-xs font-semibold text-muted-foreground">调用参数</span>
                {selectedTool === 'kb_list_kbs' && (
                  <FormField id="mcp-kb-keyword" label="名称或编号过滤（可选）">
                    <Input
                      id="mcp-kb-keyword"
                      value={kbKeywordInput}
                      onChange={(e) => setKbKeywordInput(e.target.value)}
                      placeholder="留空返回当前授权范围内的全部知识库"
                    />
                  </FormField>
                )}

                {selectedTool === 'kb_search' && (
                  <FormField id="mcp-query" label="检索问题" required>
                    <Input
                      id="mcp-query"
                      value={effectiveSearchQuery}
                      onChange={(e) => setSearchQuery(e.target.value)}
                    />
                  </FormField>
                )}

                {(selectedTool === 'kb_inspect_doc' || selectedTool === 'kb_read') && (
                  <div className="flex flex-col gap-1.5">
                    <span className="text-xs font-medium text-muted-foreground">目标文档</span>
                    {documents.length > 0 ? (
                      <Select
                        value={effectiveDocUid}
                        items={documents.map((d) => ({ value: d.docUid, label: d.title }))}
                        onValueChange={(next) => {
                          if (typeof next === 'string') setDocUidInput(next);
                        }}
                      >
                        <SelectTrigger aria-label="目标文档" className="w-full">
                          <SelectValue placeholder="请选择目标文档" />
                        </SelectTrigger>
                        <SelectContent>
                          {documents.map((d) => (
                            <SelectItem key={d.docUid} value={d.docUid}>
                              {d.title}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    ) : (
                      <Input
                        id="mcp-doc-uid"
                        value={effectiveDocUid}
                        onChange={(e) => setDocUidInput(e.target.value)}
                        placeholder="输入文档编号"
                        className="font-mono text-xs md:text-xs"
                        {...IDENTIFIER_INPUT_PROPS}
                      />
                    )}
                  </div>
                )}

                {selectedTool === 'kb_read' && (
                  <FormField id="mcp-node-id" label="章节节点编号（可选）">
                    <Input
                      id="mcp-node-id"
                      value={nodeIdInput}
                      onChange={(e) => setNodeIdInput(e.target.value)}
                      placeholder="留空读取文档开头"
                      className="font-mono text-xs md:text-xs"
                      {...IDENTIFIER_INPUT_PROPS}
                    />
                  </FormField>
                )}

                {selectedTool === 'kb_query_table' && (
                  <>
                    <div className="flex flex-col gap-1.5">
                      <span className="text-xs font-medium text-muted-foreground">目标表格</span>
                      <Select
                        value={selectedTableUid}
                        items={tables.map((t) => ({ value: t.tableUid, label: t.tableTitle }))}
                        onValueChange={(next) => {
                          if (typeof next === 'string') setSelectedTableUid(next);
                        }}
                      >
                        <SelectTrigger aria-label="目标表格" className="w-full">
                          <SelectValue placeholder="请选择目标表格" />
                        </SelectTrigger>
                        <SelectContent>
                          {tables.map((t) => (
                            <SelectItem key={t.tableUid} value={t.tableUid}>
                              {t.tableTitle}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                    <FormField id="mcp-filters" label="筛选条件 JSON">
                      <Input
                        id="mcp-filters"
                        value={filtersJson}
                        onChange={(e) => setFiltersJson(e.target.value)}
                        placeholder='例如 [{"column":"等级","op":"contains","value":"L3"}]'
                        className="font-mono text-xs md:text-xs"
                        {...IDENTIFIER_INPUT_PROPS}
                      />
                    </FormField>
                    <FormField id="mcp-limit" label="返回条数上限（最高 50）">
                      <Input
                        id="mcp-limit"
                        type="text"
                        inputMode="numeric"
                        value={limitInput}
                        onChange={(e) => setLimitInput(e.target.value)}
                      />
                    </FormField>
                  </>
                )}

                {selectedTool === 'kb_verify_process' && (
                  <>
                    <FormField id="mcp-process-code" label="流程编码" required>
                      <Input
                        id="mcp-process-code"
                        value={processCodeInput}
                        onChange={(e) => setProcessCodeInput(e.target.value)}
                        placeholder="例如 proc_data_export_approval"
                        className="font-mono text-xs md:text-xs"
                        {...IDENTIFIER_INPUT_PROPS}
                      />
                    </FormField>
                    <FormField id="mcp-proposed-action" label="待检查动作" required>
                      <Input
                        id="mcp-proposed-action"
                        value={proposedActionInput}
                        onChange={(e) => setProposedActionInput(e.target.value)}
                        placeholder="例如 export_batch / approve"
                        className="font-mono text-xs md:text-xs"
                        {...IDENTIFIER_INPUT_PROPS}
                      />
                    </FormField>
                    <FormField id="mcp-current-stage" label="当前阶段（可选）">
                      <Input
                        id="mcp-current-stage"
                        value={currentStageInput}
                        onChange={(e) => setCurrentStageInput(e.target.value)}
                        placeholder="例如 department_review"
                        className="font-mono text-xs md:text-xs"
                        {...IDENTIFIER_INPUT_PROPS}
                      />
                    </FormField>
                    <FormField id="mcp-actor-role" label="执行角色（可选）">
                      <Input
                        id="mcp-actor-role"
                        value={actorRoleInput}
                        onChange={(e) => setActorRoleInput(e.target.value)}
                        placeholder="例如 部门主管"
                      />
                    </FormField>
                    <FormField id="mcp-facts-json" label="业务数据 JSON">
                      <Input
                        id="mcp-facts-json"
                        value={factsJsonInput}
                        onChange={(e) => setFactsJsonInput(e.target.value)}
                        placeholder='例如 {"amount": 1200}'
                        className="font-mono text-xs md:text-xs"
                        {...IDENTIFIER_INPUT_PROPS}
                      />
                    </FormField>
                  </>
                )}
              </div>

              <Button
                loading={calling}
                onClick={() => void handleInvoke()}
                className="mt-auto w-full"
              >
                {!calling && <Play className="size-3.5" />}
                {calling ? '调用中...' : '发送调用'}
              </Button>
            </section>

            <section className="flex min-w-0 flex-1 flex-col gap-4 overflow-y-auto overscroll-contain">
              <div className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="text-sm font-semibold text-foreground">工具返回</span>
                    {response && (
                      <StatusBadge
                        tone={response.error ? 'danger' : 'success'}
                        className="tabular-nums"
                      >
                        HTTP {response.status} · {response.durationMs} ms · 约{' '}
                        {response.tokenEstimate} tokens
                      </StatusBadge>
                    )}
                    {response && !response.isLive && (
                      <StatusBadge tone="warning">离线演示响应</StatusBadge>
                    )}
                  </div>
                  <div className="flex items-center gap-2">
                    {selectedTool === 'kb_query_table' &&
                      response?.columnCorrections &&
                      Object.keys(response.columnCorrections).length > 0 && (
                        <StatusBadge tone="warning">
                          列名自动纠偏：
                          {Object.entries(response.columnCorrections)
                            .map(([from, to]) => `${from} 映射为 ${to}`)
                            .join('，')}
                        </StatusBadge>
                      )}
                    {responseResultJson && (
                      <CopyActionButton
                        text={responseResultJson}
                        buttonText="复制"
                        label="复制工具返回"
                      />
                    )}
                  </div>
                </div>

                <pre className="max-h-[260px] overflow-x-auto rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5 font-mono text-xs leading-relaxed text-foreground">
                  {responseResultJson ?? '点击左侧「发送调用」，查看工具返回结果。'}
                </pre>
              </div>

              <div className="flex flex-1 flex-col gap-2.5 rounded-xl border border-border bg-card p-4">
                <div className="flex items-center justify-between">
                  <span className="text-ui font-semibold text-foreground">来源引用详情</span>
                  <CopyActionButton text={metaJson} buttonText="复制" label="复制引用详情" />
                </div>
                <pre className="flex-1 overflow-x-auto rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5 font-mono text-xs leading-relaxed text-foreground">
                  {metaJson}
                </pre>
              </div>
            </section>
          </div>
        </div>
      )}

      <Sheet
        open={keysOpen}
        onOpenChange={(nextOpen) => {
          if (!nextOpen) {
            void handleCloseKeysSheet();
            return;
          }
          onKeysOpenChange(true);
        }}
      >
        <SheetContent className="sm:max-w-[520px]">
          <SheetHeader>
            <SheetTitle>API 密钥与接入凭证</SheetTitle>
            <SheetDescription>
              用于外部应用、Dify 与 MCP 客户端鉴权，默认仅授予只读检索权限。
            </SheetDescription>
          </SheetHeader>
          <div className="flex flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-6 py-5">
            <div className="flex items-center gap-2">
              <Input
                value={newKeyName}
                onChange={(e) => setNewKeyName(e.target.value)}
                placeholder="输入凭证用途名称..."
                className="h-8 flex-1 text-ui"
              />
              <Button size="sm" onClick={() => void handleCreateCredential()}>
                <Plus className="size-3.5" />
                生成新凭证
              </Button>
            </div>

            {revealedSecret && (
              <div
                role="status"
                data-testid="credential-secret-once-banner"
                className="flex flex-col gap-2 rounded-xl border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] p-3"
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs font-semibold text-[var(--nw-warning-strong)]">
                    一次性明文密钥（{revealedSecret.name}）
                  </span>
                  <StatusBadge tone="warning">仅展示一次</StatusBadge>
                </div>
                <p className="text-[11px] text-[var(--nw-warning-strong)]">
                  服务端仅保存不可逆哈希，关闭此提示后将无法再次查看完整密钥，请立即复制并妥善保管。
                </p>
                <div className="flex items-center gap-2 rounded-lg border border-border bg-card px-2.5 py-2">
                  <code className="min-w-0 flex-1 font-mono text-[11px] break-all text-foreground select-all">
                    {revealedSecret.secret}
                  </code>
                  <CopyActionButton
                    text={revealedSecret.secret}
                    buttonText="复制密钥"
                    label="复制密钥"
                  />
                </div>
                <div className="flex items-center justify-end gap-2">
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => {
                      setLocalTokenInput(revealedSecret.secret);
                      setSavedApiKey(revealedSecret.secret);
                      setSecretCopied(true);
                      toast.success('已将新生成密钥设为当前浏览器请求凭证');
                    }}
                  >
                    设为当前控制台凭证
                  </Button>
                  <Button
                    variant="ghost"
                    size="sm"
                    onClick={() => {
                      setRevealedSecret(null);
                      setSecretCopied(true);
                    }}
                  >
                    我已保存，隐藏明文
                  </Button>
                </div>
              </div>
            )}

            <div className="overflow-hidden rounded-xl border border-border">
              {credentials.length === 0 ? (
                <EmptyState
                  compact
                  title="暂无接入凭证"
                  description="输入用途名称后点击「生成新凭证」。"
                />
              ) : (
                credentials.map((cred) => (
                  <div
                    key={cred.id}
                    className="flex items-center justify-between gap-2 border-b border-[var(--nw-border-subtle)] p-3 last:border-b-0"
                  >
                    <div className="flex min-w-0 flex-col">
                      <span className="truncate text-ui font-medium text-foreground">
                        {cred.name}
                      </span>
                      <span className="font-mono text-[11px] text-muted-foreground">
                        {cred.prefix}
                      </span>
                    </div>
                    <div className="flex shrink-0 items-center gap-2">
                      <StatusBadge tone={cred.revoked ? 'neutral' : 'info'}>
                        {cred.revoked ? '已吊销' : cred.scopeLabel}
                      </StatusBadge>
                      {!cred.revoked && (
                        <Button
                          variant="link"
                          size="xs"
                          className="h-auto p-0 text-destructive"
                          onClick={() => void handleRevokeCredential(cred)}
                        >
                          吊销
                        </Button>
                      )}
                    </div>
                  </div>
                ))
              )}
            </div>

            <div className="flex flex-col gap-1.5 border-t border-border pt-3">
              <FormField id="local-bearer-token" label="控制台请求附带凭证（可选）">
                <div className="flex items-center gap-2">
                  <Input
                    id="local-bearer-token"
                    type="password"
                    value={localTokenInput}
                    onChange={(e) => setLocalTokenInput(e.target.value)}
                    placeholder="输入访问密钥用于受保护服务"
                    className="h-8 text-ui"
                    {...IDENTIFIER_INPUT_PROPS}
                  />
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => {
                      setSavedApiKey(localTokenInput);
                      toast.success('已保存当前浏览器请求凭证');
                    }}
                  >
                    保存
                  </Button>
                </div>
              </FormField>
            </div>
          </div>
          <SheetFooter>
            <Button variant="outline" size="sm" onClick={() => void handleCloseKeysSheet()}>
              关闭
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>
    </div>
  );
}
