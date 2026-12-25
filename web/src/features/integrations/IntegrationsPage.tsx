import { useCallback, useEffect, useState } from 'react';
import { Play, Plus, RefreshCw } from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { AppSheet } from '@/components/ui/overlays';
import { AppCopyButton, AppInput, AppSelect } from '@/components/ui/controls';
import { INITIAL_CREDENTIALS, INITIAL_EVENTS, INITIAL_STRUCTURED_TABLES } from '@/data/demo-data';
import { formatEventTypeLabel, getSavedApiKey, kbApi, mapCredentialRow, mapTableMeta, setSavedApiKey } from '@/lib/api-client';
import { callMcpTool, type McpCallResponse, type McpToolName } from '@/lib/mcp-client';
import { useToast } from '@/components/ui/toast';
import { cn } from '@/lib/utils';
import type { ApiCredentialRow, DocumentRecord, StructuredTableMeta, SystemEventRow } from '@/types/console';

const TOOL_CARDS: Array<{ name: McpToolName; desc: string }> = [
  { name: 'kb_search', desc: '多路混合检索' },
  { name: 'kb_inspect_doc', desc: '查看文档目录树' },
  { name: 'kb_read', desc: '精读条款正文' },
  { name: 'kb_query_table', desc: '结构化表格查询' },
];

export interface IntegrationsPageProps {
  kbId: string;
  isLiveMode: boolean;
  documents?: DocumentRecord[];
  activeTab: 'mcp' | 'rest' | 'events';
  keysOpen: boolean;
  onKeysOpenChange: (open: boolean) => void;
}

export function IntegrationsPage({ kbId, isLiveMode, documents = [], activeTab, keysOpen, onKeysOpenChange }: IntegrationsPageProps) {
  const { pushToast } = useToast();
  const [selectedTool, setSelectedTool] = useState<McpToolName>('kb_query_table');
  const [tables, setTables] = useState<StructuredTableMeta[]>(isLiveMode ? [] : INITIAL_STRUCTURED_TABLES);
  const [selectedTableUid, setSelectedTableUid] = useState(isLiveMode ? '' : INITIAL_STRUCTURED_TABLES[0].tableUid);
  const [searchQuery, setSearchQuery] = useState(isLiveMode ? '' : 'L3 核心系统权限复核周期');
  const [docUidInput, setDocUidInput] = useState(isLiveMode ? (documents[0]?.docUid ?? '') : 'doc-access-policy-2025');
  const [nodeIdInput, setNodeIdInput] = useState(isLiveMode ? '' : 'n-2-2');
  const [filtersJson, setFiltersJson] = useState(isLiveMode ? '[]' : '[{"column":"权限级别","op":"contains","value":"L3"}]');
  const [limitInput, setLimitInput] = useState('20');

  const [calling, setCalling] = useState(false);
  const [response, setResponse] = useState<McpCallResponse | null>(null);
  const [events, setEvents] = useState<SystemEventRow[]>(isLiveMode ? [] : INITIAL_EVENTS);

  const [credentials, setCredentials] = useState<ApiCredentialRow[]>(isLiveMode ? [] : INITIAL_CREDENTIALS);
  const [newKeyName, setNewKeyName] = useState('');
  const [localTokenInput, setLocalTokenInput] = useState(getSavedApiKey());

  const originBase = typeof window !== 'undefined' ? window.location.origin : 'http://127.0.0.1:8080';

  const loadEvents = useCallback(() => {
    kbApi
      .getEvents(kbId, 0, 50)
      .then((res) => {
        const list = (res.events ?? []) as Array<Record<string, unknown>>;
        setEvents(
          list.map((ev, idx) => ({
            seq: Number(ev.seq ?? idx + 1),
            time: `序号 ${Number(ev.seq ?? idx + 1)}`,
            queueLabel: formatEventTypeLabel(String(ev.event_type ?? '变更事件')),
            title: `文档 ${String(ev.doc_uid ?? '')} 版本 ${String(ev.doc_version ?? 1)}`,
            statusLabel: Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? '已完成' : '待投递',
            tone: Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? 'success' : 'info',
            durationLabel: '实时',
          })),
        );
      })
      .catch(() => {
        if (isLiveMode) setEvents([]);
      });
  }, [kbId, isLiveMode]);

  const effectiveDocUid = docUidInput || (isLiveMode ? (documents[0]?.docUid ?? '') : 'doc-access-policy-2025');
  const effectiveSearchQuery =
    searchQuery || (isLiveMode ? (documents[0]?.title.replace(/\.[^.]+$/, '') ?? '') : 'L3 核心系统权限复核周期');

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
          const list = (res.events ?? []) as Array<Record<string, unknown>>;
          setEvents(
            list.map((ev, idx) => ({
              seq: Number(ev.seq ?? idx + 1),
              time: `序号 ${Number(ev.seq ?? idx + 1)}`,
              queueLabel: formatEventTypeLabel(String(ev.event_type ?? '变更事件')),
              title: `文档 ${String(ev.doc_uid ?? '')} 版本 ${String(ev.doc_version ?? 1)}`,
              statusLabel: Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? '已完成' : '待投递',
              tone: Number(ev.done_mask ?? 0) >= Number(ev.target_mask ?? 1) ? 'success' : 'info',
              durationLabel: '实时',
            })),
          );
        })
        .catch(() => {
          if (active && isLiveMode) setEvents([]);
        });
    }
    return () => {
      active = false;
    };
  }, [kbId, activeTab, isLiveMode]);

  const handleInvoke = async () => {
    setCalling(true);
    let args: Record<string, unknown> = {};
    if (selectedTool === 'kb_search') {
      args = { query: effectiveSearchQuery, top_k: 5 };
    } else if (selectedTool === 'kb_inspect_doc') {
      args = { doc_uid: effectiveDocUid };
    } else if (selectedTool === 'kb_read') {
      args = { doc_uid: effectiveDocUid, node_id: nodeIdInput || undefined };
    } else {
      let parsedFilters: unknown[] = [];
      try {
        parsedFilters = JSON.parse(filtersJson);
      } catch {
        pushToast('过滤条件 JSON 格式不正确，已按空筛选执行', 'warning');
      }
      args = {
        table_uid: selectedTableUid,
        filters: parsedFilters,
        limit: Math.min(50, Math.max(1, Number(limitInput) || 20)),
        auto_correct_columns: true,
      };
    }
    const res = await callMcpTool(kbId, selectedTool, args);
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
        pushToast('已创建并持久化开放接入凭证', 'success');
      } catch (err) {
        pushToast(`创建凭证失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    const rand = Math.random().toString(16).slice(2, 6);
    const tail = Math.random().toString(16).slice(2, 6);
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
    setNewKeyName('');
    pushToast('已生成本地测试凭证', 'success');
  };

  const handleRevokeCredential = async (credId: string) => {
    if (isLiveMode) {
      try {
        await kbApi.revokeCredential(credId);
        setCredentials((prev) => prev.map((c) => (c.id === credId ? { ...c, revoked: true } : c)));
        pushToast('已吊销该凭证', 'warning');
      } catch (err) {
        pushToast(`吊销失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
      }
      return;
    }
    setCredentials((prev) => prev.map((c) => (c.id === credId ? { ...c, revoked: true } : c)));
    pushToast('已吊销该凭证', 'warning');
  };

  if (activeTab === 'rest') {
    const difySnippet = JSON.stringify(
      {
        knowledge_id: kbId,
        query: 'L3 核心系统权限复核周期',
        retrieval_setting: { top_k: 5, score_threshold: 0.2 },
      },
      null,
      2,
    );
    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4 max-w-[960px]">
        {[
          { label: 'MCP 服务地址', tag: 'Streamable HTTP', url: `${originBase}/mcp` },
          { label: 'Dify 外部知识库接口', tag: 'REST JSON', url: `${originBase}/v1/dify/retrieval` },
          { label: '标准混合检索接口', tag: 'REST JSON', url: `${originBase}/v1/retrieve` },
        ].map((ep) => (
          <div key={ep.label} className="bg-canvas border border-nw-line rounded-[12px] p-4 flex flex-col gap-2">
            <div className="flex items-center justify-between gap-2">
              <span className="text-[13px] font-semibold text-nw-ink">{ep.label}</span>
              <AppBadge tone="info">{ep.tag}</AppBadge>
            </div>
            <div className="flex items-center justify-between gap-3 bg-surface-subtle border border-nw-line rounded-[8px] px-3 py-2">
              <code className="font-mono text-[12px] text-nw-ink truncate">{ep.url}</code>
              <AppCopyButton content={ep.url} label="复制" />
            </div>
          </div>
        ))}

        <div className="bg-canvas border border-nw-line rounded-[12px] p-4 flex flex-col gap-2.5">
          <div className="flex items-center justify-between">
            <span className="text-[13px] font-semibold text-nw-ink">Dify 检索请求示例</span>
            <AppCopyButton content={difySnippet} label="复制示例" />
          </div>
          <pre className="font-mono text-[12px] bg-surface-subtle border border-nw-line rounded-[8px] p-3.5 overflow-x-auto text-nw-ink leading-[1.6]">
            {difySnippet}
          </pre>
        </div>
      </div>
    );
  }

  if (activeTab === 'events') {
    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4">
        <div className="bg-canvas border border-nw-line rounded-[12px] overflow-x-auto">
          <div className="px-5 py-3.5 border-b border-nw-line flex items-center justify-between">
            <h2 className="text-[14px] font-semibold text-nw-ink">增量事件流游标</h2>
            <div className="flex items-center gap-2">
              <AppBadge tone="info">支持单向网络拉取同步</AppBadge>
              <AppButton variant="outline" size="sm" onClick={loadEvents}>
                <RefreshCw className="w-3.5 h-3.5" strokeWidth={1.75} />
                刷新
              </AppButton>
            </div>
          </div>
          <table className="w-full border-collapse">
            <thead>
              <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">序号</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">时间</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">事件类型</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">变更摘要</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">状态</th>
              </tr>
            </thead>
            <tbody>
              {events.length === 0 ? (
                <tr>
                  <td colSpan={5} className="py-12 text-center text-[13px] text-nw-muted">
                    当前知识库暂无增量变更事件记录。
                  </td>
                </tr>
              ) : (
                events.map((ev) => (
                  <tr key={ev.seq} className="h-11 border-b border-border-row last:border-b-0">
                    <td className="px-4 font-mono text-[12px] text-nw-muted tabular-nums">{ev.seq}</td>
                    <td className="px-4 text-[12px] text-nw-muted tabular-nums whitespace-nowrap">{ev.time}</td>
                    <td className="px-4 whitespace-nowrap"><AppBadge tone="neutral">{ev.queueLabel}</AppBadge></td>
                    <td className="px-4 text-[13px] text-nw-ink">{ev.title}</td>
                    <td className="px-4 whitespace-nowrap"><AppBadge tone={ev.tone === 'success' ? 'success' : 'info'}>{ev.statusLabel}</AppBadge></td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    );
  }

  const metaJson = JSON.stringify(response?.metaCitations ?? { citations: {} }, null, 2);

  return (
    <div className="flex-1 min-h-0 flex overflow-hidden p-5 gap-4 bg-page-bg">
      <section className="w-[380px] shrink-0 bg-canvas border border-nw-line rounded-[12px] p-4 flex flex-col gap-4 overflow-y-auto scrollbar-thin">
        <div className="flex flex-col gap-2">
          <span className="text-[13px] font-semibold text-nw-ink">MCP 工具</span>
          <div className="grid grid-cols-2 gap-2.5">
            {TOOL_CARDS.map((card) => {
              const active = selectedTool === card.name;
              return (
                <button
                  key={card.name}
                  type="button"
                  onClick={() => setSelectedTool(card.name)}
                  className={cn(
                    'p-3 rounded-[10px] border text-left flex flex-col gap-0.5 transition-colors',
                    active ? 'bg-nw-accent border-nw-accent text-white' : 'bg-canvas border-nw-line text-nw-ink [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle',
                  )}
                >
                  <span className="font-mono text-[12px] font-semibold">{card.name}</span>
                  <span className={cn('text-[11px]', active ? 'text-white' : 'text-nw-muted')}>{card.desc}</span>
                </button>
              );
            })}
          </div>
        </div>

        <div className="flex flex-col gap-3 pt-2 border-t border-nw-line">
          <span className="text-[12px] font-semibold text-nw-muted">工具入参配置</span>
          {selectedTool === 'kb_search' && (
            <div className="flex flex-col gap-1.5">
              <label htmlFor="mcp-query" className="text-[12px] text-nw-body">检索问句</label>
              <AppInput id="mcp-query" value={effectiveSearchQuery} onChange={(e) => setSearchQuery(e.target.value)} />
            </div>
          )}

          {(selectedTool === 'kb_inspect_doc' || selectedTool === 'kb_read') && (
            <div className="flex flex-col gap-1.5">
              <label htmlFor="mcp-doc-uid" className="text-[12px] text-nw-body">目标文档标识</label>
              <AppInput id="mcp-doc-uid" value={effectiveDocUid} onChange={(e) => setDocUidInput(e.target.value)} className="font-mono text-[12px]" />
            </div>
          )}

          {selectedTool === 'kb_read' && (
            <div className="flex flex-col gap-1.5">
              <label htmlFor="mcp-node-id" className="text-[12px] text-nw-body">章节节点标识</label>
              <AppInput id="mcp-node-id" value={nodeIdInput} onChange={(e) => setNodeIdInput(e.target.value)} className="font-mono text-[12px]" />
            </div>
          )}

          {selectedTool === 'kb_query_table' && (
            <>
              <div className="flex flex-col gap-1.5">
                <span className="text-[12px] text-nw-body">目标表格</span>
                <AppSelect
                  value={selectedTableUid}
                  onValueChange={setSelectedTableUid}
                  options={tables.map((t) => ({ value: t.tableUid, label: t.tableTitle }))}
                  ariaLabel="目标表格"
                />
              </div>
              <div className="flex flex-col gap-1.5">
                <label htmlFor="mcp-filters" className="text-[12px] text-nw-body">过滤条件 JSON</label>
                <AppInput id="mcp-filters" value={filtersJson} onChange={(e) => setFiltersJson(e.target.value)} className="font-mono text-[12px]" />
              </div>
              <div className="flex flex-col gap-1.5">
                <label htmlFor="mcp-limit" className="text-[12px] text-nw-body">返回条数上限（最高 50）</label>
                <AppInput id="mcp-limit" value={limitInput} onChange={(e) => setLimitInput(e.target.value)} />
              </div>
            </>
          )}
        </div>

        <AppButton variant="primary" size="md" disabled={calling} onClick={() => void handleInvoke()} className="mt-auto w-full">
          <Play className="w-3.5 h-3.5" strokeWidth={1.75} />
          {calling ? '调用中...' : '发送调用'}
        </AppButton>
      </section>

      <section className="flex-1 min-w-0 flex flex-col gap-4 overflow-y-auto scrollbar-thin">
        <div className="bg-canvas border border-nw-line rounded-[12px] p-4 flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2 flex-wrap">
            <div className="flex items-center gap-2">
              <span className="text-[14px] font-semibold text-nw-ink">工具返回</span>
              {response && (
                <AppBadge tone={response.error ? 'danger' : 'success'} className="tabular-nums">
                  {response.status} {response.durationMs} ms {response.tokenEstimate} tokens
                </AppBadge>
              )}
              {response && !response.isLive && <AppBadge tone="warning">离线演示响应</AppBadge>}
            </div>
            {selectedTool === 'kb_query_table' &&
              response?.columnCorrections &&
              Object.keys(response.columnCorrections).length > 0 && (
                <AppBadge tone="warning">
                  列名自动纠偏：
                  {Object.entries(response.columnCorrections)
                    .map(([from, to]) => `${from} 映射为 ${to}`)
                    .join('，')}
                </AppBadge>
              )}
          </div>

          <pre className="font-mono text-[12px] bg-surface-subtle border border-nw-line rounded-[8px] p-3.5 overflow-x-auto max-h-[260px] text-nw-ink leading-[1.55]">
            {response ? JSON.stringify(response.result, null, 2) : '点击左侧发送调用按钮，实时检视 MCP JSON-RPC 2.0 响应结果。'}
          </pre>
        </div>

        <div className="bg-canvas border border-nw-line rounded-[12px] p-4 flex flex-col gap-2.5 flex-1">
          <div className="flex items-center justify-between">
            <span className="font-mono text-[13px] font-semibold text-nw-ink">_meta.citations</span>
            <AppCopyButton content={metaJson} label="复制" />
          </div>
          <pre className="font-mono text-[12px] bg-surface-subtle border border-nw-line rounded-[8px] p-3.5 overflow-x-auto flex-1 text-nw-ink leading-[1.55]">
            {metaJson}
          </pre>
        </div>
      </section>

      {/* 04.02 API 密钥管理抽屉 */}
      <AppSheet
        open={keysOpen}
        onOpenChange={onKeysOpenChange}
        title="API 密钥与接入凭证"
        description="用于外部智能体平台、Dify 与 MCP 客户端鉴权"
        width="sm"
        footer={
          <div className="w-full flex justify-end">
            <AppButton variant="outline" size="sm" onClick={() => onKeysOpenChange(false)}>
              关闭
            </AppButton>
          </div>
        }
      >
        <div className="flex items-center gap-2">
          <AppInput
            compact
            value={newKeyName}
            onChange={(e) => setNewKeyName(e.target.value)}
            placeholder="输入凭证用途名称..."
            className="flex-1"
          />
          <AppButton variant="primary" size="sm" onClick={() => void handleCreateCredential()}>
            <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
            生成新凭证
          </AppButton>
        </div>

        <div className="border border-nw-line rounded-[10px] overflow-hidden">
          {credentials.length === 0 ? (
            <div className="p-6 text-center text-[12px] text-nw-muted">暂无已创建的接入凭证，点击上方按钮生成。</div>
          ) : (
            credentials.map((cred) => (
              <div key={cred.id} className="p-3 border-b border-border-row last:border-b-0 flex items-center justify-between gap-2">
                <div className="min-w-0 flex flex-col">
                  <span className="text-[13px] font-medium text-nw-ink truncate">{cred.name}</span>
                  <span className="text-[11px] font-mono text-nw-muted">{cred.prefix}</span>
                </div>
                <div className="flex items-center gap-2 shrink-0">
                  <AppBadge tone={cred.revoked ? 'neutral' : 'info'}>{cred.revoked ? '已吊销' : cred.scopeLabel}</AppBadge>
                  {!cred.revoked && (
                    <AppButton
                      variant="link"
                      className="text-[12px] text-semantic-danger-ink"
                      onClick={() => void handleRevokeCredential(cred.id)}
                    >
                      吊销
                    </AppButton>
                  )}
                </div>
              </div>
            ))
          )}
        </div>

        <div className="flex flex-col gap-2 pt-2 border-t border-nw-line">
          <span className="text-[12px] font-semibold text-nw-ink">接入端点</span>
          {[
            ['MCP 服务', `${originBase}/mcp`],
            ['Dify 外部知识库', `${originBase}/v1/dify/retrieval`],
            ['标准混合检索', `${originBase}/v1/retrieve`],
          ].map(([label, url]) => (
            <div key={label} className="flex items-center justify-between gap-2 bg-surface-subtle border border-nw-line rounded-[8px] px-3 py-2">
              <div className="min-w-0 flex flex-col">
                <span className="text-[11px] text-nw-muted">{label}</span>
                <code className="text-[12px] font-mono text-nw-ink truncate">{url}</code>
              </div>
              <AppCopyButton content={url} label="复制" />
            </div>
          ))}
        </div>

        <div className="flex flex-col gap-1.5 pt-2 border-t border-nw-line">
          <label htmlFor="local-bearer-token" className="text-[12px] font-medium text-nw-body">
            控制台请求附带凭证（可选）
          </label>
          <div className="flex items-center gap-2">
            <AppInput
              id="local-bearer-token"
              compact
              type="password"
              value={localTokenInput}
              onChange={(e) => setLocalTokenInput(e.target.value)}
              placeholder="输入 Bearer 令牌用于受保护服务"
            />
            <AppButton
              variant="outline"
              size="sm"
              onClick={() => {
                setSavedApiKey(localTokenInput);
                pushToast('已保存当前浏览器请求凭证', 'success');
              }}
            >
              保存
            </AppButton>
          </div>
        </div>
      </AppSheet>
    </div>
  );
}
