import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { StrictMode } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from '@/app/App';
import { queryClient } from '@/app/queryClient';
import { TooltipProvider } from '@/components/ui/tooltip';
import { IntegrationsPage } from '@/features/integrations/IntegrationsPage';
import { MonitorPage } from '@/features/monitor/MonitorPage';
import { OntologyPage } from '@/features/ontology/OntologyPage';

function renderWithProviders(ui: React.ReactElement) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <StrictMode>
      <QueryClientProvider client={qc}>
        <TooltipProvider>{ui}</TooltipProvider>
      </QueryClientProvider>
    </StrictMode>,
  );
}

afterEach(() => {
  vi.restoreAllMocks();
  window.localStorage.removeItem('loom_rag_demo_mode');
  window.localStorage.removeItem('loom_rag_api_key');
});

describe('PR12 开放接入 6 工具调测、本体错误横幅与五大控制台模块双态验证', () => {
  it('PR11-E2E-01: 开放接入页面精确暴露 6 个 MCP 工具（含 kb_verify_process）且严禁 kb_list_docs', async () => {
    const user = userEvent.setup();
    const fetchMock = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/mcp')) {
        const body = JSON.parse(String(init?.body ?? '{}')) as {
          params?: { name?: string; arguments?: Record<string, unknown> };
        };
        expect(body.params?.name).toBe('kb_verify_process');
        return new Response(
          JSON.stringify({
            jsonrpc: '2.0',
            id: 'console-1',
            result: {
              isError: false,
              structuredContent: {
                process_code: body.params?.arguments?.process_code ?? 'proc_release',
                verdict: 'REQUIRES_APPROVAL',
                required_approval_roles: ['安全委员会'],
                audit_id: 'aud-pr12-live-01',
                citations: {},
              },
            },
          }),
          {
            status: 200,
            headers: { 'Content-Type': 'application/json', 'X-Trace-ID': 'trace-pr12-mcp-6' },
          },
        );
      }
      return new Response(JSON.stringify({ code: 200, data: [] }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    });

    renderWithProviders(
      <IntegrationsPage
        kbId="kb-alpha"
        isLiveMode={true}
        activeTab="mcp"
        keysOpen={false}
        onKeysOpenChange={() => undefined}
      />,
    );

    const expectedSixTools = [
      'kb_list_kbs',
      'kb_search',
      'kb_inspect_doc',
      'kb_read',
      'kb_query_table',
      'kb_verify_process',
    ];
    for (const tool of expectedSixTools) {
      expect(screen.getByRole('button', { name: new RegExp(tool) })).toBeInTheDocument();
    }
    expect(screen.queryByText(/kb_list_docs/)).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /kb_verify_process/ }));
    const processInput = screen.getByLabelText(/流程编码/);
    await user.clear(processInput);
    await user.type(processInput, 'proc_data_export');
    await user.click(screen.getByRole('button', { name: '发送调用' }));

    expect(await screen.findByText(/REQUIRES_APPROVAL/)).toBeInTheDocument();
    expect(screen.getByText(/aud-pr12-live-01/)).toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalled();
  });

  it('PR11-E2E-02: 词库与本体页实时模式加载失败时展示 role=alert 错误横幅与 trace_id，恢复后自动清除', async () => {
    let failMode = true;
    vi.spyOn(globalThis, 'fetch').mockImplementation(async () => {
      if (failMode) {
        return new Response(
          JSON.stringify({
            code: 50310,
            message: '本体服务元数据库暂时不可用',
            trace_id: 'trace-pr11-e2e-02',
          }),
          {
            status: 503,
            headers: {
              'Content-Type': 'application/json',
              'X-Trace-ID': 'trace-pr11-e2e-02',
            },
          },
        );
      }
      return new Response(
        JSON.stringify({
          code: 200,
          data: { items: [], tags: [], tombstones: [], version_groups: [], relations: [] },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    });

    const { rerender } = renderWithProviders(
      <OntologyPage
        kbId="kb-alpha"
        isLiveMode={true}
        documents={[]}
        activeTab="rules"
        refreshTick={0}
        createRelationOpen={false}
        onCreateRelationOpenChange={() => undefined}
        registerSupersedeOpen={false}
        onRegisterSupersedeOpenChange={() => undefined}
      />,
    );

    const alert = await screen.findByRole('alert');
    expect(within(alert).getByText(/数据加载异常/)).toBeInTheDocument();
    expect(within(alert).getByText(/本体服务元数据库暂时不可用/)).toBeInTheDocument();
    expect(within(alert).getAllByText(/trace-pr11-e2e-02/).length).toBeGreaterThanOrEqual(1);

    failMode = false;
    rerender(
      <StrictMode>
        <QueryClientProvider
          client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
        >
          <TooltipProvider>
            <OntologyPage
              kbId="kb-alpha"
              isLiveMode={true}
              documents={[]}
              activeTab="rules"
              refreshTick={1}
              createRelationOpen={false}
              onCreateRelationOpenChange={() => undefined}
              registerSupersedeOpen={false}
              onRegisterSupersedeOpenChange={() => undefined}
            />
          </TooltipProvider>
        </QueryClientProvider>
      </StrictMode>,
    );

    await vi.waitFor(() => {
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    });
  });

  it('PR12-AC09: 五大业务模块在演示模式隔离写入、实时模式监控展示故障与恢复且界面无敏感配置泄露', async () => {
    const user = userEvent.setup();
    window.localStorage.setItem('loom_rag_demo_mode', '1');
    const fetchSpy = vi.spyOn(globalThis, 'fetch');

    queryClient.clear();
    const { unmount } = render(
      <StrictMode>
        <App />
      </StrictMode>,
    );
    expect(await screen.findByText('离线演示模式')).toBeInTheDocument();

    // 导航核对五大核心业务模块入口且无内置问答与敏感密钥泄露
    for (const navLabel of ['知识库', '检索测试', '本体知识', '开放接入', '系统监控']) {
      expect(screen.getAllByRole('button', { name: navLabel }).length).toBeGreaterThanOrEqual(1);
    }
    const htmlText = document.body.textContent ?? '';
    expect(htmlText).not.toContain('SECRET_KEY');
    expect(htmlText).not.toContain('RUSTFS_SECRET_KEY');
    expect(htmlText).not.toContain('POSTGRESQL_PASSWORD');
    expect(htmlText).not.toContain('kb_list_docs');

    // 在演示模式下调用开放接入第 6 工具 kb_verify_process，不向后端发起写请求
    await user.click(screen.getAllByRole('button', { name: '开放接入' })[0]);
    const verifyBtn = await screen.findByRole('button', { name: /kb_verify_process/ });
    await user.click(verifyBtn);
    await user.click(screen.getByRole('button', { name: '发送调用' }));
    expect(await screen.findByText(/离线演示响应/)).toBeInTheDocument();
    expect(screen.getByText(/aud-demo-verify-001/)).toBeInTheDocument();
    expect(fetchSpy).not.toHaveBeenCalledWith(
      expect.stringContaining('/v1/admin/credentials'),
      expect.objectContaining({ method: 'POST' }),
    );

    unmount();

    // 实时模式监控页断链报错与恢复验证
    let monitorDown = true;
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (monitorDown) {
        return new Response(
          JSON.stringify({
            code: 50300,
            message: '监控后端连接中断',
            trace_id: 'trace-pr12-mon-down',
          }),
          {
            status: 503,
            headers: { 'Content-Type': 'application/json', 'X-Trace-ID': 'trace-pr12-mon-down' },
          },
        );
      }
      if (url.includes('/v1/health/ready')) {
        return new Response(
          JSON.stringify({
            code: 200,
            data: {
              components: {
                database: { enabled: true, status: 'ok' },
                redis: { enabled: true, status: 'ok' },
                rustfs: { enabled: true, status: 'ok' },
                qdrant: { enabled: true, status: 'ok' },
              },
            },
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }
      return new Response(
        JSON.stringify({
          code: 200,
          data: {
            engines: [
              {
                key: 'doc_parser',
                name: '文档与版面解析引擎',
                status: 'online',
                badge: '在线',
                detail: 'office-oxide',
                metric: '就绪',
              },
            ],
            activity: [],
            abnormal_documents: [],
            runtime_policy: { day_bulk_quota: 2, night_bulk_quota: 8, pause_bulk: false },
            semaphore: {
              total_capacity: 8,
              reserved_p0: 3,
              reserved_p1: 2,
              idle_quota: 3,
              p0_used: 0,
              p1_used: 0,
              p2_used: 0,
            },
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    });

    const { rerender } = renderWithProviders(
      <MonitorPage
        isLiveMode={true}
        activeTab="components"
        degradeOpen={false}
        onDegradeOpenChange={() => undefined}
        probeTick={0}
      />,
    );
    const monAlert = await screen.findByRole('alert');
    expect(within(monAlert).getAllByText(/trace-pr12-mon-down/).length).toBeGreaterThanOrEqual(1);

    monitorDown = false;
    rerender(
      <StrictMode>
        <QueryClientProvider
          client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
        >
          <TooltipProvider>
            <MonitorPage
              isLiveMode={true}
              activeTab="components"
              degradeOpen={false}
              onDegradeOpenChange={() => undefined}
              probeTick={1}
            />
          </TooltipProvider>
        </QueryClientProvider>
      </StrictMode>,
    );
    await vi.waitFor(() => {
      expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    });
  });

  it('P1-UX-07: 创建 API 凭证后必须一次性展示 secret_once 明文并支持隐藏清除', async () => {
    const user = userEvent.setup();
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/admin/credentials') && init?.method === 'POST') {
        return new Response(
          JSON.stringify({
            code: 200,
            data: {
              cred_id: 'cred-live-01',
              name: 'Dify 生产接入',
              prefix: 'rk_live_ab...99',
              scope: 'retrieve_only',
              secret_once: 'rk_live_secret_once_9876543210abcdef',
              created_at: '2026-12-27T10:00:00+08:00',
              revoked: false,
            },
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }
      return new Response(JSON.stringify({ code: 200, data: [] }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    });

    renderWithProviders(
      <IntegrationsPage
        kbId="kb-alpha"
        isLiveMode={true}
        activeTab="mcp"
        keysOpen={true}
        onKeysOpenChange={() => undefined}
      />,
    );

    const nameInput = screen.getByPlaceholderText('输入凭证用途名称...');
    await user.type(nameInput, 'Dify 生产接入');
    await user.click(screen.getByRole('button', { name: '生成新凭证' }));

    const secretBanner = await screen.findByTestId('credential-secret-once-banner');
    expect(
      within(secretBanner).getByText('rk_live_secret_once_9876543210abcdef'),
    ).toBeInTheDocument();

    await user.click(within(secretBanner).getByRole('button', { name: '我已保存，隐藏明文' }));
    expect(screen.queryByTestId('credential-secret-once-banner')).not.toBeInTheDocument();
  });

  it('P1-UX-08: 监控页实时模式完整渲染五舱熔断状态并支持失败任务重试与死信事件重放', async () => {
    const user = userEvent.setup();
    const calledOps: string[] = [];
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/admin/runs/run-failed-01/retry') && init?.method === 'POST') {
        calledOps.push('retry:run-failed-01');
        return new Response(JSON.stringify({ code: 200, data: { run_uid: 'run-retry-02' } }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (url.includes('/v1/admin/outbox/88/replay') && init?.method === 'POST') {
        calledOps.push('replay:88');
        return new Response(
          JSON.stringify({ code: 200, data: { event_id: 88, target_status: 'PENDING' } }),
          {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          },
        );
      }
      if (url.includes('/v1/health/ready')) {
        return new Response(
          JSON.stringify({
            code: 200,
            data: {
              components: {
                database: { enabled: true, status: 'ok' },
                redis: { enabled: true, status: 'ok' },
                rustfs: { enabled: true, status: 'ok' },
                qdrant: { enabled: true, status: 'ok' },
              },
            },
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }
      if (url.includes('/v1/admin/qos/metrics')) {
        return new Response(
          JSON.stringify({
            code: 200,
            data: {
              runtime_policy: { day_bulk_quota: 4, night_bulk_quota: 16, pause_bulk: false },
              semaphore: {
                total_capacity: 16,
                reserved_p0: 4,
                reserved_p1: 4,
                idle_quota: 8,
                p0_used: 1,
                p1_used: 0,
                p2_used: 2,
              },
              circuits: {
                vision: { state: 'closed', consecutive_failures: 0, failure_threshold: 5 },
                llm_tagging: { state: 'half_open', consecutive_failures: 2, failure_threshold: 5 },
                embedding: { state: 'open', consecutive_failures: 5, failure_threshold: 5 },
                reranker: { state: 'closed', consecutive_failures: 0, failure_threshold: 5 },
                qdrant: { state: 'closed', consecutive_failures: 0, failure_threshold: 5 },
              },
            },
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }
      return new Response(
        JSON.stringify({
          code: 200,
          data: {
            engines: [
              {
                key: 'doc_parser',
                name: '文档与版面解析引擎',
                status: 'online',
                badge: '在线',
                detail: 'office-oxide',
                metric: '就绪',
              },
            ],
            activity: [
              {
                id: 'run-run-failed-01',
                kind: 'run',
                run_uid: 'run-failed-01',
                seq: 10,
                time: '12-27 10:00:00',
                queue_label: '文档解析',
                title: '异常PDF（v1 · parsing）',
                status: 'FAILED',
              },
              {
                id: 'ev-88',
                kind: 'outbox',
                event_id: 88,
                seq: 88,
                time: '12-27 09:59:00',
                queue_label: 'WEBHOOK_NOTIFY',
                title: '死信通知事件（事件 #88）',
                status: 'DEAD',
              },
            ],
            abnormal_documents: [],
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    });

    const { rerender } = renderWithProviders(
      <MonitorPage
        isLiveMode={true}
        activeTab="engines"
        degradeOpen={true}
        onDegradeOpenChange={() => undefined}
        probeTick={0}
      />,
    );

    expect(await screen.findByText('语义向量服务')).toBeInTheDocument();
    expect(screen.getByText('智能标签抽取')).toBeInTheDocument();
    expect(screen.getByText('已熔断降级')).toBeInTheDocument();
    expect(screen.getByText('试探恢复中')).toBeInTheDocument();

    rerender(
      <StrictMode>
        <QueryClientProvider
          client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
        >
          <TooltipProvider>
            <MonitorPage
              isLiveMode={true}
              activeTab="engines"
              degradeOpen={false}
              onDegradeOpenChange={() => undefined}
              probeTick={0}
            />
          </TooltipProvider>
        </QueryClientProvider>
      </StrictMode>,
    );

    await user.click(await screen.findByRole('button', { name: '重试任务' }));
    await user.click(await screen.findByRole('button', { name: '重放失败事件' }));
    expect(calledOps).toEqual(['retry:run-failed-01', 'replay:88']);
  });
});
