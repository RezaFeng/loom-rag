import { StrictMode } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { Tooltip } from '@base-ui/react/tooltip';
import { AppToastProvider } from '@/components/ui/toast';
import { App } from '@/App';
import { callMcpTool } from '@/lib/mcp-client';

function renderLiveConsole() {
  window.localStorage.removeItem('loom_rag_demo_mode');
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <StrictMode>
      <QueryClientProvider client={qc}>
        <Tooltip.Provider>
          <AppToastProvider>
            <App />
          </AppToastProvider>
        </Tooltip.Provider>
      </QueryClientProvider>
    </StrictMode>,
  );
}

afterEach(() => {
  vi.restoreAllMocks();
  window.localStorage.removeItem('loom_rag_demo_mode');
});

describe('PR08 实时控制台双态展示与 Fail-Closed 错误处理', () => {
  it('实时模式下健康检查返回 503/50310 时禁止静默回退演示数据，展示带 trace_id 的错误提示与重试按钮', async () => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(
      async () =>
        new Response(
          JSON.stringify({
            code: 50310,
            message: '核心元数据库不可用，已按 fail-closed 策略拒绝读取',
            trace_id: 'trace-pr08-live-503',
          }),
          {
            status: 503,
            headers: {
              'Content-Type': 'application/json',
              'X-Trace-ID': 'trace-pr08-live-503',
            },
          },
        ),
    );

    renderLiveConsole();

    const alert = await screen.findByRole('alert');
    expect(within(alert).getAllByText(/trace-pr08-live-503/).length).toBeGreaterThanOrEqual(1);
    expect(within(alert).getByRole('button', { name: '重试连接' })).toBeInTheDocument();
    // 禁止静默回退展示演示知识库
    expect(screen.queryByText('企业制度与合规库')).not.toBeInTheDocument();
    expect(screen.queryByText('离线演示模式')).not.toBeInTheDocument();
  });

  it('首页与知识库文档列表并列展示生效版本 (v1 可读) 与最新失败任务 (v2 失败 + error_code)', async () => {
    const dualDoc = {
      doc_uid: 'doc-pr08-dual-001',
      kb_id: 'kb-live-pr08',
      title: 'ISO-27001-安全规范.md',
      mime_type: 'text/markdown',
      std_series_key: 'ISO-27001',
      active_version: 1,
      active_build_uid: 'bld11111-2222-3333-4444-555555555555',
      visible: true,
      latest_version: 2,
      lifecycle_status: 'ACTIVE',
      ingest_status: 'FAILED',
      chunk_count: 12,
      table_count: 1,
      page_count: 4,
      total_tokens: 1800,
      tags: ['信息安全'],
      directory_id: '',
      run_uid: 'run-v2-failed',
      run_status: 'FAILED',
      current_stage: 'parsing',
      error_code: 'INJECTED_V2_FAILURE',
      error_detail: '模拟 v2 解析阶段失败',
      retryable: true,
      latest_run: {
        run_uid: 'run-v2-failed',
        doc_version: 2,
        run_status: 'FAILED',
        current_stage: 'parsing',
        outcome: null,
        error_code: 'INJECTED_V2_FAILURE',
        error_detail: '模拟 v2 解析阶段失败',
        retryable: true,
      },
      updated_at: new Date().toISOString(),
    };

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      const ok = (data: unknown) =>
        new Response(JSON.stringify({ code: 200, message: 'ok', data }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      if (url.includes('/v1/health')) {
        return ok({ status: 'ok', components: { database: { enabled: true, status: 'ok' } } });
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/directories')) return ok([]);
      if (url.includes('/v1/admin/kbs/') && url.includes('/releases')) return ok({ items: [] });
      if (url.includes('/v1/admin/kbs')) {
        return ok([{ kb_id: 'kb-live-pr08', name: '生产合规知识库', doc_count: 1 }]);
      }
      if (url.includes('/v1/documents/upload-capabilities')) {
        return ok({
          max_upload_bytes: 52428800,
          multipart_overhead_bytes: 1048576,
          max_request_body_bytes: 53477376,
          max_inline_json_bytes: 1048576,
          temp_disk_budget_bytes: 536870912,
          default_wait_timeout_ms: 0,
          max_wait_timeout_ms: 10000,
          min_bandwidth_bps: 131072,
          vision_available: false,
          supported_formats: ['md', 'pdf'],
          allow_replace: true,
        });
      }
      if (url.includes('/v1/documents')) {
        return ok({ records: [dualDoc], now_page: 1, total: 1 });
      }
      if (url.includes('/v1/admin/monitor/overview')) {
        return ok({ online_engine_count: 2, total_engine_count: 2, engines: [], activity: [], abnormal_documents: [] });
      }
      return ok({});
    });

    const user = userEvent.setup();
    renderLiveConsole();

    // 首页最近解析动态：严禁折叠成“已完成”，同时展示 v1 可读 与 v2 失败 + 错误码
    expect(await screen.findByText('ISO-27001-安全规范.md')).toBeInTheDocument();
    expect(screen.getByText('v1 可读')).toBeInTheDocument();
    expect(screen.getByText('v2 失败')).toBeInTheDocument();
    expect(screen.getByText('INJECTED_V2_FAILURE')).toBeInTheDocument();

    // 进入知识库页：同时展示 v1 现行 · 可读、短构建号与 v2 失败
    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    expect(await screen.findByText('v1 现行 · 可读')).toBeInTheDocument();
    expect(screen.getByText('构建 bld11111')).toBeInTheDocument();
    expect(screen.getByText('v2 失败')).toBeInTheDocument();
  });

  it('实时模式下 503 故障且知识库列表为空时切换至知识库页面不崩溃，展示可重试占位态', async () => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(
      async () =>
        new Response(
          JSON.stringify({ code: 50310, message: '服务暂不可用', trace_id: 'trace-kb-empty-503' }),
          { status: 503, headers: { 'Content-Type': 'application/json', 'X-Trace-ID': 'trace-kb-empty-503' } },
        ),
    );
    const user = userEvent.setup();
    renderLiveConsole();

    await screen.findByRole('alert');
    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));

    expect(await screen.findByText('知识库列表加载失败')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: '重新加载' })).toBeInTheDocument();
  });

  it('callMcpTool 在实时模式网络故障时返回真实 503 错误而非伪造离线演示数据', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new TypeError('Failed to fetch'));

    const liveRes = await callMcpTool('kb-alpha', 'kb_search', { query: '风险评估' }, { allowOfflineFallback: false });
    expect(liveRes.isLive).toBe(true);
    expect(liveRes.status).toBe(503);
    expect(liveRes.result).toBeNull();
    expect(liveRes.error).toContain('连接失败');
  });
});
