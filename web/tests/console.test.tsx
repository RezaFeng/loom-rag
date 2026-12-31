import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { StrictMode } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { App } from '@/app/App';
import { queryClient } from '@/app/queryClient';

function renderConsole(demo = false) {
  queryClient.clear();
  if (demo) {
    window.localStorage.setItem('loom_rag_demo_mode', '1');
  } else {
    window.localStorage.removeItem('loom_rag_demo_mode');
  }
  return render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}

describe('企业知识库服务控制台', () => {
  it('显式演示模式下渲染首页总览并展示通用企业知识库卡片与离线演示提示', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    renderConsole(true);

    expect(await screen.findByText('我的知识库')).toBeInTheDocument();
    expect((await screen.findAllByText('企业制度与合规库')).length).toBeGreaterThanOrEqual(1);
    expect(await screen.findByText('产品技术文档库')).toBeInTheDocument();
    expect(await screen.findByText('离线演示模式')).toBeInTheDocument();
  });

  it('侧边栏展开收起按钮位于底部并可切换导航标签及文档解析对照', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const user = userEvent.setup();
    renderConsole(true);

    const expandBtn = screen.getByRole('button', { name: '展开侧边栏' });
    await user.click(expandBtn);
    expect(screen.getByRole('button', { name: '收起侧边栏' })).toBeInTheDocument();
    expect(screen.getByText('管理员')).toBeInTheDocument();

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    expect(await screen.findByText('知识库目录')).toBeInTheDocument();
    const docLink = screen.getByText('ISO/IEC 27001-2022 信息安全管理体系要求.pdf');
    expect(docLink).toBeInTheDocument();

    await user.click(docLink);
    expect(await screen.findByText('电子原件页')).toBeInTheDocument();
    expect(screen.getByText('解析切片 (4)')).toBeInTheDocument();
  });

  it('支持打开新建知识库弹窗并新增企业知识库', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const user = userEvent.setup();
    renderConsole(true);

    await user.click(screen.getAllByRole('button', { name: '新建知识库' })[0]);
    const dialog = await screen.findByRole('dialog');
    const input = within(dialog).getByLabelText(/知识库名称/);
    await user.type(input, '客户支持手册库');
    await user.click(within(dialog).getByRole('button', { name: '创建知识库' }));

    expect(await screen.findByText('客户支持手册库')).toBeInTheDocument();
  });

  it('知识库页支持打开上传文档抽屉与库配置视图', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const user = userEvent.setup();
    renderConsole(true);

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    await user.click(screen.getByRole('button', { name: '上传文档' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('待入库队列')).toBeInTheDocument();
    await user.click(within(dialog).getByRole('button', { name: '取消' }));

    await user.click(screen.getByRole('tab', { name: '库配置' }));
    expect(await screen.findByText('文档解析规则')).toBeInTheDocument();
    expect(screen.getByText('配置变更与回滚记录')).toBeInTheDocument();
  });

  it('检索测试页支持召回诊断、方案对比抽屉与 MCP 工具离线调测', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const user = userEvent.setup();
    renderConsole(true);

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '检索测试' }));
    expect(await screen.findByText('检索过程（9 步）')).toBeInTheDocument();
    expect(screen.getByText('问题解析与词条识别')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '方案对比' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('检索方案对比')).toBeInTheDocument();
    await user.click(within(dialog).getByRole('button', { name: '关闭' }));

    await user.click(within(nav).getByRole('button', { name: '开放接入' }));
    expect(await screen.findByText('kb_query_table')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: '发送调用' }));
    expect(await screen.findByText('离线演示响应')).toBeInTheDocument();
  });

  it('本体知识与系统监控页完整呈现中文自然术语与降级策略抽屉', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const user = userEvent.setup();
    renderConsole(true);

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '本体知识' }));
    expect((await screen.findAllByText('核心业务系统')).length).toBeGreaterThanOrEqual(1);

    await user.click(screen.getByRole('tab', { name: '词库与标签' }));
    expect(await screen.findByText('标准标签总数')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: '标准版本' }));
    expect(await screen.findByText('已废止标准拦截名单')).toBeInTheDocument();

    await user.click(within(nav).getByRole('button', { name: '系统监控' }));
    expect(await screen.findByText('任务并发配额与分时段限流')).toBeInTheDocument();
    expect(screen.getByText('在线检索队列（保障即时响应）')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '降级策略' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('服务异常自动降级策略')).toBeInTheDocument();
  });

  it('在线模式下加载真实后端知识库与文档数据且不残留静态演示条目', async () => {
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      const jsonResp = (data: unknown) =>
        new Response(JSON.stringify({ code: 200, message: 'ok', data }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      if (url.includes('/v1/health')) {
        return jsonResp({
          status: 'ok',
          app_name: 'loom-rag',
          env: 'dev',
          components: { database: { enabled: true, status: 'ok' } },
        });
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/directories')) {
        return jsonResp([]);
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/releases')) {
        return jsonResp({
          tenant_id: 'default-tenant',
          kb_id: 'kb-live-prod',
          active_release_code: 'console-init@1',
          active_generation: 1,
          revision: 1,
          previous_release_code: null,
          items: [
            {
              release_code: 'console-init@1',
              release_version: 1,
              index_version: '第 1 版',
              compiled_digest: 'abc',
              summary: '初始版本',
              status: 'active',
              published_at: '2026-12-25 10:00',
            },
          ],
        });
      }
      if (url.includes('/v1/admin/kbs')) {
        return jsonResp([
          {
            kb_id: 'kb-live-prod',
            name: '真实在线生产库',
            template_name: '制度标准解析模板',
            embedding_model: 'sparse_local_v1',
            doc_count: 1,
            parsing_count: 0,
            chunk_count: 12,
            table_count: 1,
            total_tokens: 1500,
            config_version: '配置 v1',
            active_release_code: 'console-init@1',
            active_generation: 1,
            revision: 1,
            ontology_enabled: true,
            status: 'normal',
            updated_at: '2026-12-25T10:00:00Z',
          },
        ]);
      }
      if (url.includes('/v1/documents')) {
        return jsonResp({
          records: [
            {
              doc_uid: 'doc-live-001',
              kb_id: 'kb-live-prod',
              title: '真实在线入库规范.pdf',
              mime_type: 'application/pdf',
              std_series_key: 'LIVE-2026-001',
              active_version: 1,
              latest_version: 1,
              lifecycle_status: 'ACTIVE',
              ingest_status: 'COMPLETED',
              chunk_count: 12,
              table_count: 1,
              page_count: 5,
              total_tokens: 1500,
              tags: ['生产合规'],
              directory_id: '',
              updated_at: '2026-12-25T10:00:00Z',
            },
          ],
          now_page: 1,
          total: 1,
        });
      }
      if (url.includes('/v1/admin/monitor/overview')) {
        return jsonResp({
          engines: [],
          online_engine_count: 2,
          total_engine_count: 4,
          qos: {},
          activity: [],
          abnormal_documents: [],
        });
      }
      return jsonResp({});
    });

    renderConsole();
    expect((await screen.findAllByText('真实在线生产库')).length).toBeGreaterThanOrEqual(1);
    expect(await screen.findByText('真实在线入库规范.pdf')).toBeInTheDocument();
    expect(
      screen.queryByText('ISO/IEC 27001-2022 信息安全管理体系要求.pdf'),
    ).not.toBeInTheDocument();
    expect(screen.queryByText('离线演示模式')).not.toBeInTheDocument();
  });

  it('关闭弹窗与抽屉后彻底释放模态遮罩，不残留阻塞层且页面保持可交互', async () => {
    vi.spyOn(globalThis, 'fetch').mockRejectedValue(new Error('offline'));
    const user = userEvent.setup();
    renderConsole();

    await user.click(screen.getAllByRole('button', { name: '新建知识库' })[0]);
    const dialog = await screen.findByRole('dialog');
    await user.click(within(dialog).getByRole('button', { name: '取消' }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '系统监控' }));
    await user.click(screen.getByRole('button', { name: '降级策略' }));
    const sheet = await screen.findByRole('dialog');
    await user.click(within(sheet).getByRole('button', { name: '关闭抽屉' }));
    await waitFor(() => {
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    });

    await user.click(within(nav).getByRole('button', { name: '首页' }));
    expect(await screen.findByText('我的知识库')).toBeInTheDocument();
  });

  it('在线空目录模式下点击上传文档与选择文件不触发递归点击或渲染死循环', async () => {
    let uploadedFormData: FormData | null = null;
    const liveRecords: Array<Record<string, unknown>> = [
      {
        doc_uid: 'doc-live-001',
        kb_id: 'kb-live-upload',
        title: '已有规范.pdf',
        mime_type: 'application/pdf',
        std_series_key: 'LIVE-001',
        active_version: 1,
        latest_version: 1,
        lifecycle_status: 'ACTIVE',
        ingest_status: 'COMPLETED',
        chunk_count: 4,
        table_count: 0,
        page_count: 2,
        total_tokens: 400,
        tags: [],
        directory_id: '',
        updated_at: '2026-12-25T10:00:00Z',
      },
    ];
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      const method = (init?.method ?? 'GET').toUpperCase();
      const jsonResp = (data: unknown) =>
        new Response(JSON.stringify({ code: 200, message: 'ok', data }), {
          status: 200,
          headers: { 'Content-Type': 'application/json' },
        });
      if (url.includes('/v1/health')) {
        return jsonResp({
          status: 'ok',
          app_name: 'loom-rag',
          env: 'dev',
          components: { database: { enabled: true, status: 'ok' } },
        });
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/directories')) {
        return jsonResp([]);
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/releases')) {
        return jsonResp({
          tenant_id: 'default-tenant',
          kb_id: 'kb-live-upload',
          active_release_code: 'console-init@1',
          active_generation: 1,
          revision: 1,
          previous_release_code: null,
          items: [],
        });
      }
      if (url.includes('/v1/admin/kbs')) {
        return jsonResp([
          {
            kb_id: 'kb-live-upload',
            name: '在线上传回归库',
            template_name: '制度标准解析模板',
            embedding_model: 'sparse_local_v1',
            doc_count: liveRecords.length,
            parsing_count: 0,
            chunk_count: 4,
            table_count: 0,
            total_tokens: 400,
            config_version: '配置 v1',
            active_release_code: 'console-init@1',
            active_generation: 1,
            revision: 1,
            ontology_enabled: true,
            status: 'normal',
            updated_at: '2026-12-25T10:00:00Z',
          },
        ]);
      }
      if (url.includes('/v1/documents/upload') && method === 'POST') {
        uploadedFormData = init?.body instanceof FormData ? init.body : null;
        const uploadedTitle = String(uploadedFormData?.get('title') ?? '新上传制度.pdf');
        const uploadedMime = String(uploadedFormData?.get('mime_type') ?? 'application/pdf');
        liveRecords.unshift({
          doc_uid: 'doc-uploaded-001',
          kb_id: 'kb-live-upload',
          title: uploadedTitle,
          mime_type: uploadedMime,
          std_series_key: 'DOC-1',
          active_version: 1,
          latest_version: 1,
          lifecycle_status: 'ACTIVE',
          ingest_status: 'COMPLETED',
          chunk_count: 3,
          table_count: 0,
          page_count: 1,
          total_tokens: 120,
          tags: [],
          directory_id: '',
          updated_at: '2026-12-25T10:05:00Z',
        });
        return jsonResp({
          doc_uid: 'doc-uploaded-001',
          doc_version: 1,
          run_uid: 'run-uploaded-001',
          lifecycle_status: 'ACTIVE',
          ingest_status: 'COMPLETED',
          chunk_count: 3,
        });
      }
      if (url.includes('/v1/documents')) {
        return jsonResp({
          records: liveRecords,
          now_page: 1,
          total: liveRecords.length,
        });
      }
      if (url.includes('/v1/admin/monitor/overview')) {
        return jsonResp({
          engines: [],
          online_engine_count: 2,
          total_engine_count: 4,
          qos: {},
          activity: [],
          abnormal_documents: [],
        });
      }
      return jsonResp({});
    });

    const user = userEvent.setup();
    renderConsole();
    expect((await screen.findAllByText('在线上传回归库')).length).toBeGreaterThanOrEqual(1);

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    expect(await screen.findByText('已有规范.pdf')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '上传文档' }));
    const dialog = await screen.findByRole('dialog');
    expect(within(dialog).getByText('根目录（未分组）')).toBeInTheDocument();

    const fileInput = dialog.querySelector('input[type="file"]') as HTMLInputElement | null;
    expect(fileInput).not.toBeNull();
    let inputClickCount = 0;
    fileInput!.addEventListener('click', () => {
      inputClickCount += 1;
    });
    await user.click(within(dialog).getByText('点击或拖拽文件到此处加入队列'));
    expect(inputClickCount).toBe(1);

    const pdfBytes = new Uint8Array([37, 80, 68, 70, 45, 49, 46, 52]);
    const samplePdf = new File([pdfBytes], '新上传制度.pdf', { type: 'application/pdf' });
    await user.upload(fileInput!, samplePdf);
    expect(await within(dialog).findByText('新上传制度.pdf')).toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: '开始上传与预检' }));
    await screen.findByText('新上传制度.pdf');
    expect(uploadedFormData).not.toBeNull();
    expect(uploadedFormData!.get('file')).toBeInstanceOf(File);
    expect(uploadedFormData!.get('title')).toBe('新上传制度.pdf');
    expect(String(uploadedFormData!.get('client_doc_id') ?? '')).toContain(
      'console:kb-live-upload:',
    );

    await user.click(screen.getByRole('button', { name: '已就绪' }));
    expect(screen.getByText('已有规范.pdf')).toBeInTheDocument();
  });

  it('在线模式下网络异常或超时绝不伪造成功文档，且失败项留在队列中展示真实错误原因', async () => {
    const jsonResp = (data: unknown, status = 200) =>
      new Response(JSON.stringify({ code: status, message: 'success', data }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });

    let uploadAttempt = 0;
    vi.spyOn(globalThis, 'fetch').mockImplementation(
      async (input: RequestInfo | URL, init?: RequestInit) => {
        const url =
          typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.includes('/v1/health')) {
          return jsonResp({ status: 'ok', app_name: 'loom-rag', env: 'test', components: {} });
        }
        if (url.includes('/v1/admin/kbs') && url.includes('/directories')) return jsonResp([]);
        if (url.includes('/v1/admin/kbs') && url.includes('/releases')) {
          return jsonResp({ active_release_code: 'default@1', items: [] });
        }
        if (url.includes('/v1/admin/kbs')) {
          return jsonResp([
            {
              kb_id: 'kb-net-fail',
              name: '网络异常回归库',
              template_name: '制度标准解析模板',
              embedding_model: 'sparse_local_v1',
              doc_count: 0,
              chunk_count: 0,
              table_count: 0,
              total_tokens: 0,
              active_generation: 1,
              config_version: '配置 v1',
              ontology_enabled: true,
              status: 'normal',
              updated_at: '2026-12-25T10:00:00Z',
            },
          ]);
        }
        if (url.includes('/v1/documents/upload') && method === 'POST') {
          uploadAttempt += 1;
          if (uploadAttempt === 1) {
            throw new TypeError('Failed to fetch');
          }
          const abortErr = new Error('The operation was aborted');
          abortErr.name = 'AbortError';
          throw abortErr;
        }
        if (url.includes('/v1/documents')) {
          return jsonResp({ records: [], now_page: 1, total: 0 });
        }
        if (url.includes('/v1/admin/monitor/overview')) {
          return jsonResp({
            engines: [],
            online_engine_count: 2,
            total_engine_count: 4,
            qos: {},
            activity: [],
            abnormal_documents: [],
          });
        }
        return jsonResp({});
      },
    );

    const user = userEvent.setup();
    renderConsole();
    expect((await screen.findAllByText('网络异常回归库')).length).toBeGreaterThanOrEqual(1);

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    await user.click(screen.getByRole('button', { name: '上传文档' }));
    const dialog = await screen.findByRole('dialog');
    const fileInput = dialog.querySelector('input[type="file"]') as HTMLInputElement;

    const sampleFile = new File([new Uint8Array([37, 80, 68, 70])], '网络故障测试.pdf', {
      type: 'application/pdf',
    });
    await user.upload(fileInput, sampleFile);
    await user.click(within(dialog).getByRole('button', { name: '开始上传与预检' }));

    // 网络错误或超时时：抽屉不关闭，队列保留原 Idempotency-Key 并展示“结果未知”提示，绝不伪造 COMPLETED 文档
    expect(await within(dialog).findByText('结果未知')).toBeInTheDocument();
    expect(within(dialog).getByText(/结果未知，可按原提交键恢复查询\/重试/)).toBeInTheDocument();
    expect(screen.queryByText(/24 切片/)).not.toBeInTheDocument();

    // 第二次提交触发 AbortError 超时，同样保持结果未知且不能伪造成功文档
    await user.click(within(dialog).getByRole('button', { name: '开始上传与预检' }));
    expect(await within(dialog).findByText('结果未知')).toBeInTheDocument();
    expect(screen.queryByText(/24 切片/)).not.toBeInTheDocument();
  });

  it('在线模式 202 异步入库通过轮询 GET /v1/runs/{id} 刷新最终失败原因与重试入口', async () => {
    const jsonResp = (data: unknown, status = 200) =>
      new Response(JSON.stringify({ code: status, message: 'success', data }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });

    let runPollCount = 0;
    const liveRecords: Array<Record<string, unknown>> = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(
      async (input: RequestInfo | URL, init?: RequestInit) => {
        const url =
          typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
        const method = (init?.method ?? 'GET').toUpperCase();
        if (url.includes('/v1/health')) {
          return jsonResp({ status: 'ok', app_name: 'loom-rag', env: 'test', components: {} });
        }
        if (url.includes('/v1/admin/kbs') && url.includes('/directories')) return jsonResp([]);
        if (url.includes('/v1/admin/kbs') && url.includes('/releases')) {
          return jsonResp({ active_release_code: 'default@1', items: [] });
        }
        if (url.includes('/v1/admin/kbs')) {
          return jsonResp([
            {
              kb_id: 'kb-run-poll',
              name: '异步轮询回归库',
              template_name: '制度标准解析模板',
              embedding_model: 'sparse_local_v1',
              doc_count: liveRecords.length,
              chunk_count: 0,
              table_count: 0,
              total_tokens: 0,
              active_generation: 1,
              config_version: '配置 v1',
              ontology_enabled: true,
              status: 'normal',
              updated_at: '2026-12-25T10:00:00Z',
            },
          ]);
        }
        if (url.includes('/v1/documents/upload') && method === 'POST') {
          liveRecords.splice(0, liveRecords.length, {
            doc_uid: 'doc-async-001',
            kb_id: 'kb-run-poll',
            title: '长文档扫描件.pdf',
            mime_type: 'application/pdf',
            std_series_key: 'DOC-v1',
            active_version: 0,
            latest_version: 1,
            lifecycle_status: 'DRAFT',
            ingest_status: 'QUEUED',
            run_uid: 'run-async-001',
            run_status: 'QUEUED',
            current_stage: 'queued',
            ingest_progress: 10,
            chunk_count: 0,
            table_count: 0,
            page_count: 1,
            total_tokens: 0,
            tags: [],
            directory_id: '',
            updated_at: '2026-12-25T10:05:00Z',
          });
          return jsonResp(
            {
              doc_uid: 'doc-async-001',
              run_uid: 'run-async-001',
              build_uid: null,
              release_code: 'default@1',
              doc_version: 1,
              active_version: 0,
              lifecycle_status: 'DRAFT',
              ingest_status: 'QUEUED',
              chunk_count: 0,
              warnings: [],
              idempotent_hit: false,
            },
            202,
          );
        }
        if (url.includes('/v1/runs/run-async-001')) {
          runPollCount += 1;
          liveRecords.splice(0, liveRecords.length, {
            doc_uid: 'doc-async-001',
            kb_id: 'kb-run-poll',
            title: '长文档扫描件.pdf',
            mime_type: 'application/pdf',
            std_series_key: 'DOC-v1',
            active_version: 0,
            latest_version: 1,
            lifecycle_status: 'DRAFT',
            ingest_status: 'FAILED',
            run_uid: 'run-async-001',
            run_status: 'FAILED',
            current_stage: 'executing_pipeline',
            ingest_progress: 0,
            error_code: 'ERR_NO_VISION_PROVIDER',
            error_detail: '未配置视觉模型，无法解析纯扫描页',
            retryable: true,
            chunk_count: 0,
            table_count: 0,
            page_count: 1,
            total_tokens: 0,
            tags: [],
            directory_id: '',
            updated_at: '2026-12-25T10:06:00Z',
          });
          return jsonResp({
            run_uid: 'run-async-001',
            tenant_id: 'default-tenant',
            kb_id: 'kb-run-poll',
            doc_uid: 'doc-async-001',
            doc_version: 1,
            generation: 1,
            release_code: 'default@1',
            build_uid: 'build-async-001',
            run_epoch: 1,
            run_status: 'FAILED',
            current_stage: 'executing_pipeline',
            checkpoint: null,
            error_code: 'ERR_NO_VISION_PROVIDER',
            error_detail: '未配置视觉模型，无法解析纯扫描页',
            progress_pct: 0,
            warnings: [],
            retryable: true,
            ingest_status: 'FAILED',
          });
        }
        if (url.includes('/v1/documents')) {
          return jsonResp({ records: liveRecords, now_page: 1, total: liveRecords.length });
        }
        if (url.includes('/v1/admin/monitor/overview')) {
          return jsonResp({
            engines: [],
            online_engine_count: 2,
            total_engine_count: 4,
            qos: {},
            activity: [],
            abnormal_documents: [],
          });
        }
        return jsonResp({});
      },
    );

    const user = userEvent.setup();
    renderConsole();
    expect((await screen.findAllByText('异步轮询回归库')).length).toBeGreaterThanOrEqual(1);

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    await user.click(screen.getByRole('button', { name: '上传文档' }));
    const dialog = await screen.findByRole('dialog');
    const fileInput = dialog.querySelector('input[type="file"]') as HTMLInputElement;

    const samplePdf = new File([new Uint8Array([37, 80, 68, 70])], '长文档扫描件.pdf', {
      type: 'application/pdf',
    });
    await user.upload(fileInput, samplePdf);
    await user.click(within(dialog).getByRole('button', { name: '开始上传与预检' }));

    // 轮询 GET /v1/runs/run-async-001 后自动更新出真实失败原因与“重试解析”操作按钮
    expect(
      await screen.findByText(/未配置视觉模型，无法解析纯扫描页/, {}, { timeout: 6000 }),
    ).toBeInTheDocument();
    expect(runPollCount).toBeGreaterThanOrEqual(1);
    expect(screen.getByRole('button', { name: '重试解析' })).toBeInTheDocument();
  }, 15000);
});
