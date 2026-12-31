import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { StrictMode } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from '@/app/App';
import { queryClient } from '@/app/queryClient';

function renderConsole() {
  queryClient.clear();
  return render(
    <StrictMode>
      <App />
    </StrictMode>,
  );
}

function jsonResponse(data: unknown, status = 200, extraHeaders?: Record<string, string>) {
  return new Response(JSON.stringify({ code: status, message: 'ok', data }), {
    status,
    headers: { 'Content-Type': 'application/json', ...(extraHeaders ?? {}) },
  });
}

describe('PR05 控制台流式上传、动态能力、幂等重连与刷新恢复', () => {
  afterEach(() => {
    window.localStorage.clear();
    vi.restoreAllMocks();
  });

  it('动态拉取 upload-capabilities、以 wait_timeout_ms=0 上传、断网保留原 Idempotency-Key 恢复并支持取消', async () => {
    const uploadCalls: Array<{ url: string; idempotencyKey: string | null }> = [];
    const cancelCalls: string[] = [];
    let uploadAttempt = 0;

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/health')) {
        return jsonResponse({
          status: 'ok',
          app_name: 'loom-rag',
          env: 'dev',
          components: { database: { enabled: true, status: 'ok' } },
        });
      }
      if (url.includes('/v1/documents/upload-capabilities')) {
        return jsonResponse({
          max_upload_bytes: 2 * 1024 * 1024,
          multipart_overhead_bytes: 512 * 1024,
          max_request_body_bytes: 2 * 1024 * 1024 + 512 * 1024,
          max_inline_json_bytes: 1024 * 1024,
          temp_disk_budget_bytes: 64 * 1024 * 1024,
          default_wait_timeout_ms: 0,
          max_wait_timeout_ms: 60000,
          min_bandwidth_bps: 131072,
          vision_available: false,
          supported_formats: ['pdf', 'md', 'txt'],
          allow_replace: true,
        });
      }
      if (url.includes('/v1/documents/upload')) {
        const headers = new Headers(init?.headers);
        uploadCalls.push({
          url,
          idempotencyKey: headers.get('Idempotency-Key'),
        });
        uploadAttempt += 1;
        if (uploadAttempt === 1) {
          throw new TypeError('Failed to fetch');
        }
        return jsonResponse(
          {
            doc_uid: 'doc-pr05-001',
            run_uid: 'run-pr05-001',
            build_uid: null,
            release_code: 'default@1',
            doc_version: 1,
            active_version: 0,
            lifecycle_status: 'DRAFT',
            ingest_status: 'QUEUED',
            chunk_count: 0,
            warnings: [],
            idempotent_hit: true,
          },
          202,
          {
            'Idempotency-Key': headers.get('Idempotency-Key') || '',
            Location: '/v1/runs/run-pr05-001',
          },
        );
      }
      if (url.includes('/v1/runs/run-pr05-001/cancel')) {
        cancelCalls.push(url);
        return jsonResponse({
          run_uid: 'run-pr05-001',
          tenant_id: 'default-tenant',
          kb_id: 'kb-pr05',
          doc_uid: 'doc-pr05-001',
          run_status: 'CANCELLED',
          current_stage: 'cancelled',
          cancelled: true,
          already_terminal: false,
        });
      }
      if (url.includes('/v1/runs/run-pr05-001')) {
        return jsonResponse({
          run_uid: 'run-pr05-001',
          tenant_id: 'default-tenant',
          kb_id: 'kb-pr05',
          doc_uid: 'doc-pr05-001',
          doc_version: 1,
          generation: 1,
          release_code: 'default@1',
          build_uid: null,
          run_epoch: 0,
          run_status: 'QUEUED',
          current_stage: 'queued',
          checkpoint: null,
          error_code: null,
          error_detail: null,
          progress_pct: 10,
          warnings: [],
          retryable: false,
          ingest_status: 'QUEUED',
        });
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/directories')) {
        return jsonResponse([]);
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/releases')) {
        return jsonResponse({
          tenant_id: 'default-tenant',
          kb_id: 'kb-pr05',
          active_release_code: 'default@1',
          active_generation: 1,
          revision: 1,
          previous_release_code: null,
          items: [],
        });
      }
      if (url.includes('/v1/admin/kbs')) {
        return jsonResponse([
          {
            kb_id: 'kb-pr05',
            name: 'PR05 验证库',
            template_name: '默认模板',
            embedding_model: 'sparse_local_v1',
            doc_count: 0,
            parsing_count: 0,
            chunk_count: 0,
            table_count: 0,
            total_tokens: 0,
            config_version: 'v1',
            active_release_code: 'default@1',
            active_generation: 1,
            revision: 1,
            ontology_enabled: false,
            status: 'normal',
            updated_at: '2026-12-26T10:00:00Z',
          },
        ]);
      }
      if (url.includes('/v1/documents')) {
        if (uploadAttempt >= 2) {
          return jsonResponse({
            records: [
              {
                doc_uid: 'doc-pr05-001',
                kb_id: 'kb-pr05',
                title: 'pr05-sample.md',
                mime_type: 'text/markdown',
                std_series_key: 'DOC-v1',
                active_version: 0,
                latest_version: 1,
                lifecycle_status: 'DRAFT',
                ingest_status: cancelCalls.length > 0 ? 'FAILED' : 'QUEUED',
                run_uid: 'run-pr05-001',
                run_status: cancelCalls.length > 0 ? 'CANCELLED' : 'QUEUED',
                current_stage: cancelCalls.length > 0 ? 'cancelled' : 'queued',
                ingest_progress: cancelCalls.length > 0 ? 0 : 10,
                chunk_count: 0,
                table_count: 0,
                page_count: 1,
                total_tokens: 0,
                tags: [],
                directory_id: '',
                updated_at: '2026-12-26T10:00:00Z',
              },
            ],
            now_page: 1,
            total: 1,
          });
        }
        return jsonResponse({ records: [], now_page: 1, total: 0 });
      }
      return jsonResponse({});
    });

    const user = userEvent.setup();
    renderConsole();

    const nav = screen.getByRole('navigation', { name: '一级菜单' });
    await user.click(within(nav).getByRole('button', { name: '知识库' }));
    await user.click(await screen.findByRole('button', { name: '上传文档' }));

    const dialog = await screen.findByRole('dialog');
    // 1. 动态能力显示为服务端下发的 2.0 MB，而非写死的 100 MB
    expect(await within(dialog).findByText(/单文件上限 2\.0 MB/)).toBeInTheDocument();

    // 2. 选择一个合法文件加入队列
    const fileInput = document.querySelector('input[type="file"]') as HTMLInputElement;
    expect(fileInput).not.toBeNull();
    const validFile = new File(['# PR05 Test\nbody'], 'pr05-sample.md', { type: 'text/markdown' });
    fireEvent.change(fileInput, { target: { files: [validFile] } });
    expect(await within(dialog).findByText('pr05-sample.md')).toBeInTheDocument();

    // 3. 首次提交模拟响应断网 -> 页面显示“结果未知”并保留原 Idempotency-Key
    await user.click(within(dialog).getByRole('button', { name: '开始上传与预检' }));
    expect(await within(dialog).findByText('结果未知')).toBeInTheDocument();
    expect(within(dialog).getByText(/结果未知，可按原提交键恢复查询\/重试/)).toBeInTheDocument();
    expect(uploadCalls).toHaveLength(1);
    expect(uploadCalls[0].url).toContain('wait_timeout_ms=0');
    expect(uploadCalls[0].idempotencyKey).toBeTruthy();

    // 4. 再次点击重试 -> 必须复用完全相同的 Idempotency-Key 恢复原 run_uid
    await user.click(within(dialog).getByRole('button', { name: '开始上传与预检' }));
    await waitFor(() => {
      expect(uploadCalls).toHaveLength(2);
    });
    expect(uploadCalls[1].idempotencyKey).toBe(uploadCalls[0].idempotencyKey);
    expect(uploadCalls[1].url).toContain('wait_timeout_ms=0');

    // 5. 活跃 run_uid 已持久化到 localStorage 以支撑刷新恢复，并可在列表点击取消任务
    await waitFor(() => {
      const saved = window.localStorage.getItem('loom_rag_active_runs_v1');
      expect(saved).toContain('run-pr05-001');
    });

    const cancelBtn = await screen.findByRole('button', { name: /取消解析|中止/ });
    await user.click(cancelBtn);
    const confirmModal = await screen.findByRole('alertdialog');
    await user.click(within(confirmModal).getByRole('button', { name: '取消解析' }));
    await waitFor(() => {
      expect(cancelCalls).toHaveLength(1);
    });
    expect(await screen.findAllByText('已中止')).not.toHaveLength(0);
    await waitFor(() => {
      expect(window.localStorage.getItem('loom_rag_active_runs_v1')).toBeNull();
    });
  });

  it('PR18 按服务端并发上限发送同批文件，超载重试仅重放失败项及原始键', async () => {
    const calls: Array<{ name: string; batch: FormDataEntryValue | null; key: string | null }> = [];
    let active = 0;
    let peak = 0;
    let overloaded = true;
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = String(input);
      if (url.includes('/v1/health')) return jsonResponse({ status: 'ok', components: {} });
      if (url.endsWith('/upload-capabilities')) {
        return jsonResponse({ max_upload_bytes: 2097152, max_concurrent_uploads: 2 });
      }
      if (url.includes('/documents/upload?')) {
        const form = init?.body as FormData;
        const name = String(form.get('title'));
        calls.push({
          name,
          batch: form.get('batch_uid'),
          key: new Headers(init?.headers).get('Idempotency-Key'),
        });
        active += 1;
        peak = Math.max(peak, active);
        await new Promise((resolve) => setTimeout(resolve, 15));
        active -= 1;
        if (name === 'b.md' && overloaded) {
          overloaded = false;
          return jsonResponse({}, 429);
        }
        return jsonResponse(
          { doc_uid: name, run_uid: 'run-' + name, ingest_status: 'QUEUED', doc_version: 1 },
          202,
        );
      }
      if (url.includes('/directories')) return jsonResponse([]);
      if (url.includes('/releases')) return jsonResponse({ items: [] });
      if (url.includes('/admin/kbs'))
        return jsonResponse([{ kb_id: 'kb-pr18', name: '批量库', doc_count: 0 }]);
      return jsonResponse({ records: [], total: 0 });
    });
    const user = userEvent.setup();
    renderConsole();
    await user.click(
      within(screen.getByRole('navigation', { name: '一级菜单' })).getByRole('button', {
        name: '知识库',
      }),
    );
    await user.click(await screen.findByRole('button', { name: '上传文档' }));
    const dialog = within(await screen.findByRole('dialog'));
    await dialog.findByText(/单文件上限 2.0 MB/);
    const files = ['a.md', 'b.md', 'c.md'].map((name) => new File(['# hello'], name));
    fireEvent.change(document.querySelector('input[type=file]')!, { target: { files } });
    await user.click(dialog.getByRole('button', { name: '开始上传与预检' }));
    await dialog.findByText('上传失败');
    expect(peak).toBe(2);
    expect(calls).toHaveLength(3);
    expect(new Set(calls.map((item) => item.batch)).size).toBe(1);
    expect(calls[0].batch).toMatch(/^[a-f0-9-]{36}$/);
    expect(new Set(calls.map((item) => item.key)).size).toBe(3);
    await user.click(dialog.getByRole('button', { name: '开始上传与预检' }));
    await waitFor(() => expect(calls).toHaveLength(4));
    expect(calls[3]).toEqual(calls[1]);
    await waitFor(() =>
      expect(window.localStorage.getItem('loom_rag_active_runs_v1')).toContain('run-b.md'),
    );
  });

  it('页面刷新后从 localStorage 恢复活跃 run_uid 并立即查询服务端真实进度', async () => {
    window.localStorage.setItem(
      'loom_rag_active_runs_v1',
      JSON.stringify([
        {
          kbId: 'kb-refresh',
          docUid: 'doc-refresh-001',
          runUid: 'run-refresh-001',
          title: '刷新恢复文档.md',
          updatedAt: '2026-12-26T10:00:00Z',
        },
      ]),
    );

    const polledRuns: string[] = [];
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/health')) {
        return jsonResponse({
          status: 'ok',
          app_name: 'loom-rag',
          env: 'dev',
          components: { database: { enabled: true, status: 'ok' } },
        });
      }
      if (url.includes('/v1/runs/run-refresh-001')) {
        polledRuns.push(url);
        return jsonResponse({
          run_uid: 'run-refresh-001',
          tenant_id: 'default-tenant',
          kb_id: 'kb-refresh',
          doc_uid: 'doc-refresh-001',
          doc_version: 1,
          generation: 1,
          release_code: 'default@1',
          build_uid: 'build-refresh-001',
          run_epoch: 1,
          run_status: 'SUCCEEDED',
          current_stage: 'completed',
          checkpoint: null,
          error_code: null,
          error_detail: null,
          progress_pct: 100,
          warnings: [],
          retryable: false,
          ingest_status: 'COMPLETED',
        });
      }
      if (url.includes('/v1/admin/kbs/') && url.includes('/directories')) return jsonResponse([]);
      if (url.includes('/v1/admin/kbs/') && url.includes('/releases')) {
        return jsonResponse({
          tenant_id: 'default-tenant',
          kb_id: 'kb-refresh',
          active_release_code: 'default@1',
          active_generation: 1,
          revision: 1,
          previous_release_code: null,
          items: [],
        });
      }
      if (url.includes('/v1/admin/kbs')) {
        return jsonResponse([
          {
            kb_id: 'kb-refresh',
            name: '刷新恢复库',
            template_name: '默认模板',
            embedding_model: 'sparse_local_v1',
            doc_count: 1,
            parsing_count: 0,
            chunk_count: 3,
            table_count: 0,
            total_tokens: 120,
            config_version: 'v1',
            active_release_code: 'default@1',
            active_generation: 1,
            revision: 1,
            ontology_enabled: false,
            status: 'normal',
            updated_at: '2026-12-26T10:00:00Z',
          },
        ]);
      }
      if (url.includes('/v1/documents')) {
        return jsonResponse({ records: [], now_page: 1, total: 0 });
      }
      return jsonResponse({});
    });

    renderConsole();

    await waitFor(() => {
      expect(polledRuns.length).toBeGreaterThanOrEqual(1);
    });
    // 终态后应从 localStorage 自动清理
    await waitFor(() => {
      expect(window.localStorage.getItem('loom_rag_active_runs_v1')).toBeNull();
    });
  });
});
