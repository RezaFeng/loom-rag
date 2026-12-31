import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { createRef, useEffect } from 'react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { App } from '@/app/App';
import { queryClient } from '@/app/queryClient';
import { Dialog, DialogContent, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Sheet, SheetContent, SheetHeader, SheetTitle } from '@/components/ui/sheet';
import { TooltipProvider } from '@/components/ui/tooltip';
import { DocumentCompareView } from '@/features/knowledge/DocumentCompareView';
import FileViewerPane, { type FileViewerPaneControls } from '@/features/knowledge/FileViewerPane';
import { KnowledgeBasePage } from '@/features/knowledge/KnowledgeBasePage';
import { OntologyPage } from '@/features/ontology/OntologyPage';
import { RetrievalPage } from '@/features/retrieval/RetrievalPage';
import type { DirectoryNode, DocumentRecord, KnowledgeBaseSummary } from '@/types/console';

function jsonResp(data: unknown, status = 200): Response {
  return new Response(JSON.stringify({ code: status, message: 'ok', data }), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

const SAMPLE_KB: KnowledgeBaseSummary = {
  kbId: 'kb-pr25',
  name: 'PR25 性能验证库',
  templateName: '制度标准解析模板',
  embeddingModel: 'bge-m3',
  docCount: 1,
  configVersion: '配置 v1',
  ontologyEnabled: true,
  status: 'normal',
  updatedAt: '2026-12-30T00:00:00Z',
  storageLabel: '10 MB',
  indexVersion: '第 1 版',
  defaultProfile: '混合检索',
  effectivePolicy: '仅查现行',
};

const SAMPLE_DOC: DocumentRecord = {
  docUid: 'doc-pr25-1',
  kbId: 'kb-pr25',
  directoryId: '',
  title: '安全规范说明.md',
  stdCode: 'PR25-001',
  fileExt: 'md',
  pageCount: 2,
  version: 'v1',
  lifecycleStatus: 'ACTIVE',
  ingestStatus: 'COMPLETED',
  chunkCount: 400,
  tableCount: 0,
  updatedAt: '2026-12-30T00:00:00Z',
  tags: [],
  mimeType: 'text/markdown',
};

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  window.localStorage.clear();
});

describe('PR25 控制台性能优化与回归验证', () => {
  it('Dialog 与 Sheet 在 open=false 时惰性不挂载子内容，打开后立即挂载', () => {
    let dialogChildMounts = 0;
    let sheetChildMounts = 0;

    function DialogChild() {
      useEffect(() => {
        dialogChildMounts += 1;
      }, []);
      return <div>弹窗惰性正文</div>;
    }

    function SheetChild() {
      useEffect(() => {
        sheetChildMounts += 1;
      }, []);
      return <div>抽屉惰性正文</div>;
    }

    const { rerender } = render(
      <>
        <Dialog open={false} onOpenChange={() => {}}>
          <DialogContent>
            <DialogHeader>
              <DialogTitle>测试弹窗</DialogTitle>
            </DialogHeader>
            <DialogChild />
          </DialogContent>
        </Dialog>
        <Sheet open={false} onOpenChange={() => {}}>
          <SheetContent>
            <SheetHeader>
              <SheetTitle>测试抽屉</SheetTitle>
            </SheetHeader>
            <SheetChild />
          </SheetContent>
        </Sheet>
      </>,
    );

    expect(dialogChildMounts).toBe(0);
    expect(sheetChildMounts).toBe(0);
    expect(screen.queryByText('弹窗惰性正文')).not.toBeInTheDocument();
    expect(screen.queryByText('抽屉惰性正文')).not.toBeInTheDocument();

    rerender(
      <>
        <Dialog open={true} onOpenChange={() => {}}>
          <DialogContent>
            <DialogHeader>
              <DialogTitle>测试弹窗</DialogTitle>
            </DialogHeader>
            <DialogChild />
          </DialogContent>
        </Dialog>
        <Sheet open={true} onOpenChange={() => {}}>
          <SheetContent>
            <SheetHeader>
              <SheetTitle>测试抽屉</SheetTitle>
            </SheetHeader>
            <SheetChild />
          </SheetContent>
        </Sheet>
      </>,
    );

    expect(dialogChildMounts).toBe(1);
    expect(sheetChildMounts).toBe(1);
    expect(screen.getByText('弹窗惰性正文')).toBeInTheDocument();
    expect(screen.getByText('抽屉惰性正文')).toBeInTheDocument();
  });

  it('FileViewerPane 对 .md/.txt 启用轻量原生预览，且搜索具备 250ms 防抖与 IME 组合态保护', async () => {
    const mdFile = new File(
      ['# 安全管理规范\n核心系统账号权限复核周期为每月一次。\n核心系统日志需保留六个月。'],
      '安全规范.md',
      { type: 'text/markdown' },
    );
    const controlRef = createRef<FileViewerPaneControls>();

    render(<FileViewerPane file={mdFile} jumpRequest={null} controlRef={controlRef} />);

    expect(await screen.findByText(/核心系统账号权限复核周期为每月一次/)).toBeInTheDocument();

    act(() => {
      controlRef.current?.toggleSearch();
    });
    const input = await screen.findByLabelText('在原件中搜索');

    vi.useFakeTimers();
    // 输入法组合态期间不触发搜索
    fireEvent.compositionStart(input);
    fireEvent.change(input, { target: { value: '核心系统' } });
    act(() => {
      vi.advanceTimersByTime(300);
    });
    expect(screen.getByText('0/0')).toBeInTheDocument();

    // 组合态结束且经过 250ms 防抖后命中 2 处
    fireEvent.compositionEnd(input, { currentTarget: { value: '核心系统' } });
    act(() => {
      vi.advanceTimersByTime(150);
    });
    expect(screen.getByText('0/0')).toBeInTheDocument();

    act(() => {
      vi.advanceTimersByTime(120);
    });
    expect(screen.getByText('1/2')).toBeInTheDocument();
  });

  it('DocumentCompareView 惰性拉取 /dom 与 /docpack、复用已加载原件下载、并虚拟化大切片列表', async () => {
    const user = userEvent.setup();
    const fetchedUrls: string[] = [];
    const manyChunks = Array.from({ length: 300 }, (_, i) => ({
      chunk_uid: `chk-${i}`,
      chunk_index: i,
      node_id: `n-${i}`,
      kind: 'paragraph',
      heading_path: `第 ${i + 1} 条`,
      chunk_text: `切片内容正文编号 ${i + 1}`,
      page_start: 1,
      token_count: 32,
      tag_facets: [],
      prov_boxes: [],
    }));

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      fetchedUrls.push(url);
      if (url.includes('/chunks')) {
        return jsonResp({ records: manyChunks, now_page: 1, total: manyChunks.length });
      }
      if (url.includes('/raw')) {
        return new Response('# 原件内容\nhello', {
          status: 200,
          headers: { 'Content-Type': 'text/markdown' },
        });
      }
      if (url.includes('/dom')) {
        return jsonResp({
          doc_uid: SAMPLE_DOC.docUid,
          tree: {
            root_nodes: [
              {
                node_id: 'n-0',
                kind: 'heading',
                title: '第一章 总则',
                level: 1,
                page_no: 1,
                children: [],
              },
            ],
          },
          warnings: [],
        });
      }
      if (url.includes('/docpack')) {
        return jsonResp({
          doc_uid: SAMPLE_DOC.docUid,
          docpack_object_key: 'k',
          entries: [{ name: 'dom.json', size_bytes: 123 }],
        });
      }
      if (url.includes('/tables')) return jsonResp([]);
      return jsonResp({ doc_uid: SAMPLE_DOC.docUid, operator_traces: [] });
    });

    const origCreateObjectURL = URL.createObjectURL;
    const origRevokeObjectURL = URL.revokeObjectURL;
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      writable: true,
      value: vi.fn(() => 'blob:reused-raw'),
    });
    Object.defineProperty(URL, 'revokeObjectURL', {
      configurable: true,
      writable: true,
      value: vi.fn(),
    });
    const anchorClickSpy = vi
      .spyOn(HTMLAnchorElement.prototype, 'click')
      .mockImplementation(() => {});

    try {
      render(
        <TooltipProvider>
          <DocumentCompareView doc={SAMPLE_DOC} kbId="kb-pr25" isLiveMode={true} />
        </TooltipProvider>,
      );

      expect(await screen.findByText('切片内容正文编号 1')).toBeInTheDocument();
      // 1. 虚拟化：300 条切片只渲染视口及 overscan 窗口，不一次性挂载全部 300 个 DOM 节点
      const renderedArticles = screen
        .getAllByRole('button')
        .filter((el) => el.tagName === 'ARTICLE');
      expect(renderedArticles.length).toBeGreaterThan(0);
      expect(renderedArticles.length).toBeLessThan(40);

      // 2. 初始视图不请求 /dom 与 /docpack
      expect(fetchedUrls.some((u) => u.includes('/dom'))).toBe(false);
      expect(fetchedUrls.some((u) => u.includes('/docpack'))).toBe(false);

      // 3. 点击下载原件复用内存中的 activeRawFile，不再重复请求 /raw
      const rawCallsBefore = fetchedUrls.filter((u) => u.includes('/raw')).length;
      expect(rawCallsBefore).toBe(1);
      await user.click(screen.getByRole('button', { name: '下载原件' }));
      expect(anchorClickSpy).toHaveBeenCalledTimes(1);
      expect(fetchedUrls.filter((u) => u.includes('/raw')).length).toBe(1);

      // 4. 切到大纲后才按需请求 /dom；切到诊断后才按需请求 /docpack
      await user.click(screen.getByRole('tab', { name: '文档大纲' }));
      expect(await screen.findByText('第一章 总则')).toBeInTheDocument();
      expect(fetchedUrls.filter((u) => u.includes('/dom')).length).toBe(1);
      expect(fetchedUrls.some((u) => u.includes('/docpack'))).toBe(false);

      await user.click(screen.getByRole('tab', { name: '解析诊断' }));
      await user.click(await screen.findByRole('button', { name: /归档产物/ }));
      expect(await screen.findByText('dom.json')).toBeInTheDocument();
      expect(fetchedUrls.filter((u) => u.includes('/docpack')).length).toBe(1);
    } finally {
      Object.defineProperty(URL, 'createObjectURL', {
        configurable: true,
        writable: true,
        value: origCreateObjectURL,
      });
      Object.defineProperty(URL, 'revokeObjectURL', {
        configurable: true,
        writable: true,
        value: origRevokeObjectURL,
      });
    }
  });

  it('KnowledgeBasePage 单次遍历目录计数准确并支持嵌套目录 Set 筛选', async () => {
    const user = userEvent.setup();
    const dirs: DirectoryNode[] = [
      {
        id: 'd-parent',
        kbId: 'kb-pr25',
        parentId: null,
        name: '总制度',
        defaultTags: [],
        children: [
          {
            id: 'd-child-a',
            kbId: 'kb-pr25',
            parentId: 'd-parent',
            name: '子目录A',
            defaultTags: [],
          },
          {
            id: 'd-child-b',
            kbId: 'kb-pr25',
            parentId: 'd-parent',
            name: '子目录B',
            defaultTags: [],
          },
        ],
      },
    ];
    const docs: DocumentRecord[] = [
      { ...SAMPLE_DOC, docUid: 'doc-1', directoryId: 'd-parent', title: '顶层制度.pdf' },
      { ...SAMPLE_DOC, docUid: 'doc-2', directoryId: 'd-child-a', title: '子A制度1.pdf' },
      { ...SAMPLE_DOC, docUid: 'doc-3', directoryId: 'd-child-a', title: '子A制度2.pdf' },
      { ...SAMPLE_DOC, docUid: 'doc-4', directoryId: 'd-child-b', title: '子B制度.pdf' },
    ];

    render(
      <TooltipProvider>
        <KnowledgeBasePage
          kb={SAMPLE_KB}
          isLiveMode={false}
          activeTab="docs"
          directories={dirs}
          documents={docs}
          releaseHistory={[]}
          uploadOpen={false}
          onUploadOpenChange={() => {}}
          onViewDocument={() => {}}
          onDocumentsAdded={() => {}}
          onUpdateDocumentTags={() => {}}
          onSaveDirectory={() => {}}
          onCancelRun={() => {}}
          onReparseDocument={() => {}}
          onDeleteDocument={() => {}}
          onPublishRelease={() => {}}
          onRollbackRelease={() => {}}
        />
      </TooltipProvider>,
    );

    await user.click(screen.getByRole('button', { name: '子目录A' }));
    expect(screen.getByText('子A制度1.pdf')).toBeInTheDocument();
    expect(screen.getByText('子A制度2.pdf')).toBeInTheDocument();
    expect(screen.queryByText('子B制度.pdf')).not.toBeInTheDocument();
    expect(screen.getByText('共 2 份')).toBeInTheDocument();
  });

  it('OntologyPage 按当前激活页签作用域拉取接口并虚拟化大词库表', async () => {
    const fetchedUrls: string[] = [];
    const manyTags = Array.from({ length: 400 }, (_, i) => ({
      id: i + 1,
      dimension: 'subject',
      canonical_name: `标准术语-${i + 1}`,
      aliases: [`简称${i + 1}`],
      doc_freq: i % 10,
      merged_into_id: null,
    }));

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      fetchedUrls.push(url);
      if (url.includes('/v1/admin/tags/pool')) {
        return jsonResp({ tenant_id: 't1', kb_id: 'kb-pr25', tags: manyTags, tombstones: [] });
      }
      if (url.includes('/v1/lexicon/candidates')) {
        return jsonResp({ total: 0, items: [] });
      }
      return jsonResp({ items: [], total: 0, version_groups: [], relations: [], tombstones: [] });
    });

    const { rerender } = render(
      <TooltipProvider>
        <OntologyPage
          kbId="kb-pr25"
          isLiveMode={true}
          documents={[]}
          activeTab="graph"
          createRelationOpen={false}
          onCreateRelationOpenChange={() => {}}
          registerSupersedeOpen={false}
          onRegisterSupersedeOpenChange={() => {}}
        />
      </TooltipProvider>,
    );

    await waitFor(() => {
      expect(fetchedUrls.some((u) => u.includes('/v1/ontology/concepts'))).toBe(true);
    });
    // graph 页签不触发 tag pool / lineage / assertions / rules 等无关接口
    expect(fetchedUrls.some((u) => u.includes('/v1/admin/tags/pool'))).toBe(false);
    expect(fetchedUrls.some((u) => u.includes('/v1/ontology/assertions'))).toBe(false);
    expect(fetchedUrls.some((u) => u.includes('/v1/lexicon/candidates'))).toBe(false);

    rerender(
      <TooltipProvider>
        <OntologyPage
          kbId="kb-pr25"
          isLiveMode={true}
          documents={[]}
          activeTab="lexicon"
          createRelationOpen={false}
          onCreateRelationOpenChange={() => {}}
          registerSupersedeOpen={false}
          onRegisterSupersedeOpenChange={() => {}}
        />
      </TooltipProvider>,
    );

    expect(await screen.findByText('标准术语-1')).toBeInTheDocument();
    // 400 行词库表经虚拟化后仅挂载少量 <tr>
    const rows = document.querySelectorAll('tbody tr');
    expect(rows.length).toBeGreaterThan(0);
    expect(rows.length).toBeLessThan(45);
  });

  it('RetrievalPage 挂载时不自动发起未请求的 retrieve()，并对相同 planA/planB 对比请求去重', async () => {
    const retrieveCalls: Array<Record<string, unknown>> = [];
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/lexicon/taxonomy')) {
        return jsonResp({
          kb_id: 'kb-pr25',
          active_doc_count: 1,
          total_dimensions: 0,
          overflow_dimension_count: 0,
          dimensions: [],
        });
      }
      if (url.includes('/v1/retrieve')) {
        retrieveCalls.push(JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>);
        return jsonResp({
          query: '安全规范说明',
          profile: 'default',
          release_code: 'r1',
          intent: 'StandardHybrid',
          evidences: [],
          facets: {},
          _meta: {},
        });
      }
      return jsonResp({});
    });

    const { rerender } = render(
      <TooltipProvider>
        <RetrievalPage
          kbs={[SAMPLE_KB]}
          activeKbId="kb-pr25"
          isLiveMode={true}
          documents={[SAMPLE_DOC]}
          onChangeKb={() => {}}
          compareOpen={false}
          onCompareOpenChange={() => {}}
          onOpenDocumentPreview={() => {}}
        />
      </TooltipProvider>,
    );

    // 即使传入了 documents 种子标题，也不应主动发起 /v1/retrieve
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    expect(retrieveCalls).toHaveLength(0);

    // 打开方案对比且将 planB 设为与 planA 相同（default === default）时只发 1 次请求
    const user = userEvent.setup();
    rerender(
      <TooltipProvider>
        <RetrievalPage
          kbs={[SAMPLE_KB]}
          activeKbId="kb-pr25"
          isLiveMode={true}
          documents={[SAMPLE_DOC]}
          onChangeKb={() => {}}
          compareOpen={true}
          onCompareOpenChange={() => {}}
          onOpenDocumentPreview={() => {}}
        />
      </TooltipProvider>,
    );

    await waitFor(() => {
      expect(retrieveCalls).toHaveLength(2); // 初始 default vs fast
    });
    retrieveCalls.length = 0;

    // 选择方案 B 为 default（与方案 A 相同） -> 应去重为 1 次请求
    const planBTrigger = screen.getByRole('combobox', { name: '方案 B' });
    await user.click(planBTrigger);
    const sameOpt = await screen.findByRole('option', { name: '混合检索策略（默认）' });
    await user.click(sameOpt);

    await waitFor(() => {
      expect(retrieveCalls).toHaveLength(1);
    });
    expect(retrieveCalls[0].profile).toBe('default');
  });

  it('App pollActiveRuns 在非终态时仅就地更新进度而不触发全量列表重取', async () => {
    let runPollCount = 0;
    let docListCount = 0;

    window.localStorage.setItem(
      'loom_rag_active_runs_v1',
      JSON.stringify([
        {
          kbId: 'kb-pr25',
          docUid: 'doc-poll-1',
          runUid: 'run-poll-1',
          title: '轮询文档.pdf',
          updatedAt: '2026-12-30T00:00:00Z',
        },
      ]),
    );

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/health')) return jsonResp({ status: 'ok', components: {} });
      if (url.includes('/v1/admin/kbs/') && url.includes('/directories')) return jsonResp([]);
      if (url.includes('/v1/admin/kbs/') && url.includes('/releases'))
        return jsonResp({ items: [] });
      if (url.includes('/v1/admin/kbs'))
        return jsonResp([{ kb_id: 'kb-pr25', name: 'PR25 性能验证库', doc_count: 1 }]);
      if (url.includes('/v1/admin/monitor/overview')) {
        return jsonResp({
          online_engine_count: 2,
          total_engine_count: 2,
          engines: [],
          activity: [],
          abnormal_documents: [],
        });
      }
      if (url.includes('/v1/runs/run-poll-1')) {
        runPollCount += 1;
        return jsonResp({
          run_uid: 'run-poll-1',
          tenant_id: 'default-tenant',
          kb_id: 'kb-pr25',
          doc_uid: 'doc-poll-1',
          doc_version: 1,
          generation: 1,
          release_code: 'default@1',
          build_uid: null,
          run_epoch: 1,
          run_status: 'RUNNING',
          current_stage: 'executing_pipeline',
          checkpoint: null,
          error_code: null,
          error_detail: null,
          progress_pct: 60,
          warnings: [],
          retryable: false,
          ingest_status: 'PROCESSING',
        });
      }
      if (url.includes('/v1/documents')) {
        docListCount += 1;
        return jsonResp({
          records: [
            {
              doc_uid: 'doc-poll-1',
              kb_id: 'kb-pr25',
              title: '轮询文档.pdf',
              mime_type: 'application/pdf',
              std_series_key: 'DOC-1',
              active_version: 0,
              latest_version: 1,
              lifecycle_status: 'DRAFT',
              ingest_status: 'PROCESSING',
              run_uid: 'run-poll-1',
              run_status: 'RUNNING',
              ingest_progress: 20,
              chunk_count: 0,
              table_count: 0,
              page_count: 1,
              tags: [],
              directory_id: '',
              updated_at: '2026-12-30T00:00:00Z',
            },
          ],
          now_page: 1,
          total: 1,
        });
      }
      return jsonResp({});
    });

    queryClient.clear();
    render(<App />);

    await waitFor(() => {
      expect(runPollCount).toBeGreaterThanOrEqual(1);
    });
    const docListCountAfterBoot = docListCount;
    // 等待非终态轮询完成后不应触发额外全量列表重取
    await new Promise((r) => setTimeout(r, 150));
    expect(docListCount).toBe(docListCountAfterBoot);
  });
});
