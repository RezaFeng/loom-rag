import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  formatChunkDisplayTags,
  formatChunkDisplayText,
  formatRelativeHeadingPath,
  isNoisyAutoFacet,
  mapDomOutlineNodes,
} from '@/api/client';
import { TooltipProvider } from '@/components/ui/tooltip';
import { IntegrationsPage } from '@/features/integrations/IntegrationsPage';
import { RetrievalPage } from '@/features/retrieval/RetrievalPage';
import type { DocumentRecord, KnowledgeBaseSummary } from '@/types/console';

describe('切片标签去噪格式化与召回检索输入框清空行为', () => {
  it('过滤全书抓取的物理尺寸数值噪声与通用兜底词，并收敛为简洁中文标签', () => {
    expect(isNoisyAutoFacet('spec_param:500mm')).toBe(true);
    expect(isNoisyAutoFacet('spec_param:98437.5mm')).toBe(true);
    expect(isNoisyAutoFacet('spec_param:2cm')).toBe(true);
    expect(isNoisyAutoFacet('topic_domain:通用知识')).toBe(true);
    expect(isNoisyAutoFacet('spec_param:L3 核心受控')).toBe(false);

    const rawFacets = [
      'doc_type:检测报告',
      'spec_param:500mm',
      'spec_param:1000mm',
      'spec_param:98437.5mm',
      'spec_param:0.173mm',
      'org_domain:质量管理',
      'org_domain:内部受控',
      'doc_type:技术标准',
      'doc_type:应急预案',
      'org_domain:运维管理',
      'audience:业务管理者',
      'lifecycle_phase:变更修订',
      'lifecycle_phase:部署上线',
      'topic_domain:流程审批与内控',
      'topic_domain:监控告警与排障',
      'spec_param:L3 核心受控',
    ];

    const display = formatChunkDisplayTags(rawFacets, 4);
    expect(display).toEqual(['检测报告', '质量管理', '流程审批与内控', '变更修订']);
    expect(display.some((t) => t.includes('spec_param') || t.includes('mm'))).toBe(false);
  });

  it('在线模式下召回检索输入框可彻底清空且不会自动回填默认文档名', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      new Response(
        JSON.stringify({
          code: 200,
          data: {
            tags: [],
            query: '施工方案模板',
            profile: 'default',
            release_code: 'default@1',
            intent: 'StandardHybrid',
            evidences: [],
            facets: {},
            _meta: {},
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      ),
    );

    const user = userEvent.setup();
    const kbs: KnowledgeBaseSummary[] = [
      {
        kbId: 'kb-enterprise-reg',
        name: 'kb-enterprise-reg',
        templateName: '制度标准解析模板',
        embeddingModel: 'sparse_local_v1',
        docCount: 1,
        configVersion: '配置 v1',
        ontologyEnabled: true,
        status: 'normal',
        updatedAt: '2026-12-25',
        storageLabel: '1 切片',
        indexVersion: '第 1 版',
        defaultProfile: '混合检索',
        effectivePolicy: '仅查现行',
      },
    ];
    const docs: DocumentRecord[] = [
      {
        docUid: 'doc-1',
        kbId: 'kb-enterprise-reg',
        directoryId: '',
        title: '施工方案模板——110千伏北上变电站高支模方案（盘扣）.docx',
        stdCode: 'DOC-v1',
        fileExt: 'docx',
        pageCount: 10,
        version: 'v1',
        lifecycleStatus: 'ACTIVE',
        ingestStatus: 'COMPLETED',
        chunkCount: 10,
        tableCount: 2,
        updatedAt: '2026-12-25',
        tags: [],
        mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
      },
    ];

    render(
      <TooltipProvider>
        <RetrievalPage
          kbs={kbs}
          activeKbId="kb-enterprise-reg"
          isLiveMode={true}
          documents={docs}
          onChangeKb={() => {}}
          compareOpen={false}
          onCompareOpenChange={() => {}}
          onOpenDocumentPreview={() => {}}
        />
      </TooltipProvider>,
    );

    const input = screen.getByPlaceholderText('输入业务问题、规范名称或条款编号...');
    expect(input).toHaveValue('施工方案模板——110千伏北上变电站高支模方案（盘扣）');

    await user.clear(input);
    expect(input).toHaveValue('');

    await user.type(input, '高大模板确定原则');
    expect(input).toHaveValue('高大模板确定原则');

    const clearBtn = screen.getByRole('button', { name: '清空检索词' });
    await user.click(clearBtn);
    expect(input).toHaveValue('');
  });

  it('mapDomOutlineNodes 过滤空白 paragraph 与伪标题，并支持 1~8 层嵌套目录重建', () => {
    const rawTree: Array<Record<string, unknown>> = [
      {
        node_id: 'p0',
        kind: 'paragraph',
        title: '',
        text: '封面正文段落',
        level: 1,
        layer: 'BODY',
        page_no: 1,
        children: [],
      },
      {
        node_id: 'toc0',
        kind: 'heading',
        title: '目 录',
        text: '',
        level: 1,
        layer: 'BODY',
        page_no: 1,
        children: [],
      },
      {
        node_id: 'h1',
        kind: 'heading',
        title: '第1章 工程概况',
        text: '',
        level: 1,
        layer: 'BODY',
        page_no: 1,
        children: [
          {
            node_id: 'h2-broken',
            kind: 'heading',
            title: '1.1 工程基本情',
            text: '',
            level: 2,
            layer: 'BODY',
            page_no: 1,
            children: [],
          },
          {
            node_id: 'p-tail',
            kind: 'paragraph',
            title: '',
            text: '况',
            level: 2,
            layer: 'BODY',
            page_no: 1,
            children: [],
          },
          {
            node_id: 'p-pseudo',
            kind: 'heading',
            title: '质量等级：合格。',
            text: '',
            level: 2,
            layer: 'BODY',
            page_no: 1,
            children: [],
          },
          {
            node_id: 'h2',
            kind: 'heading',
            title: '1.2 高大模板工程概况',
            text: '',
            level: 2,
            layer: 'BODY',
            page_no: 2,
            children: [
              {
                node_id: 'h3',
                kind: 'heading',
                title: '1.2.1 高大模板确定原则',
                text: '',
                level: 3,
                layer: 'BODY',
                page_no: 2,
                children: [
                  {
                    node_id: 'p-num4',
                    kind: 'paragraph',
                    title: '',
                    text: '1.2.1.1',
                    level: 4,
                    layer: 'BODY',
                    page_no: 2,
                    children: [],
                  },
                  {
                    node_id: 'p-title4',
                    kind: 'paragraph',
                    title: '',
                    text: '集中线荷载大于 20kN/m 的梁',
                    level: 4,
                    layer: 'BODY',
                    page_no: 2,
                    children: [],
                  },
                  {
                    node_id: 'h5',
                    kind: 'heading',
                    title: '1.2.1.1.1 五级子节',
                    text: '',
                    level: 5,
                    layer: 'BODY',
                    page_no: 2,
                    children: [],
                  },
                  {
                    node_id: 'h6',
                    kind: 'heading',
                    title: '1.2.1.1.1.1 六级子节',
                    text: '',
                    level: 6,
                    layer: 'BODY',
                    page_no: 2,
                    children: [],
                  },
                  {
                    node_id: 'h7',
                    kind: 'heading',
                    title: '1.2.1.1.1.1.1 七级子节',
                    text: '',
                    level: 7,
                    layer: 'BODY',
                    page_no: 2,
                    children: [],
                  },
                  {
                    node_id: 'h8',
                    kind: 'heading',
                    title: '1.2.1.1.1.1.1.1 八级子节',
                    text: '',
                    level: 8,
                    layer: 'BODY',
                    page_no: 2,
                    children: [],
                  },
                ],
              },
            ],
          },
        ],
      },
    ];

    const outline = mapDomOutlineNodes(rawTree);
    expect(outline.length).toBe(1);
    expect(outline[0].title).toBe('第1章 工程概况');
    expect(outline[0].children?.map((c) => c.title)).toEqual([
      '1.1 工程基本情况',
      '1.2 高大模板工程概况',
    ]);

    const l3 = outline[0].children?.[1].children?.[0];
    expect(l3?.title).toBe('1.2.1 高大模板确定原则');
    expect(l3?.level).toBe(3);

    const l4 = l3?.children?.[0];
    expect(l4?.title).toBe('1.2.1.1 集中线荷载大于 20kN/m 的梁');
    expect(l4?.level).toBe(4);

    const l8 = l4?.children?.[0]?.children?.[0]?.children?.[0]?.children?.[0];
    expect(l8?.title).toBe('1.2.1.1.1.1.1.1 八级子节');
    expect(l8?.level).toBe(8);
  });

  it('formatRelativeHeadingPath 与 formatChunkDisplayText 剥离切片卡片中反复出现的文档文件名', () => {
    const docTitle = '施工方案模板——110千伏北上变电站高支模方案（盘扣） .docx';

    expect(formatRelativeHeadingPath(docTitle, docTitle)).toBe('');
    expect(
      formatChunkDisplayText(
        `${docTitle}\n高大支模专项施工方案\n（盘扣式钢管支撑架）`,
        docTitle,
        docTitle,
      ),
    ).toBe('高大支模专项施工方案\n（盘扣式钢管支撑架）');

    const chHeading = `${docTitle} > 第1章 工程概况 > 1.2 高大模板工程概况 > 1.2.1 高大模板确定原则`;
    expect(formatRelativeHeadingPath(chHeading, docTitle)).toBe(
      '第1章 工程概况 > 1.2 高大模板工程概况 > 1.2.1 高大模板确定原则',
    );
    expect(
      formatChunkDisplayText(
        `施工方案模板… > … > 1.2.1 高大模板确定原则\n根据住建部[2018]37 号规定执行。`,
        chHeading,
        docTitle,
      ),
    ).toBe('根据住建部[2018]37 号规定执行。');

    expect(formatRelativeHeadingPath('第 2 章 访问控制 > 表头上下文', '其他文档.pdf')).toBe(
      '第 2 章 访问控制 > 表头上下文',
    );
  });

  it('开放接入 MCP 面板支持目标知识库绑定模式切换并调用 kb_list_kbs', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url =
        typeof input === 'string' ? input : input instanceof Request ? input.url : String(input);
      if (url.includes('/mcp?kb_id=*')) {
        return new Response(
          JSON.stringify({
            jsonrpc: '2.0',
            id: 'console-1',
            result: {
              isError: false,
              structuredContent: {
                scope_mode: 'all_authorized',
                total: 2,
                kbs: [
                  { kb_id: 'kb-enterprise-reg', name: '企业制度库', doc_count: 3 },
                  { kb_id: 'kb-ops', name: '运维手册库', doc_count: 2 },
                ],
                citations: {},
              },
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

    const user = userEvent.setup();
    const kbs: KnowledgeBaseSummary[] = [
      {
        kbId: 'kb-enterprise-reg',
        name: '企业制度库',
        templateName: '制度标准解析模板',
        embeddingModel: 'sparse_local_v1',
        docCount: 3,
        configVersion: '配置 v1',
        ontologyEnabled: true,
        status: 'normal',
        updatedAt: '2026-12-25',
        storageLabel: '3 切片',
        indexVersion: '第 1 版',
        defaultProfile: '混合检索',
        effectivePolicy: '仅查现行',
      },
      {
        kbId: 'kb-ops',
        name: '运维手册库',
        templateName: '通用问答解析模板',
        embeddingModel: 'sparse_local_v1',
        docCount: 2,
        configVersion: '配置 v1',
        ontologyEnabled: false,
        status: 'normal',
        updatedAt: '2026-12-25',
        storageLabel: '2 切片',
        indexVersion: '第 1 版',
        defaultProfile: '混合检索',
        effectivePolicy: '仅查现行',
      },
    ];

    render(
      <TooltipProvider>
        <IntegrationsPage
          kbId="kb-enterprise-reg"
          kbs={kbs}
          onChangeKb={() => {}}
          isLiveMode={true}
          documents={[]}
          activeTab="mcp"
          keysOpen={false}
          onKeysOpenChange={() => {}}
        />
      </TooltipProvider>,
    );

    expect(screen.getByText('MCP 服务接入与目标知识库绑定')).toBeInTheDocument();
    expect(screen.getByText(/\/mcp\?kb_id=kb-enterprise-reg$/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: '授权全部知识库（自动选库）' }));
    expect(screen.getByText(/\/mcp\?kb_id=\*$/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /kb_list_kbs/ }));
    await user.click(screen.getByRole('button', { name: '发送调用' }));

    expect(await screen.findByText(/all_authorized/)).toBeInTheDocument();
    expect(fetchSpy).toHaveBeenCalledWith(
      '/mcp?kb_id=*',
      expect.objectContaining({ method: 'POST' }),
    );
    fetchSpy.mockRestore();
  });
});
