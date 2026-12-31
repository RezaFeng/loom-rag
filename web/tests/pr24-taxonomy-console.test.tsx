import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ConfirmDialogHost } from '@/components/ConfirmDialog';
import { TooltipProvider } from '@/components/ui/tooltip';
import { getDimensionMeta } from '@/data/demo-data';
import { OntologyPage } from '@/features/ontology/OntologyPage';
import { RetrievalPage } from '@/features/retrieval/RetrievalPage';
import type { KnowledgeBaseSummary } from '@/types/console';

const TEST_KBS: KnowledgeBaseSummary[] = [
  {
    kbId: 'kb-grid-ops',
    name: '变电运维标准库',
    templateName: '制度标准解析模板',
    embeddingModel: 'bge-m3',
    docCount: 18,
    configVersion: '配置 v1',
    ontologyEnabled: true,
    status: 'normal',
    updatedAt: '2026-12-29T10:00:00Z',
    storageLabel: '120 切片',
    indexVersion: '第 1 版',
    defaultProfile: '混合检索',
    effectivePolicy: '仅查现行',
  },
];

function jsonResponse(data: unknown, status = 200, message = 'ok'): Response {
  return new Response(JSON.stringify({ code: status, message, data }), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('PR24 零硬编码动态标签维度、词包导入导出与多维布尔分面筛选', () => {
  it('getDimensionMeta 为已知维度返回中文标签，为任意自定义行业维度优雅降级', () => {
    expect(getDimensionMeta('doc_type').label).toBe('文档类型');
    expect(getDimensionMeta('org_domain').label).toBe('业务领域');
    expect(getDimensionMeta('voltage_level')).toEqual({
      label: 'voltage_level',
      badgeBg: 'bg-surface-2',
      badgeInk: 'text-ink-2',
    });
    expect(getDimensionMeta('equipment')).toEqual({
      label: 'equipment',
      badgeBg: 'bg-surface-2',
      badgeInk: 'text-ink-2',
    });
  });

  it('OntologyPage 词库页保留任意行业自定义维度，支持 YAML/CSV 词包导入（含 422 逐行错误）、导出与待审同义词审批', async () => {
    const user = userEvent.setup();
    const origCreateObjectURL = URL.createObjectURL;
    const origRevokeObjectURL = URL.revokeObjectURL;
    const createObjectURLMock = vi.fn(() => 'blob:mock-lexicon');
    const revokeObjectURLMock = vi.fn();
    Object.defineProperty(URL, 'createObjectURL', {
      configurable: true,
      writable: true,
      value: createObjectURLMock,
    });
    Object.defineProperty(URL, 'revokeObjectURL', {
      configurable: true,
      writable: true,
      value: revokeObjectURLMock,
    });
    const anchorClickSpy = vi
      .spyOn(HTMLAnchorElement.prototype, 'click')
      .mockImplementation(() => {});

    try {
      let importCalls = 0;
      const reviewRequests: Array<{ url: string; body: Record<string, unknown> }> = [];
      let exportRequestUrl = '';

      vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
        const url =
          typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
        const method = (init?.method ?? 'GET').toUpperCase();

        if (url.includes('/v1/admin/tags/pool')) {
          return jsonResponse({
            tenant_id: 'default-tenant',
            kb_id: 'kb-grid-ops',
            tags: [
              {
                id: 101,
                dimension: 'voltage_level',
                canonical_name: '220kV',
                aliases: ['220千伏'],
                doc_freq: 9,
                merged_into_id: null,
              },
              {
                id: 102,
                dimension: 'equipment',
                canonical_name: '主变压器',
                aliases: ['主变'],
                doc_freq: 12,
                merged_into_id: null,
              },
            ],
            tombstones: [],
          });
        }

        if (url.includes('/v1/lexicon/candidates') && method === 'GET') {
          return jsonResponse({
            total: 2,
            items: [
              {
                concept_uid: 'cand-gis-01',
                dimension: 'equipment',
                canonical_name: '气体绝缘开关设备',
                aliases: ['GIS', '组合电器'],
                description: '高压配电装置术语',
                review_status: 'ADVISORY',
                doc_freq: 5,
              },
              {
                concept_uid: 'cand-bad-02',
                dimension: 'voltage_level',
                canonical_name: '110kV线路',
                aliases: ['110线路'],
                description: null,
                review_status: 'ADVISORY',
                doc_freq: 2,
              },
            ],
          });
        }

        if (
          url.includes('/v1/lexicon/candidates/') &&
          url.includes('/review') &&
          method === 'POST'
        ) {
          const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
          reviewRequests.push({ url, body });
          return jsonResponse({
            concept_uid: url.includes('cand-gis-01') ? 'cand-gis-01' : 'cand-bad-02',
            review_status: body.action === 'APPROVE' ? 'ENFORCED' : 'REJECTED',
          });
        }

        if (url.includes('/v1/lexicon/packages/import') && method === 'POST') {
          importCalls += 1;
          if (importCalls === 1) {
            return jsonResponse(
              {
                errors: [
                  {
                    line: 4,
                    field: 'aliases',
                    reason: 'Spec-Diff Veto 拦截：110kV 与 220kV 电压等级冲突',
                  },
                ],
              },
              422,
              '词包校验失败',
            );
          }
          return jsonResponse({
            created: 2,
            updated: 1,
            unchanged: 0,
            total: 3,
            inherited_kb_ids: ['tenant-public-template'],
          });
        }

        if (url.includes('/v1/lexicon/packages/export') && method === 'GET') {
          exportRequestUrl = url;
          return jsonResponse({
            format: 'csv',
            content: 'dimension,canonical_name,aliases\nvoltage_level,220kV,220千伏\n',
            tag_count: 2,
            synonym_count: 2,
          });
        }

        return jsonResponse({
          items: [],
          total: 0,
          version_groups: [],
          relations: [],
          tombstones: [],
        });
      });

      render(
        <TooltipProvider>
          <OntologyPage
            kbId="kb-grid-ops"
            isLiveMode={true}
            documents={[]}
            activeTab="lexicon"
            createRelationOpen={false}
            onCreateRelationOpenChange={() => {}}
            registerSupersedeOpen={false}
            onRegisterSupersedeOpenChange={() => {}}
          />
          <ConfirmDialogHost />
        </TooltipProvider>,
      );

      // 1. 验证自定义维度 voltage_level 与 equipment 正常渲染，不被强转为 subject ("对象类型")
      expect(await screen.findByText('220kV')).toBeInTheDocument();
      expect(screen.getByText('主变压器')).toBeInTheDocument();
      expect(screen.getAllByText('voltage_level').length).toBeGreaterThanOrEqual(2);
      expect(screen.getAllByText('equipment').length).toBeGreaterThanOrEqual(2);

      // 2. 点击动态生成的自定义维度筛选按钮，仅保留对应维度标签
      const voltageTabBtn = screen.getAllByRole('button', { name: /voltage_level\s*\(?1\)?/ })[0];
      await user.click(voltageTabBtn);
      expect(screen.getByText('220kV')).toBeInTheDocument();
      expect(screen.queryByText('主变压器')).not.toBeInTheDocument();

      // 切回全部维度
      await user.click(screen.getByRole('button', { name: /全部维度/ }));
      expect(screen.getByText('主变压器')).toBeInTheDocument();

      // 3. 测试待审候选同义词展示与 通过 / 驳回 审批流
      const candSection = screen.getByRole('region', { name: '待审候选同义词' });
      expect(within(candSection).getByText('气体绝缘开关设备')).toBeInTheDocument();
      expect(within(candSection).getByText('110kV线路')).toBeInTheDocument();

      const approveBtns = within(candSection).getAllByRole('button', { name: '通过' });
      await user.click(approveBtns[0]);
      expect(reviewRequests[0]).toEqual({
        url: '/v1/lexicon/candidates/cand-gis-01/review',
        body: { action: 'APPROVE' },
      });

      const rejectBtns = within(candSection).getAllByRole('button', { name: '驳回' });
      await user.click(rejectBtns[0]);
      const rejectDialog = await screen.findByRole('alertdialog');
      await user.click(within(rejectDialog).getByRole('button', { name: '确认驳回' }));
      await vi.waitFor(() => {
        expect(reviewRequests[1]).toEqual({
          url: '/v1/lexicon/candidates/cand-bad-02/review',
          body: { action: 'REJECT' },
        });
      });

      // 4. 测试词包导入：首次提交触发 422 逐行报错，修正后再次提交成功
      await user.click(screen.getByRole('button', { name: '导入词包' }));
      const importDialog = await screen.findByRole('dialog');
      const textarea = within(importDialog).getByLabelText(/词包内容/);
      await user.type(textarea, 'dimensions:\n  - dimension: voltage_level');
      const inheritedInput = within(importDialog).getByLabelText(/只读继承公共模板库 ID/);
      await user.type(inheritedInput, 'tenant-public-template');
      await user.click(within(importDialog).getByRole('button', { name: '确认导入' }));

      const alertBox = await within(importDialog).findByRole('alert');
      expect(alertBox).toHaveTextContent('第 4 行');
      expect(alertBox).toHaveTextContent('aliases');
      expect(alertBox).toHaveTextContent('Spec-Diff Veto 拦截：110kV 与 220kV 电压等级冲突');

      // 第二次提交返回 200 并关闭弹窗
      await user.click(within(importDialog).getByRole('button', { name: '确认导入' }));
      await vi.waitFor(() => {
        expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
      });

      // 5. 测试词包导出
      await user.click(screen.getByRole('button', { name: '导出词包' }));
      const exportDialog = await screen.findByRole('dialog');
      await user.click(
        within(exportDialog).getByRole('switch', { name: '包含继承的公共模板词条' }),
      );
      await user.click(within(exportDialog).getByRole('button', { name: '导出并下载' }));

      await vi.waitFor(() => {
        expect(exportRequestUrl).toContain(
          '/v1/lexicon/packages/export?format=yaml&include_inherited=true',
        );
      });
      expect(createObjectURLMock).toHaveBeenCalled();
      expect(anchorClickSpy).toHaveBeenCalled();
      expect(revokeObjectURLMock).toHaveBeenCalled();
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

  it('OntologyPage 演示模式严格隔离导入导出与待审候选接口', () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch');

    render(
      <TooltipProvider>
        <OntologyPage
          kbId="default-kb"
          isLiveMode={false}
          documents={[]}
          activeTab="lexicon"
          createRelationOpen={false}
          onCreateRelationOpenChange={() => {}}
          registerSupersedeOpen={false}
          onRegisterSupersedeOpenChange={() => {}}
        />
      </TooltipProvider>,
    );

    expect(screen.getByRole('button', { name: '导入词包' })).toBeDisabled();
    expect(screen.getByRole('button', { name: '导出词包' })).toBeDisabled();
    expect(screen.queryByRole('region', { name: '待审候选同义词' })).not.toBeInTheDocument();
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it('RetrievalPage 实时模式从 /v1/lexicon/taxonomy 加载动态分面并支持同维度 OR / 跨维度 AND 多选，绝不泄露硬编码 IT 标签', async () => {
    const user = userEvent.setup();
    const retrieveBodies: Array<Record<string, unknown>> = [];

    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url =
        typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes('/v1/lexicon/taxonomy')) {
        return jsonResponse({
          kb_id: 'kb-grid-ops',
          active_doc_count: 18,
          total_dimensions: 2,
          overflow_dimension_count: 0,
          dimensions: [
            {
              dimension: 'doc_type',
              total_values: 2,
              overflow_value_count: 0,
              values: [
                { value: '安全规程', facet: 'doc_type:安全规程', doc_count: 6 },
                { value: '技术标准', facet: 'doc_type:技术标准', doc_count: 4 },
              ],
            },
            {
              dimension: 'voltage_level',
              total_values: 2,
              overflow_value_count: 1,
              values: [
                { value: '220kV', facet: 'voltage_level:220kV', doc_count: 8 },
                { value: '110kV', facet: 'voltage_level:110kV', doc_count: 5 },
              ],
            },
          ],
        });
      }
      if (url.includes('/v1/retrieve')) {
        retrieveBodies.push(JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>);
        return jsonResponse({
          query: '主变倒闸操作安全距离',
          profile: 'default',
          release_code: 'grid@1',
          intent: 'StandardHybrid',
          evidences: [],
          facets: {},
          _meta: {},
        });
      }
      return jsonResponse({});
    });

    render(
      <TooltipProvider>
        <RetrievalPage
          kbs={TEST_KBS}
          activeKbId="kb-grid-ops"
          isLiveMode={true}
          documents={[]}
          onChangeKb={() => {}}
          compareOpen={false}
          onCompareOpenChange={() => {}}
          onOpenDocumentPreview={() => {}}
        />
      </TooltipProvider>,
    );

    // 确认无硬编码 IT 标签泄露
    expect(screen.queryByRole('button', { name: /信息安全/ })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /数据治理/ })).not.toBeInTheDocument();

    // 确认展示通俗中文筛选提示与动态加载的行业标签
    expect(screen.getByText('同分类任选其一，跨分类同时满足')).toBeInTheDocument();
    const safetyRulePill = await screen.findByRole('button', { name: /安全规程/ });
    const techStdPill = screen.getByRole('button', { name: /技术标准/ });
    const kv220Pill = screen.getByRole('button', { name: /220kV/ });
    expect(screen.getByText('voltage_level')).toBeInTheDocument();
    expect(screen.getByText('+1')).toBeInTheDocument();

    // 多选同维度（OR）+ 跨维度（AND）标签
    await user.click(safetyRulePill);
    await user.click(techStdPill);
    await user.click(kv220Pill);
    expect(safetyRulePill).toHaveAttribute('aria-pressed', 'true');
    expect(techStdPill).toHaveAttribute('aria-pressed', 'true');
    expect(kv220Pill).toHaveAttribute('aria-pressed', 'true');

    const searchInput = screen.getByPlaceholderText('输入业务问题、规范名称或条款编号...');
    await user.type(searchInput, '主变倒闸操作安全距离');
    await user.click(screen.getByRole('button', { name: '执行检索' }));

    await vi.waitFor(() => {
      expect(retrieveBodies.length).toBeGreaterThanOrEqual(1);
    });
    expect(retrieveBodies[retrieveBodies.length - 1].tag_filters).toEqual([
      'doc_type:安全规程',
      'doc_type:技术标准',
      'voltage_level:220kV',
    ]);

    // 清空标签筛选
    await user.click(screen.getByRole('button', { name: '清空标签筛选' }));
    expect(safetyRulePill).toHaveAttribute('aria-pressed', 'false');
  });

  it('RetrievalPage 演示模式仅在离线演示时展示演示标签且不请求 /v1/lexicon/taxonomy', () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch');

    render(
      <TooltipProvider>
        <RetrievalPage
          kbs={TEST_KBS}
          activeKbId="default-kb"
          isLiveMode={false}
          documents={[]}
          onChangeKb={() => {}}
          compareOpen={false}
          onCompareOpenChange={() => {}}
          onOpenDocumentPreview={() => {}}
        />
      </TooltipProvider>,
    );

    const filterGroup = screen.getByLabelText('按标签筛选');
    expect(within(filterGroup).getByText('演示标签')).toBeInTheDocument();
    expect(within(filterGroup).getByRole('button', { name: /信息安全/ })).toBeInTheDocument();
    expect(within(filterGroup).getByRole('button', { name: /数据治理/ })).toBeInTheDocument();
    expect(fetchSpy).not.toHaveBeenCalled();
  });
});
