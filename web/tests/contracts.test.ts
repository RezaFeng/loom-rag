import { describe, expect, it, vi } from 'vitest';
import { mapDomOutlineNodes, formatTraceDetail, translateOpName, formatEventTypeLabel, formatFacetLabel } from '@/lib/api-client';
import { callMcpTool } from '@/lib/mcp-client';

describe('前后端契约映射与 MCP 协议回归测试', () => {
  it('mapDomOutlineNodes 正确映射后端 DOMNode.to_tree_dict 字段', () => {
    const mapped = mapDomOutlineNodes([
      {
        node_id: 'n-root-1',
        parent_id: null,
        kind: 'heading',
        title: '第 1 章 总则',
        text: '企业信息安全总则内容',
        level: 1,
        layer: 'BODY',
        page_no: 2,
        children: [
          {
            node_id: 'n-child-1',
            parent_id: 'n-root-1',
            kind: 'paragraph',
            title: '1.1 范围',
            text: '适用于全部在岗员工。',
            level: 2,
            layer: 'BODY',
            page_no: 3,
            children: [],
          },
        ],
      },
    ]);

    expect(mapped[0].nodeId).toBe('n-root-1');
    expect(mapped[0].pageRange).toBe('第 2 页');
    expect(mapped[0].tokenCount).toBeGreaterThan(0);
    expect(mapped[0].children?.[0].nodeId).toBe('n-child-1');
    expect(mapped[0].children?.[0].pageRange).toBe('第 3 页');
  });

  it('translateOpName 与 formatTraceDetail 将算子追踪字典转为自然中文且不出现 object Object', () => {
    expect(translateOpName('recall.bm25@1.0.0', 'bm25')).toBe('稀疏关键词召回');
    expect(translateOpName('graph.hierarchy_ref_walk@1.0.0', 'expanded')).toBe('关联引用条款补全');
    expect(translateOpName('policy.amends_co_recall@1.0.0', 'amended')).toBe('最新修订补丁置顶');
    expect(translateOpName('rank.dpp@1.0.0', 'ranked')).toBe('结果去重与多样性重排');
    expect(translateOpName('evidence.pack@1.0.0', 'evidence')).toBe('证据打包与页码关联');
    const detailText = formatTraceDetail({
      schema_version: 'evidence_set/v1',
      evidence_count: 3,
      citation_count: 3,
      truncated_by_budget: false,
    });
    expect(detailText).toContain('证据数：3');
    expect(detailText).toContain('预算截断：否');
    expect(detailText).not.toContain('schema_version');
    expect(detailText).not.toContain('[object Object]');
    expect(formatFacetLabel('org_domain:信息安全')).toBe('信息安全');
    expect(formatEventTypeLabel('UPSERT_INDEX')).toBe('索引更新');
  });

  it('callMcpTool 正确识别 isError=true 并从 structuredContent 提取 citations 与列名纠偏', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          jsonrpc: '2.0',
          id: '1',
          result: {
            content: [{ type: 'text', text: '文档不存在' }],
            structuredContent: { error: '目标文档不存在', status_code: 404 },
            isError: true,
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      ),
    );
    const errRes = await callMcpTool('default-kb', 'kb_inspect_doc', { doc_uid: 'missing' });
    expect(errRes.error).toBe('目标文档不存在');
    expect(errRes.status).toBe(404);

    vi.spyOn(globalThis, 'fetch').mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          jsonrpc: '2.0',
          id: '2',
          result: {
            content: [{ type: 'text', text: 'ok' }],
            structuredContent: {
              hits: [],
              citations: [{ ref_id: 'c1', page_start: 2 }],
              column_corrections: { 旧列: '新列' },
            },
            isError: false,
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      ),
    );
    const okRes = await callMcpTool('default-kb', 'kb_search', { query: 'test' });
    expect(okRes.error).toBeUndefined();
    expect(okRes.metaCitations).toEqual({ citations: [{ ref_id: 'c1', page_start: 2 }] });
    expect(okRes.columnCorrections).toEqual({ 旧列: '新列' });
  });
});
