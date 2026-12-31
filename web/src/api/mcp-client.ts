import { buildHeaders } from '@/api/client';

export type McpToolName =
  | 'kb_list_kbs'
  | 'kb_search'
  | 'kb_inspect_doc'
  | 'kb_read'
  | 'kb_query_table'
  | 'kb_verify_process';

export interface McpCallResponse {
  status: number;
  durationMs: number;
  tokenEstimate: number;
  isLive: boolean;
  result: unknown;
  metaCitations?: Record<string, unknown>;
  columnCorrections?: Record<string, string>;
  error?: string;
  traceId?: string;
}

let rpcCounter = 1;

function estimateTokens(value: unknown): number {
  const str = typeof value === 'string' ? value : JSON.stringify(value ?? '');
  return Math.max(1, Math.round(str.length / 2.2));
}

export async function callMcpTool(
  kbScope: string,
  name: McpToolName,
  args: Record<string, unknown>,
  options: { allowOfflineFallback?: boolean } = {},
): Promise<McpCallResponse> {
  const start = performance.now();
  const isAllScope = kbScope === '*';
  const headers = buildHeaders(isAllScope ? {} : { kbId: kbScope });
  headers.set('Content-Type', 'application/json');
  const endpoint = isAllScope ? '/mcp?kb_id=*' : `/mcp?kb_id=${encodeURIComponent(kbScope)}`;

  const body = {
    jsonrpc: '2.0',
    id: `console-${rpcCounter++}`,
    method: 'tools/call',
    params: { name, arguments: args },
  };

  try {
    const response = await fetch(endpoint, {
      method: 'POST',
      headers,
      body: JSON.stringify(body),
    });
    const durationMs = Math.max(1, Math.round(performance.now() - start));
    const traceId =
      response.headers.get('X-Trace-ID') ?? response.headers.get('X-Request-ID') ?? undefined;
    const json = (await response.json()) as Record<string, unknown>;
    const bodyTraceId =
      typeof json.trace_id === 'string'
        ? json.trace_id
        : typeof json.request_id === 'string'
          ? json.request_id
          : traceId;
    if (!response.ok || json.error) {
      const errObj = json.error as { message?: string } | undefined;
      return {
        status: response.status,
        durationMs,
        tokenEstimate: 0,
        isLive: true,
        result: json,
        error: errObj?.message ?? String(json.message ?? `MCP 调用返回异常（${response.status}）`),
        traceId: bodyTraceId,
      };
    }

    const resObj = (json.result ?? {}) as Record<string, unknown>;
    const structured = (resObj.structuredContent ?? resObj) as Record<string, unknown>;
    const isToolError = Boolean(resObj.isError);
    if (isToolError) {
      return {
        status: Number(structured.status_code ?? response.status),
        durationMs,
        tokenEstimate: 0,
        isLive: true,
        result: structured,
        error: String(structured.error ?? '工具执行返回错误'),
        traceId: bodyTraceId,
      };
    }

    const citationsRaw =
      structured.citations ??
      (resObj._meta as Record<string, unknown> | undefined)?.citations ??
      {};
    const correctionsRaw = structured.column_corrections;
    const columnCorrections =
      correctionsRaw && typeof correctionsRaw === 'object'
        ? (correctionsRaw as Record<string, string>)
        : undefined;

    return {
      status: response.status,
      durationMs,
      tokenEstimate: estimateTokens(structured),
      isLive: true,
      result: structured,
      metaCitations: { citations: citationsRaw },
      columnCorrections,
      traceId: bodyTraceId,
    };
  } catch (err) {
    const durationMs = Math.max(1, Math.round(performance.now() - start));
    if (options.allowOfflineFallback) {
      return buildOfflineMcpFallback(name, args, durationMs);
    }
    return {
      status: 503,
      durationMs,
      tokenEstimate: 0,
      isLive: true,
      result: null,
      error:
        err instanceof Error
          ? `MCP 服务端连接失败：${err.message}`
          : 'MCP 服务端不可达，请检查服务状态后重试',
    };
  }
}

export function buildOfflineMcpFallback(
  name: McpToolName,
  args: Record<string, unknown>,
  durationMs: number,
): McpCallResponse {
  if (name === 'kb_list_kbs') {
    const keyword = String(args.keyword ?? '')
      .trim()
      .toLowerCase();
    const allKbs = [
      {
        kb_id: 'default-kb',
        name: '企业制度与合规库',
        doc_count: 64,
        chunk_count: 1018,
        table_count: 32,
        active_release_code: 'enterprise-standard@3',
        is_default: true,
      },
      {
        kb_id: 'product-arch-kb',
        name: '产品技术文档库',
        doc_count: 31,
        chunk_count: 420,
        table_count: 14,
        active_release_code: 'enterprise-standard@2',
        is_default: false,
      },
    ];
    const items = keyword
      ? allKbs.filter(
          (k) => k.kb_id.toLowerCase().includes(keyword) || k.name.toLowerCase().includes(keyword),
        )
      : allKbs;
    const payload = {
      default_kb_id: 'default-kb',
      scope_mode: 'all_authorized',
      total: items.length,
      knowledge_bases: items,
      citations: {},
    };
    return {
      status: 200,
      durationMs: Math.max(14, durationMs),
      tokenEstimate: estimateTokens(payload),
      isLive: false,
      result: payload,
      metaCitations: { citations: {} },
    };
  }

  if (name === 'kb_query_table') {
    const payload = {
      table_uid: String(args.table_uid ?? 'tbl-access-matrix-2025'),
      column_corrections: { 回收时限: '回收时限_小时' },
      rows: [
        {
          权限级别: 'L1 常规只读',
          审批人层级: '部门主管',
          复核周期: '每半年',
          回收时限_小时: 24,
          ref: '[ref:c1]',
        },
        {
          权限级别: 'L2 业务编辑',
          审批人层级: '业务负责人',
          复核周期: '每季度',
          回收时限_小时: 4,
          ref: '[ref:c1]',
        },
        {
          权限级别: 'L3 核心管理',
          审批人层级: '信息安全委员会',
          复核周期: '每月',
          回收时限_小时: 2,
          ref: '[ref:c2]',
        },
      ],
      summary_stats: { total_matched_rows: 16, min: 0.5, max: 24, avg: 7.38 },
      citations: {
        c1: {
          ref: 'c1',
          doc_id: 'doc-access-policy-2025',
          release_id: 'enterprise-standard@3',
          build_id: 'bld-20261224',
          lifecycle_status: 'ACTIVE',
          page_no: 3,
          prov_boxes: [[60, 370, 940, 690]],
          precision: 'PrecExactElement',
          preview_url: '/v1/documents/doc-access-policy-2025/pages/3/preview',
        },
      },
    };
    return {
      status: 200,
      durationMs: Math.max(24, durationMs),
      tokenEstimate: 412,
      isLive: false,
      result: payload,
      metaCitations: { citations: payload.citations },
      columnCorrections: payload.column_corrections,
    };
  }

  if (name === 'kb_inspect_doc') {
    const payload = {
      doc_uid: String(args.doc_uid ?? 'doc-access-policy-2025'),
      title: 'ENT-SEC-2025-018 企业数据访问控制与审批规范.pdf',
      total_tokens: 46800,
      outline: [
        { node_id: 'n-ch1', title: '第 1 章 总则与适用范围', pages: '1-2' },
        { node_id: 'n-ch2', title: '第 2 章 访问控制与最小权限原则', pages: '3-5' },
        { node_id: 'n-ch3', title: '第 3 章 审计留痕与例外修订', pages: '4-6' },
      ],
      tables: [
        {
          table_uid: 'tbl-access-matrix-2025',
          title: '核心系统权限审批与复核周期矩阵',
          row_count: 16,
        },
      ],
      citations: {},
    };
    return {
      status: 200,
      durationMs: Math.max(18, durationMs),
      tokenEstimate: 295,
      isLive: false,
      result: payload,
      metaCitations: { citations: payload.citations },
    };
  }

  if (name === 'kb_read') {
    const payload = {
      doc_uid: String(args.doc_uid ?? 'doc-access-policy-2025'),
      node_id: String(args.node_id ?? 'n-2-2'),
      text: '关键业务系统 L3 核心管理账号每月复核一次，离职或转岗后 2 小时内自动收回。[ref:c1]',
      pinned_amendments: [
        { doc_uid: 'doc-amend-2025-01', summary: '第 6.2 条局部修改单：跨部门批量导出须双人联签' },
      ],
      next_cursor: 'demo.hmac.cursor.page2',
      hint: 'STOP_IF_SUFFICIENT',
      citations: {
        c1: {
          ref: 'c1',
          doc_id: 'doc-access-policy-2025',
          page_no: 3,
          lifecycle_status: 'ACTIVE',
          precision: 'PrecExactElement',
        },
      },
    };
    return {
      status: 200,
      durationMs: Math.max(22, durationMs),
      tokenEstimate: 318,
      isLive: false,
      result: payload,
      metaCitations: { citations: payload.citations },
    };
  }

  if (name === 'kb_verify_process') {
    const payload = {
      process_code: String(args.process_code ?? 'proc_data_export_approval'),
      proposed_action: String(args.proposed_action ?? 'export_batch'),
      current_stage: String(args.current_stage ?? 'department_review'),
      verdict: 'REQUIRES_APPROVAL',
      next_stage: 'security_committee_review',
      required_approval_roles: ['信息安全委员会'],
      missing_slots: [],
      advisory_warnings: [],
      explain: '命中《ENT-SEC-2025-018》第 6.2 条局部修改单：跨部门批量导出须双人联签审批。',
      audit_id: 'aud-demo-verify-001',
      citations: {
        c1: {
          ref: 'c1',
          doc_id: 'doc-amend-2025-01',
          page_no: 1,
          lifecycle_status: 'ACTIVE',
          precision: 'PrecExactElement',
        },
      },
    };
    return {
      status: 200,
      durationMs: Math.max(16, durationMs),
      tokenEstimate: estimateTokens(payload),
      isLive: false,
      result: payload,
      metaCitations: { citations: payload.citations },
    };
  }

  const payload = {
    query: String(args.query ?? 'L3 核心系统权限复核周期'),
    facets: { 权限管理: 3, 核心受控: 2, 修订补丁: 1 },
    hits: [
      {
        ref: '[ref:c1]',
        title: 'ENT-SEC-2025-018 企业数据访问控制与审批规范.pdf',
        score: 0.942,
        snippet: 'L3 核心管理账号每月复核一次，变更后 2 小时内自动收回。',
      },
      {
        ref: '[ref:c2]',
        title: '数据访问规范第 6.2 条局部修改单（2025 第 1 号）.ofd',
        score: 0.887,
        snippet: '跨部门批量导出或临时提权须双人联签并开启全程审计录屏。',
      },
    ],
    citations: {
      c1: {
        ref: 'c1',
        doc_id: 'doc-access-policy-2025',
        page_no: 3,
        lifecycle_status: 'ACTIVE',
        precision: 'PrecExactElement',
      },
      c2: {
        ref: 'c2',
        doc_id: 'doc-amend-2025-01',
        page_no: 1,
        lifecycle_status: 'ACTIVE',
        precision: 'PrecExactElement',
      },
    },
  };
  return {
    status: 200,
    durationMs: Math.max(36, durationMs),
    tokenEstimate: 384,
    isLive: false,
    result: payload,
    metaCitations: { citations: payload.citations },
  };
}
