import type {
  ContentLayerFlags,
  DocumentChunkView,
  DomOutlineNode,
  StructuredTableMeta,
  StructuredTableQueryResult,
} from '@/types/console';

export interface ApiEnvelope<T> {
  code: number;
  message: string;
  data: T | null;
}

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: number;
  readonly payload?: unknown;

  constructor(message: string, status: number, code = status, payload?: unknown) {
    super(message);
    this.name = 'ApiClientError';
    this.status = status;
    this.code = code;
    this.payload = payload;
  }
}

export interface RequestOptions extends RequestInit {
  kbId?: string;
  allowHistorical?: boolean;
  timeoutMs?: number;
}

const API_KEY_STORAGE = 'loom_rag_console_api_key';

export function getSavedApiKey(): string {
  try {
    return window.localStorage.getItem(API_KEY_STORAGE) ?? '';
  } catch {
    return '';
  }
}

export function setSavedApiKey(token: string): void {
  try {
    const trimmed = token.trim();
    if (trimmed) {
      window.localStorage.setItem(API_KEY_STORAGE, trimmed);
    } else {
      window.localStorage.removeItem(API_KEY_STORAGE);
    }
  } catch {
    // ignore storage errors in restricted contexts
  }
}

export function buildHeaders(options: RequestOptions = {}): Headers {
  const headers = new Headers(options.headers);
  if (options.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  if (options.kbId && !headers.has('X-KB-ID')) {
    headers.set('X-KB-ID', options.kbId);
  }
  if (options.allowHistorical) {
    headers.set('X-Allow-Historical', 'true');
  }
  const savedKey = getSavedApiKey();
  if (savedKey && !headers.has('Authorization')) {
    headers.set('Authorization', `Bearer ${savedKey}`);
  }
  return headers;
}

export async function apiFetch<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const controller = new AbortController();
  const timeoutMs = options.timeoutMs ?? 8000;
  const timer = window.setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(path, {
      ...options,
      headers: buildHeaders(options),
      signal: options.signal ?? controller.signal,
    });
    const text = await response.text();
    let parsed: any = null;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }
    if (!response.ok) {
      const detail =
        (parsed && typeof parsed === 'object' && (parsed.message || parsed.detail)) ||
        `请求失败（状态码 ${response.status}）`;
      throw new ApiClientError(String(detail), response.status, parsed?.code ?? response.status, parsed);
    }
    if (parsed && typeof parsed === 'object' && 'data' in parsed && 'code' in parsed) {
      return (parsed as ApiEnvelope<T>).data as T;
    }
    return parsed as T;
  } finally {
    window.clearTimeout(timer);
  }
}

export async function fetchPagePreviewObjectUrl(
  kbId: string,
  docUid: string,
  pageNo: number,
  signal?: AbortSignal,
): Promise<string> {
  const response = await fetch(
    `/v1/documents/${encodeURIComponent(docUid)}/pages/${pageNo}/preview`,
    {
      headers: buildHeaders({ kbId }),
      signal,
    },
  );
  if (!response.ok) {
    throw new ApiClientError('预览图加载失败', response.status);
  }
  const blob = await response.blob();
  return URL.createObjectURL(blob);
}

export function downloadJsonFile(filename: string, payload: unknown): void {
  const content = JSON.stringify(payload, null, 2);
  const blob = new Blob([content], { type: 'application/json;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = filename;
  anchor.click();
  URL.revokeObjectURL(url);
}

export interface HealthApiResponse {
  status: string;
  app_name: string;
  env: string;
  components: Record<string, { enabled?: boolean; status?: string; detail?: string }>;
}

export const kbApi = {
  checkHealth: () => apiFetch<HealthApiResponse>('/v1/health', { timeoutMs: 2500 }),

  submitDocument: (
    kbId: string,
    payload: {
      title: string;
      content?: string;
      content_base64?: string;
      mime_type: string;
      client_doc_id?: string;
      vision_policy?: 'strict' | 'allow_partial';
      caller_tags?: string[];
    },
    waitTimeoutMs = 8000,
  ) =>
    apiFetch<{
      doc_uid: string;
      run_uid: string;
      build_uid: string;
      release_code: string;
      doc_version: number;
      active_version: number;
      lifecycle_status: string;
      ingest_status: string;
      chunk_count: number;
      warnings: Array<Record<string, unknown>>;
      idempotent_hit: boolean;
    }>(`/v1/documents?wait_timeout_ms=${waitTimeoutMs}`, {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
      timeoutMs: Math.max(waitTimeoutMs + 4000, 12000),
    }),

  getDocument: (kbId: string, docUid: string) =>
    apiFetch<Record<string, unknown>>(`/v1/documents/${encodeURIComponent(docUid)}`, { kbId }),

  getDocumentDom: (kbId: string, docUid: string) =>
    apiFetch<{
      doc_uid: string;
      doc_version: number;
      build_uid: string;
      total_tokens: number;
      tree: { root_nodes?: Array<Record<string, unknown>>; [k: string]: unknown };
      warnings: Array<Record<string, unknown>>;
    }>(`/v1/documents/${encodeURIComponent(docUid)}/dom`, { kbId }),

  getDocumentChunks: (kbId: string, docUid: string, page = 1, size = 50) =>
    apiFetch<{ records: Array<Record<string, unknown>>; now_page: number; total: number }>(
      `/v1/documents/${encodeURIComponent(docUid)}/chunks?page=${page}&size=${size}`,
      { kbId },
    ),

  getDocumentDocpack: (kbId: string, docUid: string, entry?: string) => {
    const query = entry ? `?entry=${encodeURIComponent(entry)}` : '';
    return apiFetch<{
      doc_uid: string;
      docpack_object_key: string;
      entries: Array<Record<string, unknown>>;
      entry_name?: string | null;
      content?: unknown;
      content_encoding?: string | null;
      size_bytes?: number | null;
    }>(`/v1/documents/${encodeURIComponent(docUid)}/docpack${query}`, { kbId });
  },

  cancelRun: (kbId: string, runUid: string) =>
    apiFetch<{ run_uid: string; run_status: string; cancelled: boolean }>(
      `/v1/runs/${encodeURIComponent(runUid)}/cancel`,
      { method: 'POST', kbId },
    ),

  getEvents: (kbId: string, afterSeq = 0, limit = 30) =>
    apiFetch<{ events: Array<Record<string, unknown>>; next_seq: number; has_more: boolean }>(
      `/v1/events?after_seq=${afterSeq}&limit=${limit}`,
      { kbId },
    ),

  retrieve: (
    kbId: string,
    payload: {
      query: string;
      profile?: string;
      top_k?: number;
      include_abolished?: boolean;
      tag_filters?: string[];
      debug_trace?: boolean;
    },
    allowHistorical = false,
  ) =>
    apiFetch<{
      query: string;
      profile: string;
      release_code: string;
      intent: string;
      evidences: Array<Record<string, unknown>>;
      facets: Record<string, number>;
      _meta: Record<string, unknown>;
      trace?: Record<string, unknown> | null;
    }>('/v1/retrieve', {
      method: 'POST',
      kbId,
      allowHistorical,
      body: JSON.stringify(payload),
    }),

  difyRetrieve: (
    kbId: string,
    payload: {
      knowledge_id: string;
      query: string;
      retrieval_setting: { top_k: number; score_threshold: number };
    },
  ) =>
    apiFetch<{ records: Array<{ content: string; score: number; title: string; metadata: Record<string, unknown> }> }>(
      '/v1/dify/retrieval',
      {
        method: 'POST',
        kbId,
        body: JSON.stringify(payload),
      },
    ),

  listTables: (kbId: string, docUid?: string) => {
    const docQuery = docUid ? `&doc_uid=${encodeURIComponent(docUid)}` : '';
    return apiFetch<Array<Record<string, unknown>>>(`/v1/tables?limit=50${docQuery}`, { kbId });
  },

  queryTable: (
    kbId: string,
    tableUid: string,
    payload: {
      filters?: Array<{ column: string; op: string; value: unknown }>;
      aggregations?: Array<{ column: string; func: string; alias?: string }>;
      limit?: number;
      auto_correct_columns?: boolean;
    },
  ) =>
    apiFetch<Record<string, unknown>>(`/v1/tables/${encodeURIComponent(tableUid)}/query`, {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  listConcepts: (kbId: string) =>
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>('/v1/ontology/concepts', { kbId }),

  createConcept: (kbId: string, payload: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/concepts', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  listAssertions: (kbId: string) =>
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>('/v1/ontology/assertions', { kbId }),

  createAssertion: (kbId: string, payload: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/assertions', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  reviewAssertion: (kbId: string, assertionUid: string, action: 'APPROVE' | 'REJECT') =>
    apiFetch<Record<string, unknown>>(
      `/v1/ontology/assertions/${encodeURIComponent(assertionUid)}/review`,
      {
        method: 'POST',
        kbId,
        body: JSON.stringify({ action }),
      },
    ),

  evaluateApplicability: (kbId: string, facts: Record<string, unknown>, targetConceptUid?: string) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/applicability/evaluate', {
      method: 'POST',
      kbId,
      body: JSON.stringify({
        facts,
        target_concept_uid: targetConceptUid || undefined,
      }),
    }),

  getTagPool: (kbId: string) =>
    apiFetch<{
      tenant_id: string;
      kb_id: string;
      tags: Array<{ id: number; dimension: string; canonical_name: string; aliases: string[]; doc_freq: number; merged_into_id: number | null }>;
      tombstones: Array<{ id: number; target_std_key: string; target_max_year: number | null; declared_by_doc_uid: string; rel_type: string; effective_date: string | null }>;
    }>('/v1/admin/tags/pool', { kbId }),

  bootstrapLexicon: (kbId: string) =>
    apiFetch<{
      scanned_docs: number;
      scanned_chunks: number;
      extracted_terms: number;
      upserted_terms: number;
      created_terms: number;
      extracted_synonyms: number;
      sample_terms: string[];
    }>('/v1/lexicon/bootstrap', {
      method: 'POST',
      kbId,
      body: JSON.stringify({ min_freq: 2, max_terms: 500 }),
    }),

  exportIkDict: async (kbId: string): Promise<string> => {
    const response = await fetch('/v1/lexicon/ik-ext-dict', {
      headers: buildHeaders({ kbId }),
    });
    if (!response.ok) {
      throw new ApiClientError('导出专业词典失败', response.status);
    }
    return response.text();
  },

  getQosMetrics: () => apiFetch<Record<string, unknown>>('/v1/admin/qos/metrics'),

  validatePipeline: (definition: Record<string, unknown> | string) =>
    apiFetch<{ valid: boolean; kind: string; name: string; version: string | number; compiled_digest: string; node_count: number }>(
      '/v1/admin/releases/validate',
      { method: 'POST', body: JSON.stringify({ definition }) },
    ),

  previewRelease: (kbId: string, releaseCode: string, definition: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/admin/releases/preview', {
      method: 'POST',
      kbId,
      body: JSON.stringify({ kb_id: kbId, release_code: releaseCode, definition }),
    }),

  publishRelease: (kbId: string, releaseCode: string, definition: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>(`/v1/admin/kbs/${encodeURIComponent(kbId)}/releases`, {
      method: 'POST',
      kbId,
      body: JSON.stringify({ release_code: releaseCode, definition }),
    }),
};

const VALID_LAYERS = new Set<keyof ContentLayerFlags>(['BODY', 'FURNITURE', 'BACKGROUND', 'INVISIBLE', 'NOTES']);

function normalizeLayer(raw: unknown): keyof ContentLayerFlags {
  const upper = String(raw ?? 'BODY').toUpperCase() as keyof ContentLayerFlags;
  return VALID_LAYERS.has(upper) ? upper : 'BODY';
}

export function mapChunkRecords(records: Array<Record<string, unknown>>): DocumentChunkView[] {
  return records.map((item, idx) => {
    const fallbackLayer = normalizeLayer(item.layer);
    const rawBoxes = Array.isArray(item.prov_boxes) ? item.prov_boxes : [];
    const provBoxes = rawBoxes
      .filter((b): b is Record<string, unknown> => Boolean(b && typeof b === 'object'))
      .map((b) => {
        const coords =
          Array.isArray(b.bbox) && b.bbox.length === 4
            ? (b.bbox as [number, number, number, number])
            : ([60, 120 + (idx % 5) * 110, 940, 210 + (idx % 5) * 110] as [number, number, number, number]);
        return {
          bbox: coords,
          pageNo: Number(b.page_no ?? item.page_start ?? 1),
          layer: b.layer ? normalizeLayer(b.layer) : fallbackLayer,
          precision: (b.precision as 'PrecExactElement' | 'PrecRegionBand' | 'PrecPageAnchor') ?? 'PrecPageAnchor',
          label: String(b.label ?? `切块 ${idx + 1}`),
          chunkUid: String(item.chunk_uid ?? `chk-${idx}`),
        };
      });
    return {
      chunkUid: String(item.chunk_uid ?? `chk-${idx}`),
      chunkIndex: Number(item.chunk_index ?? idx),
      nodeId: String(item.node_id ?? `n-${idx}`),
      headingPath: String(item.heading_path ?? '正文'),
      chunkText: String(item.chunk_text ?? ''),
      pageStart: Number(item.page_start ?? 1),
      tokenCount: Number(item.token_count ?? 0),
      tagFacets: Array.isArray(item.tag_facets) ? item.tag_facets.map(String) : [],
      layer: fallbackLayer,
      provBoxes,
      kind: 'clause',
    };
  });
}

export function mapDomOutlineNodes(rawNodes: Array<Record<string, unknown>>): DomOutlineNode[] {
  return rawNodes.map((node, idx) => {
    const pageNo = Number(node.page_no ?? 1);
    const text = String(node.text ?? '');
    const rawChildren = Array.isArray(node.children) ? (node.children as Array<Record<string, unknown>>) : [];
    const mappedChildren = rawChildren.length > 0 ? mapDomOutlineNodes(rawChildren) : undefined;
    const approxTokens = Number(node.token_count ?? 0) || Math.max(1, Math.round(text.length / 2));
    return {
      nodeId: String(node.node_id ?? node.nodeId ?? `node-${idx}`),
      title: String(node.title || node.kind || `节点 ${idx + 1}`),
      level: Number(node.level ?? 1),
      pageRange: String(node.pageRange ?? `第 ${pageNo} 页`),
      tokenCount: approxTokens,
      keyItems: Array.isArray(node.key_items) ? node.key_items.map(String) : undefined,
      children: mappedChildren,
    };
  });
}

export function mapTableMeta(rows: Array<Record<string, unknown>>): StructuredTableMeta[] {
  return rows.map((r) => ({
    tableUid: String(r.table_uid ?? ''),
    docUid: String(r.doc_uid ?? ''),
    docTitle: String(r.doc_title ?? ''),
    tableTitle: String(r.table_title ?? r.table_uid ?? '未命名表格'),
    columns: Array.isArray(r.columns) ? r.columns.map(String) : [],
    rowCount: Number(r.row_count ?? 0),
    kvContext: r.kv_context && typeof r.kv_context === 'object' ? (r.kv_context as Record<string, string>) : undefined,
  }));
}

export function mapTableQueryResult(res: Record<string, unknown>): StructuredTableQueryResult {
  const summary = (res.summary_stats ?? {}) as Record<string, unknown>;
  return {
    tableUid: String(res.table_uid ?? ''),
    tableTitle: String(res.table_title ?? ''),
    columns: Array.isArray(res.columns) ? res.columns.map(String) : [],
    rows: Array.isArray(res.rows) ? (res.rows as Record<string, unknown>[]) : [],
    totalMatchedRows: Number(res.total_matched_rows ?? 0),
    returnedRows: Number(res.returned_rows ?? 0),
    truncated: Boolean(res.truncated),
    columnCorrections: (res.column_corrections ?? {}) as Record<string, string>,
    summaryStats: {
      totalMatchedRows: Number(summary.total_matched_rows ?? res.total_matched_rows ?? 0),
      columns: (summary.columns ?? {}) as StructuredTableQueryResult['summaryStats']['columns'],
    },
  };
}

const OP_LABEL_MAP: Record<string, string> = {
  'query.analyze': '问题解析与词条识别',
  'query.route': '查询意图识别',
  'recall.bm25': '关键词召回',
  'recall.dense': '语义向量召回',
  'recall.anchor': '精确文号召回',
  'recall.opensearch': '混合索引召回',
  'recall.stat_multihop': '跨文档关联补查',
  'recall.concept': '本体概念扩展召回',
  'gate.pg_visibility': '版本与有效性校验',
  'fusion.dbsf': '关键词与语义融合权重',
  'fusion.rrf': '多路倒排融合排序',
  'graph.hierarchy_ref_walk': '关联引用条款补全',
  'policy.amends_co_recall': '最新修订补丁置顶',
  'evidence.applicability': '规则适用性核验',
  'rank.cross_encoder': '相关性重排序',
  'rank.dpp': '结果去重与多样性重排',
  'rank.mmr': '相关多样性均衡重排',
  'evidence.pack': '证据打包与页码关联',
};

export function translateOpName(op: string, fallbackNodeId?: string): string {
  const base = op.split('@')[0];
  return OP_LABEL_MAP[base] ?? fallbackNodeId ?? '检索处理步骤';
}

export function formatTraceDetail(detail: unknown): string {
  if (typeof detail === 'string') return detail;
  if (!detail || typeof detail !== 'object') return '已完成处理';
  const hiddenKeys = new Set(['schema_version', 'bundle_sha256', 'metrics']);
  const keyMap: Record<string, string> = {
    count: '条数',
    hit_count: '命中',
    dropped: '过滤',
    intent: '类型',
    tokens: '字数',
    total_tokens: '总字数',
    status: '状态',
    evidence_count: '证据数',
    citation_count: '引用数',
    total_evidence_tokens: '证据字数',
    truncated_by_budget: '预算截断',
    degraded: '降级执行',
    protected_count: '精确保送',
    amendment_count: '修订补丁',
    ref_walk_count: '关联引用',
    expanded_term_count: '扩展词数',
    detected_tags: '识别标签',
    std_code: '标准文号',
    clause_no: '条款号',
    year: '年份',
    page_count: '页数',
    warning_count: '告警数',
    chunk_count: '切片数',
    table_chunk_count: '表格切片',
  };
  const entries = Object.entries(detail as Record<string, unknown>)
    .filter(([k, v]) => !hiddenKeys.has(k) && v !== null && v !== undefined && v !== '')
    .slice(0, 4);
  if (entries.length === 0) return '已完成处理';
  return entries
    .map(([k, v]) => {
      const valText =
        typeof v === 'boolean'
          ? v
            ? '是'
            : '否'
          : Array.isArray(v)
            ? v.join('、')
            : typeof v === 'object'
              ? JSON.stringify(v)
              : k === 'intent'
                ? formatIntentLabel(String(v))
                : String(v);
      return `${keyMap[k] ?? k}：${valText}`;
    })
    .join(' ');
}

export function formatFacetLabel(rawKey: string): string {
  const parts = rawKey.split(':');
  return parts.length > 1 ? parts.slice(1).join(':') : rawKey;
}

const INTENT_LABEL_MAP: Record<string, string> = {
  ExactAnchor: '精确文号与条款',
  StandardHybrid: '常规混合检索',
  TabularQuery: '结构化表格查询',
  DeepMultiHop: '跨文档综合分析',
};

export function formatIntentLabel(intent: string): string {
  return INTENT_LABEL_MAP[intent] ?? intent;
}

const EVENT_TYPE_LABEL_MAP: Record<string, string> = {
  UPSERT_INDEX: '索引更新',
  DELETE_VERSION: '版本删除',
  STATUS_SWITCH: '状态切换',
  WEBHOOK_NOTIFY: '回调通知',
};

export function formatEventTypeLabel(eventType: string): string {
  return EVENT_TYPE_LABEL_MAP[eventType] ?? eventType;
}
