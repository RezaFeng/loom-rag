import type {
  ApiCredentialRow,
  ContentLayerFlags,
  DirectoryNode,
  DocumentChunkView,
  DocumentRecord,
  DomOutlineNode,
  FileExtKind,
  KnowledgeBaseSummary,
  LexiconCandidateReviewResponse,
  LexiconCandidatesResponse,
  LexiconPackageExportResponse,
  LexiconPackageImportError,
  LexiconPackageImportResponse,
  LexiconTaxonomyResponse,
  ReleaseHistoryRow,
  StructuredTableMeta,
  StructuredTableQueryResult,
  UploadCapabilities,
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
  readonly traceId?: string;

  constructor(message: string, status: number, code = status, payload?: unknown, traceId?: string) {
    super(message);
    this.name = 'ApiClientError';
    this.status = status;
    this.code = code;
    this.payload = payload;
    this.traceId = traceId;
  }
}

export function extractErrorTraceId(err: unknown): string | undefined {
  if (err instanceof ApiClientError) {
    if (err.traceId) return err.traceId;
    if (err.payload && typeof err.payload === 'object') {
      const p = err.payload as Record<string, unknown>;
      const dataObj =
        p.data && typeof p.data === 'object' ? (p.data as Record<string, unknown>) : undefined;
      const candidate = p.trace_id ?? dataObj?.trace_id ?? p.request_id;
      if (typeof candidate === 'string' && candidate.trim()) return candidate.trim();
    }
  }
  return undefined;
}

export function formatApiError(err: unknown, fallback = '请求失败，请稍后重试'): string {
  if (err instanceof ApiClientError) {
    const base = err.message || `服务返回错误（${err.status}）`;
    const trace = extractErrorTraceId(err);
    return trace ? `${base} (trace_id: ${trace})` : base;
  }
  if (err instanceof Error) {
    if (err.name === 'AbortError' || err.name === 'TimeoutError') {
      return '请求超时（如文档较大，后台可能仍在处理，请稍后刷新文档列表确认）';
    }
    if (err instanceof TypeError) {
      return '网络连接异常或后端服务不可达，请检查服务状态后重试';
    }
    if (err.message) {
      return err.message;
    }
  }
  return fallback;
}

export function isNetworkUncertainError(err: unknown): boolean {
  if (err instanceof ApiClientError) {
    return false;
  }
  if (err instanceof Error) {
    return err.name === 'AbortError' || err.name === 'TimeoutError' || err.name === 'TypeError';
  }
  return false;
}

export interface IngestRunApiResponse {
  run_uid: string;
  tenant_id: string;
  kb_id: string;
  doc_uid: string;
  doc_version: number;
  generation: number;
  release_code: string;
  build_uid: string | null;
  run_epoch: number;
  run_status: string;
  current_stage: string;
  stage?: string | null;
  outcome?: string | null;
  checkpoint: Record<string, unknown> | null;
  error_code: string | null;
  error_detail: string | null;
  progress_pct: number;
  warnings: Array<Record<string, unknown>>;
  retryable: boolean;
  trace_id?: string | null;
  ingest_status: string | null;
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
  if (options.body && !(options.body instanceof FormData) && !headers.has('Content-Type')) {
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
  const timeoutMs = options.timeoutMs ?? 8000;
  const timeoutSignal = AbortSignal.timeout(timeoutMs);
  const combinedSignal =
    options.signal && typeof AbortSignal.any === 'function'
      ? AbortSignal.any([options.signal, timeoutSignal])
      : (options.signal ?? timeoutSignal);
  const response = await fetch(path, {
    ...options,
    headers: buildHeaders(options),
    signal: combinedSignal,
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
    const dataObj =
      parsed && typeof parsed === 'object' && parsed.data && typeof parsed.data === 'object'
        ? (parsed.data as Record<string, unknown>)
        : undefined;
    const traceId =
      response.headers.get('X-Trace-ID') ||
      (parsed && typeof parsed === 'object' && typeof parsed.trace_id === 'string'
        ? parsed.trace_id
        : undefined) ||
      (typeof dataObj?.trace_id === 'string' ? dataObj.trace_id : undefined) ||
      (parsed && typeof parsed === 'object' && typeof parsed.request_id === 'string'
        ? parsed.request_id
        : undefined) ||
      response.headers.get('X-Request-ID') ||
      undefined;
    throw new ApiClientError(
      String(detail),
      response.status,
      parsed?.code ?? response.status,
      parsed,
      traceId,
    );
  }
  if (parsed && typeof parsed === 'object' && 'data' in parsed && 'code' in parsed) {
    return (parsed as ApiEnvelope<T>).data as T;
  }
  return parsed as T;
}

export interface PagePreviewResource {
  url: string;
  renderer: string;
  mediaType: string;
}

export async function fetchPagePreviewResource(
  kbId: string,
  docUid: string,
  pageNo: number,
  signal?: AbortSignal,
): Promise<PagePreviewResource> {
  const response = await fetch(
    `/v1/documents/${encodeURIComponent(docUid)}/pages/${pageNo}/preview`,
    {
      headers: buildHeaders({ kbId }),
      signal,
    },
  );
  if (!response.ok) {
    await response.body?.cancel();
    throw new ApiClientError('预览图加载失败', response.status);
  }
  const renderer = response.headers.get('X-Preview-Renderer') || 'unknown';
  const mediaType = response.headers.get('Content-Type') || 'image/png';
  const blob = await response.blob();
  return {
    url: URL.createObjectURL(blob),
    renderer,
    mediaType,
  };
}

export async function fetchPagePreviewObjectUrl(
  kbId: string,
  docUid: string,
  pageNo: number,
  signal?: AbortSignal,
): Promise<string> {
  const res = await fetchPagePreviewResource(kbId, docUid, pageNo, signal);
  return res.url;
}

export async function fetchDocumentRawBlob(
  kbId: string,
  docUid: string,
  signal?: AbortSignal,
): Promise<{ blob: Blob; contentType: string }> {
  const response = await fetch(`/v1/documents/${encodeURIComponent(docUid)}/raw`, {
    headers: buildHeaders({ kbId }),
    signal,
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new ApiClientError('原件加载失败', response.status);
  }
  const blob = await response.blob();
  return {
    blob,
    contentType: response.headers.get('content-type') ?? blob.type ?? '',
  };
}

async function readBlobHeaderBytes(blob: Blob, maxBytes = 8): Promise<Uint8Array> {
  const head = blob.slice(0, maxBytes);
  if (typeof head.arrayBuffer === 'function') {
    return new Uint8Array(await head.arrayBuffer());
  }
  return new Promise<Uint8Array>((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      resolve(
        reader.result instanceof ArrayBuffer ? new Uint8Array(reader.result) : new Uint8Array(),
      );
    };
    reader.onerror = () => reject(reader.error ?? new Error('读取文件头失败'));
    reader.readAsArrayBuffer(head);
  });
}

export async function normalizeRawDocumentFile(
  blob: Blob,
  filename: string,
  fallbackMime = '',
): Promise<File> {
  const bytes = await readBlobHeaderBytes(blob, 8);
  const isZipOoxml =
    bytes.length >= 4 &&
    bytes[0] === 0x50 &&
    bytes[1] === 0x4b &&
    bytes[2] === 0x03 &&
    bytes[3] === 0x04;
  const isPdf =
    bytes.length >= 5 &&
    bytes[0] === 0x25 &&
    bytes[1] === 0x50 &&
    bytes[2] === 0x44 &&
    bytes[3] === 0x46 &&
    bytes[4] === 0x2d;

  let resolvedName = filename || 'document';
  let resolvedMime = fallbackMime || blob.type || 'application/octet-stream';

  if (isZipOoxml) {
    if (/\.doc$/i.test(resolvedName)) {
      resolvedName = resolvedName.replace(/\.doc$/i, '.docx');
      resolvedMime = 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
    } else if (/\.xls$/i.test(resolvedName)) {
      resolvedName = resolvedName.replace(/\.xls$/i, '.xlsx');
      resolvedMime = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
    } else if (/\.ppt$/i.test(resolvedName)) {
      resolvedName = resolvedName.replace(/\.ppt$/i, '.pptx');
      resolvedMime = 'application/vnd.openxmlformats-officedocument.presentationml.presentation';
    }
  } else if (isPdf) {
    resolvedMime = 'application/pdf';
  }

  return new File([blob], resolvedName, { type: resolvedMime });
}

export async function downloadDocumentRawFile(
  kbId: string,
  docUid: string,
  filename: string,
): Promise<void> {
  const { blob } = await fetchDocumentRawBlob(kbId, docUid);
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = filename;
  anchor.click();
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export function downloadJsonFile(filename: string, payload: unknown): void {
  const content = JSON.stringify(payload, null, 2);
  downloadTextFile(filename, content, 'application/json;charset=utf-8');
}

export function downloadTextFile(
  filename: string,
  content: string,
  mimeType = 'text/plain;charset=utf-8',
): void {
  const blob = new Blob([content], { type: mimeType });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = filename;
  anchor.click();
  URL.revokeObjectURL(url);
}

export function extractLexiconImportErrors(err: unknown): LexiconPackageImportError[] {
  if (!(err instanceof ApiClientError) || !err.payload || typeof err.payload !== 'object') {
    return [];
  }
  const payload = err.payload as Record<string, unknown>;
  const dataObj =
    payload.data && typeof payload.data === 'object'
      ? (payload.data as Record<string, unknown>)
      : undefined;
  const detailObj =
    payload.detail && typeof payload.detail === 'object'
      ? (payload.detail as Record<string, unknown>)
      : undefined;
  const rawErrors = dataObj?.errors ?? payload.errors ?? detailObj?.errors;
  if (!Array.isArray(rawErrors)) return [];
  return rawErrors
    .filter((item): item is Record<string, unknown> => Boolean(item && typeof item === 'object'))
    .map((item) => ({
      line: Number(item.line ?? 0),
      field: String(item.field ?? ''),
      reason: String(item.reason ?? item.message ?? '校验失败'),
    }));
}

export function fetchLexiconTaxonomy(kbId: string): Promise<LexiconTaxonomyResponse> {
  const qs = new URLSearchParams();
  if (kbId) qs.set('kb_id', kbId);
  return apiFetch<LexiconTaxonomyResponse>(`/v1/lexicon/taxonomy?${qs.toString()}`, { kbId });
}

export function importLexiconPackage(
  kbId: string,
  payload: { format: 'yaml' | 'csv'; content: string; inherited_kb_ids?: string[] },
): Promise<LexiconPackageImportResponse> {
  return apiFetch<LexiconPackageImportResponse>('/v1/lexicon/packages/import', {
    method: 'POST',
    kbId,
    body: JSON.stringify(payload),
    timeoutMs: 15000,
  });
}

export function exportLexiconPackage(
  kbId: string,
  format: 'yaml' | 'csv' = 'yaml',
  includeInherited = false,
): Promise<LexiconPackageExportResponse> {
  const qs = new URLSearchParams({
    format,
    include_inherited: includeInherited ? 'true' : 'false',
  });
  return apiFetch<LexiconPackageExportResponse>(`/v1/lexicon/packages/export?${qs.toString()}`, {
    kbId,
  });
}

export function fetchLexiconCandidates(
  kbId: string,
  reviewStatus = 'ADVISORY',
): Promise<LexiconCandidatesResponse> {
  const qs = new URLSearchParams();
  if (reviewStatus) qs.set('review_status', reviewStatus);
  return apiFetch<LexiconCandidatesResponse>(`/v1/lexicon/candidates?${qs.toString()}`, { kbId });
}

export function reviewLexiconCandidate(
  kbId: string,
  conceptUid: string,
  payload: {
    action: 'APPROVE' | 'REJECT';
    canonical_name?: string;
    aliases?: string[];
    description?: string;
  },
): Promise<LexiconCandidateReviewResponse> {
  return apiFetch<LexiconCandidateReviewResponse>(
    `/v1/lexicon/candidates/${encodeURIComponent(conceptUid)}/review`,
    {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    },
  );
}

export interface HealthApiResponse {
  status: string;
  app_name: string;
  env: string;
  components: Record<string, { enabled?: boolean; status?: string; detail?: string }>;
}

export const kbApi = {
  checkHealth: () => apiFetch<HealthApiResponse>('/v1/health', { timeoutMs: 2500 }),

  getUploadCapabilities: (kbId?: string) =>
    apiFetch<UploadCapabilities>('/v1/documents/upload-capabilities', {
      kbId,
      timeoutMs: 4000,
    }),

  uploadDocumentFile: (
    kbId: string,
    file: File,
    meta: {
      title?: string;
      mimeType?: string;
      visionPolicy?: 'strict' | 'allow_partial';
      callerTags?: string[];
      directoryId?: string;
      clientDocId?: string;
      mode?: 'auto' | 'create' | 'replace';
      targetDocUid?: string;
      expectedVersion?: number;
      idempotencyKey?: string;
      batchUid?: string;
      minBandwidthBps?: number;
    } = {},
    waitTimeoutMs = 0,
  ) => {
    const formData = new FormData();
    formData.append('file', file, meta.title || file.name);
    if (meta.batchUid) formData.append('batch_uid', meta.batchUid);
    if (meta.title) formData.append('title', meta.title);
    if (meta.mimeType) formData.append('mime_type', meta.mimeType);
    if (meta.visionPolicy) formData.append('vision_policy', meta.visionPolicy);
    formData.append('caller_tags_json', JSON.stringify(meta.callerTags ?? []));
    if (meta.directoryId) formData.append('directory_id', meta.directoryId);
    if (meta.clientDocId) formData.append('client_doc_id', meta.clientDocId);
    if (meta.mode) formData.append('mode', meta.mode);
    if (meta.targetDocUid) formData.append('target_doc_uid', meta.targetDocUid);
    if (meta.expectedVersion !== undefined)
      formData.append('expected_version', String(meta.expectedVersion));
    const minBps = Math.max(16384, meta.minBandwidthBps ?? 131072);
    const transferBudgetMs = Math.ceil((file.size / minBps) * 1000) + 15000;
    return apiFetch<{
      doc_uid: string;
      run_uid: string;
      build_uid: string | null;
      release_code: string;
      doc_version: number;
      active_version: number;
      lifecycle_status: string;
      ingest_status: string;
      chunk_count: number;
      warnings: Array<Record<string, unknown>>;
      idempotent_hit: boolean;
    }>(`/v1/documents/upload?wait_timeout_ms=${waitTimeoutMs}`, {
      method: 'POST',
      kbId,
      headers: meta.idempotencyKey ? { 'Idempotency-Key': meta.idempotencyKey } : undefined,
      body: formData,
      timeoutMs: Math.max(transferBudgetMs + waitTimeoutMs, 30000),
    });
  },

  listDocuments: (
    kbId: string,
    params?: { allKbs?: boolean; q?: string; page?: number; size?: number },
  ) => {
    const qs = new URLSearchParams();
    if (params?.allKbs) qs.set('all_kbs', 'true');
    if (params?.q) qs.set('q', params.q);
    qs.set('page', String(params?.page ?? 1));
    qs.set('size', String(params?.size ?? 100));
    return apiFetch<{ records: Array<Record<string, unknown>>; now_page: number; total: number }>(
      `/v1/documents?${qs.toString()}`,
      { kbId },
    );
  },

  deleteDocument: (kbId: string, docUid: string) =>
    apiFetch<{ doc_uid: string; deleted: boolean }>(`/v1/documents/${encodeURIComponent(docUid)}`, {
      method: 'DELETE',
      kbId,
    }),

  updateDocumentMetadata: (
    kbId: string,
    docUid: string,
    payload: { tags?: string[]; directory_id?: string | null },
  ) =>
    apiFetch<{ doc_uid: string; tags: string[]; directory_id: string }>(
      `/v1/documents/${encodeURIComponent(docUid)}/metadata`,
      {
        method: 'PATCH',
        kbId,
        body: JSON.stringify(payload),
      },
    ),

  reparseDocument: (kbId: string, docUid: string, waitTimeoutMs = 0, idempotencyKey?: string) =>
    apiFetch<{
      doc_uid: string;
      run_uid: string;
      build_uid: string | null;
      doc_version: number;
      active_version: number;
      lifecycle_status: string;
      ingest_status: string;
      chunk_count: number;
    }>(`/v1/documents/${encodeURIComponent(docUid)}/reparse?wait_timeout_ms=${waitTimeoutMs}`, {
      method: 'POST',
      kbId,
      headers: idempotencyKey ? { 'Idempotency-Key': idempotencyKey } : undefined,
      timeoutMs: Math.max(waitTimeoutMs + 10000, 15000),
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

  getDocumentDocpack: (
    kbId: string,
    docUid: string,
    entry?: string,
    options?: { preview?: boolean },
  ) => {
    const params = new URLSearchParams();
    if (entry) params.set('entry', entry);
    if (entry && options?.preview) params.set('preview', 'true');
    const qs = params.toString();
    return apiFetch<{
      doc_uid: string;
      docpack_object_key: string;
      entries: Array<Record<string, unknown>>;
      entry_name?: string | null;
      content?: unknown;
      content_type?: string | null;
      content_encoding?: string | null;
      size_bytes?: number | null;
    }>(`/v1/documents/${encodeURIComponent(docUid)}/docpack${qs ? `?${qs}` : ''}`, { kbId });
  },

  getRun: (kbId: string, runUid: string) =>
    apiFetch<IngestRunApiResponse>(`/v1/runs/${encodeURIComponent(runUid)}`, {
      kbId,
      timeoutMs: 6000,
    }),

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
    apiFetch<{
      records: Array<{
        content: string;
        score: number;
        title: string;
        metadata: Record<string, unknown>;
      }>;
    }>('/v1/dify/retrieval', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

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
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>('/v1/ontology/concepts', {
      kbId,
    }),

  createConcept: (kbId: string, payload: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/concepts', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  listAssertions: (kbId: string) =>
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>('/v1/ontology/assertions', {
      kbId,
    }),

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

  evaluateApplicability: (
    kbId: string,
    facts: Record<string, unknown>,
    targetConceptUid?: string,
  ) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/applicability/evaluate', {
      method: 'POST',
      kbId,
      body: JSON.stringify({
        facts,
        target_concept_uid: targetConceptUid || undefined,
      }),
    }),

  listOntologyModules: (kbId: string) =>
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>('/v1/ontology/modules', {
      kbId,
    }),

  upsertOntologyModule: (kbId: string, payload: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/modules', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  listOntologyProcesses: (kbId: string) =>
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>('/v1/ontology/processes', {
      kbId,
    }),

  upsertOntologyProcess: (kbId: string, payload: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/processes', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  listExecutableRules: (kbId: string, processCode?: string) => {
    const qs = processCode ? `?process_code=${encodeURIComponent(processCode)}` : '';
    return apiFetch<{ total: number; items: Array<Record<string, unknown>> }>(
      `/v1/ontology/rules${qs}`,
      { kbId },
    );
  },

  verifyOntologyProcess: (
    kbId: string,
    payload: {
      process_code: string;
      proposed_action: string;
      current_stage?: string;
      actor_role?: string;
      facts: Record<string, unknown>;
      kb_ids?: string[];
    },
  ) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/verify', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  bootstrapDocumentOntology: (kbId: string, docUid: string) =>
    apiFetch<Record<string, unknown>>('/v1/ontology/bootstrap', {
      method: 'POST',
      kbId,
      body: JSON.stringify({ doc_uid: docUid }),
    }),

  listOntologyAudits: (kbId: string, disputeStatus?: string) => {
    const qs = disputeStatus ? `?dispute_status=${encodeURIComponent(disputeStatus)}` : '';
    return apiFetch<{ total: number; items: Array<Record<string, unknown>> }>(
      `/v1/ontology/audits${qs}`,
      { kbId },
    );
  },

  disputeOntologyAudit: (
    kbId: string,
    auditId: string,
    payload: {
      reason: string;
      expected_verdict?: string;
      suggested_patch?: Array<Record<string, unknown>>;
    },
  ) =>
    apiFetch<Record<string, unknown>>(
      `/v1/ontology/audits/${encodeURIComponent(auditId)}/dispute`,
      {
        method: 'POST',
        kbId,
        body: JSON.stringify(payload),
      },
    ),

  previewOntologyPatch: (
    kbId: string,
    auditId: string,
    payload: { patch_ops: Array<Record<string, unknown>>; expected_verdict?: string },
  ) =>
    apiFetch<Record<string, unknown>>(
      `/v1/ontology/audits/${encodeURIComponent(auditId)}/patch/preview`,
      {
        method: 'POST',
        kbId,
        body: JSON.stringify(payload),
      },
    ),

  publishOntologyPatch: (
    kbId: string,
    auditId: string,
    payload: {
      patch_ops: Array<Record<string, unknown>>;
      expected_verdict?: string;
      admin_confirmed?: boolean;
    },
  ) =>
    apiFetch<Record<string, unknown>>(
      `/v1/ontology/audits/${encodeURIComponent(auditId)}/patch/publish`,
      {
        method: 'POST',
        kbId,
        body: JSON.stringify(payload),
      },
    ),

  rollbackOntologySnapshot: (kbId: string, snapshotId: string) =>
    apiFetch<Record<string, unknown>>(
      `/v1/ontology/snapshots/${encodeURIComponent(snapshotId)}/rollback`,
      {
        method: 'POST',
        kbId,
      },
    ),

  listGoldenCases: (kbId: string) =>
    apiFetch<{ total: number; items: Array<Record<string, unknown>> }>(
      '/v1/ontology/golden-cases',
      { kbId },
    ),

  getTagPool: (kbId: string) =>
    apiFetch<{
      tenant_id: string;
      kb_id: string;
      tags: Array<{
        id: number;
        dimension: string;
        canonical_name: string;
        aliases: string[];
        doc_freq: number;
        merged_into_id: number | null;
      }>;
      tombstones: Array<{
        id: number;
        target_std_key: string;
        target_max_year: number | null;
        declared_by_doc_uid: string;
        rel_type: string;
        effective_date: string | null;
      }>;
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

  fetchLexiconTaxonomy,
  importLexiconPackage,
  exportLexiconPackage,
  fetchLexiconCandidates,
  reviewLexiconCandidate,

  getQosMetrics: () => apiFetch<Record<string, unknown>>('/v1/admin/qos/metrics'),

  validatePipeline: (definition: Record<string, unknown> | string) =>
    apiFetch<{
      valid: boolean;
      kind: string;
      name: string;
      version: string | number;
      compiled_digest: string;
      node_count: number;
    }>('/v1/admin/releases/validate', { method: 'POST', body: JSON.stringify({ definition }) }),

  previewRelease: (kbId: string, releaseCode: string, definition: Record<string, unknown>) =>
    apiFetch<Record<string, unknown>>('/v1/admin/releases/preview', {
      method: 'POST',
      kbId,
      body: JSON.stringify({ kb_id: kbId, release_code: releaseCode, definition }),
    }),

  publishRelease: (
    kbId: string,
    releaseCode: string,
    definition: Record<string, unknown>,
    summary?: string,
  ) =>
    apiFetch<Record<string, unknown>>(`/v1/admin/kbs/${encodeURIComponent(kbId)}/releases`, {
      method: 'POST',
      kbId,
      body: JSON.stringify({ release_code: releaseCode, definition, summary }),
    }),

  listKbs: () => apiFetch<Array<Record<string, unknown>>>('/v1/admin/kbs'),

  createKb: (payload: {
    name: string;
    kb_id?: string;
    template_name?: string;
    embedding_model?: string;
    ontology_enabled?: boolean;
  }) =>
    apiFetch<Record<string, unknown>>('/v1/admin/kbs', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  getKbDirectories: (kbId: string) =>
    apiFetch<DirectoryNode[]>(`/v1/admin/kbs/${encodeURIComponent(kbId)}/directories`, { kbId }),

  saveKbDirectories: (kbId: string, directories: DirectoryNode[]) =>
    apiFetch<DirectoryNode[]>(`/v1/admin/kbs/${encodeURIComponent(kbId)}/directories`, {
      method: 'PUT',
      kbId,
      body: JSON.stringify({ directories }),
    }),

  listKbReleases: (kbId: string) =>
    apiFetch<{
      tenant_id: string;
      kb_id: string;
      active_release_code: string;
      active_generation: number;
      revision: number;
      previous_release_code: string | null;
      items: Array<Record<string, unknown>>;
    }>(`/v1/admin/kbs/${encodeURIComponent(kbId)}/releases`, { kbId }),

  activateKbRelease: (kbId: string, releaseCode: string) =>
    apiFetch<Record<string, unknown>>(
      `/v1/admin/kbs/${encodeURIComponent(kbId)}/releases/${encodeURIComponent(releaseCode)}/activate`,
      { method: 'POST', kbId },
    ),

  updateTag: (
    kbId: string,
    tagId: number,
    payload: { canonical_name?: string; dimension?: string; aliases?: string[] },
  ) =>
    apiFetch<Record<string, unknown>>(`/v1/admin/tags/${tagId}`, {
      method: 'PATCH',
      kbId,
      body: JSON.stringify(payload),
    }),

  deleteTag: (kbId: string, tagId: number) =>
    apiFetch<{ id: number; deleted: boolean }>(`/v1/admin/tags/${tagId}`, {
      method: 'DELETE',
      kbId,
    }),

  getLineage: (kbId: string) =>
    apiFetch<{
      tenant_id: string;
      kb_id: string;
      version_groups: Array<{ series_key: string; documents: Array<Record<string, unknown>> }>;
      relations: Array<Record<string, unknown>>;
      tombstones: Array<Record<string, unknown>>;
    }>('/v1/admin/lineage', { kbId }),

  createTombstone: (
    kbId: string,
    payload: {
      target_std_key: string;
      declared_by_doc_uid: string;
      rel_type: 'SUPERSEDES' | 'AMENDS';
      effective_date?: string;
      abolish_matching_docs?: boolean;
    },
  ) =>
    apiFetch<Record<string, unknown>>('/v1/admin/tombstones', {
      method: 'POST',
      kbId,
      body: JSON.stringify(payload),
    }),

  deleteTombstone: (kbId: string, tombstoneId: number) =>
    apiFetch<{ id: number; deleted: boolean }>(`/v1/admin/tombstones/${tombstoneId}`, {
      method: 'DELETE',
      kbId,
    }),

  extractOntologyRules: (kbId: string, maxRules = 20) =>
    apiFetch<{
      scanned_chunks: number;
      created_concepts: number;
      created_assertions: number;
      items: Array<Record<string, unknown>>;
    }>('/v1/ontology/extract', {
      method: 'POST',
      kbId,
      body: JSON.stringify({ max_rules: maxRules }),
    }),

  getMonitorOverview: () =>
    apiFetch<{
      engines: Array<{
        key: string;
        name: string;
        status: string;
        badge: string;
        detail: string;
        metric: string;
      }>;
      online_engine_count: number;
      total_engine_count: number;
      qos: Record<string, unknown>;
      activity: Array<Record<string, unknown>>;
      abnormal_documents: Array<Record<string, unknown>>;
    }>('/v1/admin/monitor/overview'),

  updateQosPolicy: (payload: {
    day_bulk_quota?: number;
    night_bulk_quota?: number;
    pause_bulk?: boolean;
  }) =>
    apiFetch<Record<string, unknown>>('/v1/admin/qos/policy', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  listCredentials: () => apiFetch<Array<Record<string, unknown>>>('/v1/admin/credentials'),

  createCredential: (payload: { name: string; scope?: string }) =>
    apiFetch<Record<string, unknown>>('/v1/admin/credentials', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  revokeCredential: (credId: string) =>
    apiFetch<Record<string, unknown>>(`/v1/admin/credentials/${encodeURIComponent(credId)}`, {
      method: 'DELETE',
    }),

  retryIngestRun: (runUid: string, reason = '控制台运维触发失败任务重试') =>
    apiFetch<Record<string, unknown>>(`/v1/admin/runs/${encodeURIComponent(runUid)}/retry`, {
      method: 'POST',
      body: JSON.stringify({ reason }),
    }),

  replayOutboxEvent: (eventId: number, reason = '控制台运维重放死信发件箱事件') =>
    apiFetch<Record<string, unknown>>(
      `/v1/admin/outbox/${encodeURIComponent(String(eventId))}/replay`,
      {
        method: 'POST',
        body: JSON.stringify({ reason }),
      },
    ),
};

export function inferFileExtFromTitleOrMime(title: string, mimeType: string): FileExtKind {
  const lower = title.toLowerCase();
  if (lower.endsWith('.ofd') || mimeType.includes('ofd')) return 'ofd';
  if (
    lower.endsWith('.xlsx') ||
    lower.endsWith('.xls') ||
    lower.endsWith('.csv') ||
    mimeType.includes('sheet') ||
    mimeType.includes('excel')
  )
    return 'xlsx';
  if (lower.endsWith('.docx') || lower.endsWith('.doc') || mimeType.includes('word')) return 'docx';
  if (lower.endsWith('.md') || mimeType.includes('markdown')) return 'md';
  if (lower.endsWith('.txt') || mimeType === 'text/plain') return 'txt';
  return 'pdf';
}

export function mapKbSummary(raw: Record<string, unknown>): KnowledgeBaseSummary {
  const tokens = Number(raw.total_tokens ?? 0);
  const chunks = Number(raw.chunk_count ?? 0);
  const tables = Number(raw.table_count ?? 0);
  return {
    kbId: String(raw.kb_id ?? 'default-kb'),
    name: String(raw.name ?? raw.kb_id ?? '未命名知识库'),
    templateName: String(raw.template_name ?? '制度标准解析模板'),
    embeddingModel: String(raw.embedding_model ?? 'sparse_local_v1'),
    docCount: Number(raw.doc_count ?? 0),
    configVersion: String(raw.config_version ?? '配置 v1'),
    ontologyEnabled: Boolean(raw.ontology_enabled ?? true),
    status: raw.status === 'parsing' ? 'parsing' : 'normal',
    updatedAt: String(raw.updated_at ?? new Date().toISOString()),
    storageLabel: `${chunks} 切片 · ${tables} 表 · ${tokens} 字`,
    indexVersion: `第 ${Number(raw.active_generation ?? 1)} 版`,
    defaultProfile: '混合检索',
    effectivePolicy: '仅查现行，自动拦截旧版，置顶修订单',
  };
}

export function mapDocumentRecord(raw: Record<string, unknown>): DocumentRecord {
  const title = String(raw.title ?? raw.doc_uid ?? '未命名文档');
  const mimeType = String(raw.mime_type ?? 'application/pdf');
  const activeVersion =
    typeof raw.active_version === 'number' ? raw.active_version : Number(raw.active_version ?? 0);
  const latestVersion =
    typeof raw.latest_version === 'number'
      ? raw.latest_version
      : Number(raw.latest_version ?? (activeVersion || 1));
  const ver = activeVersion > 0 ? activeVersion : Math.max(1, latestVersion);
  const activeBuildUid = raw.active_build_uid ? String(raw.active_build_uid) : null;
  const rawLatestRun =
    raw.latest_run && typeof raw.latest_run === 'object'
      ? (raw.latest_run as Record<string, unknown>)
      : null;
  const latestRun = rawLatestRun
    ? {
        runUid: String(rawLatestRun.run_uid ?? raw.run_uid ?? ''),
        docVersion: Number(rawLatestRun.doc_version ?? latestVersion),
        generation:
          typeof rawLatestRun.generation === 'number' ? rawLatestRun.generation : undefined,
        buildUid: rawLatestRun.build_uid ? String(rawLatestRun.build_uid) : null,
        runStatus: String(rawLatestRun.run_status ?? raw.run_status ?? ''),
        currentStage: String(rawLatestRun.current_stage ?? raw.current_stage ?? ''),
        outcome: rawLatestRun.outcome ? String(rawLatestRun.outcome) : null,
        progressPct:
          typeof rawLatestRun.progress_pct === 'number' ? rawLatestRun.progress_pct : undefined,
        errorCode: rawLatestRun.error_code ? String(rawLatestRun.error_code) : null,
        errorDetail: rawLatestRun.error_detail ? String(rawLatestRun.error_detail) : null,
        retryable: Boolean(rawLatestRun.retryable),
        warningsCount:
          typeof rawLatestRun.warnings_count === 'number' ? rawLatestRun.warnings_count : 0,
      }
    : null;
  const visible =
    typeof raw.visible === 'boolean'
      ? raw.visible
      : activeVersion > 0 && String(raw.lifecycle_status ?? '') === 'ACTIVE';
  return {
    docUid: String(raw.doc_uid ?? ''),
    kbId: String(raw.kb_id ?? 'default-kb'),
    directoryId: String(raw.directory_id ?? ''),
    title,
    stdCode: String(raw.std_series_key || `DOC-v${ver}`),
    fileExt: inferFileExtFromTitleOrMime(title, mimeType),
    pageCount: Math.max(1, Number(raw.page_count ?? 1)),
    version: activeVersion > 0 ? `v${activeVersion}` : `v${latestVersion}`,
    activeVersion,
    activeBuildUid,
    latestVersion,
    visible,
    latestRun,
    lifecycleStatus: String(raw.lifecycle_status ?? 'ACTIVE') as DocumentRecord['lifecycleStatus'],
    ingestStatus: String(raw.ingest_status ?? 'COMPLETED') as DocumentRecord['ingestStatus'],
    ingestProgress:
      typeof raw.ingest_progress === 'number' ? raw.ingest_progress : latestRun?.progressPct,
    runStatus: raw.run_status ? String(raw.run_status) : latestRun?.runStatus,
    currentStage: raw.current_stage ? String(raw.current_stage) : latestRun?.currentStage,
    errorCode: raw.error_code ? String(raw.error_code) : (latestRun?.errorCode ?? undefined),
    errorDetail: raw.error_detail
      ? String(raw.error_detail)
      : (latestRun?.errorDetail ?? undefined),
    warningsCount:
      typeof raw.warnings_count === 'number' ? raw.warnings_count : (latestRun?.warningsCount ?? 0),
    retryable: Boolean(raw.retryable ?? latestRun?.retryable),
    amendmentNote: raw.amendment_note ? String(raw.amendment_note) : undefined,
    chunkCount: Number(raw.chunk_count ?? 0),
    tableCount: Number(raw.table_count ?? 0),
    updatedAt: String(raw.updated_at ?? new Date().toISOString()),
    tags: Array.isArray(raw.tags) ? raw.tags.map(String) : [],
    runUid: raw.run_uid ? String(raw.run_uid) : latestRun?.runUid,
    mimeType,
    docpackObjectKey: raw.docpack_object_key ? String(raw.docpack_object_key) : undefined,
    totalTokens: Number(raw.total_tokens ?? 0),
  };
}

export function mapReleaseHistoryRow(raw: Record<string, unknown>): ReleaseHistoryRow {
  const st = String(raw.status ?? 'rollbackable');
  return {
    releaseCode: String(raw.release_code ?? 'default@1'),
    indexVersion: String(raw.index_version ?? '第 1 版'),
    summary: String(raw.summary ?? '配置变更'),
    status: st === 'active' ? 'active' : st === 'archived' ? 'archived' : 'rollbackable',
    publishedAt: String(raw.published_at ?? ''),
  };
}

export function mapCredentialRow(raw: Record<string, unknown>): ApiCredentialRow {
  return {
    id: String(raw.id ?? ''),
    name: String(raw.name ?? '接入凭证'),
    prefix: String(raw.prefix ?? 'lk-rag-...'),
    scope: String(raw.scope ?? 'retrieve_only') as ApiCredentialRow['scope'],
    scopeLabel: String(raw.scope_label ?? '仅限检索'),
    createdAt: String(raw.created_at ?? ''),
    revoked: Boolean(raw.revoked),
  };
}

const VALID_LAYERS = new Set<keyof ContentLayerFlags>([
  'BODY',
  'FURNITURE',
  'BACKGROUND',
  'INVISIBLE',
  'NOTES',
]);

function normalizeLayer(raw: unknown): keyof ContentLayerFlags {
  const upper = String(raw ?? 'BODY').toUpperCase() as keyof ContentLayerFlags;
  return VALID_LAYERS.has(upper) ? upper : 'BODY';
}

const MARKDOWN_TABLE_SEP_RE = /^\s*\|?(?:\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$/;

function splitMarkdownTableRow(line: string): string[] {
  let trimmed = line.trim();
  if (trimmed.startsWith('|')) trimmed = trimmed.slice(1);
  if (trimmed.endsWith('|') && !trimmed.endsWith('\\|')) trimmed = trimmed.slice(0, -1);
  const cells: string[] = [];
  let current = '';
  for (let i = 0; i < trimmed.length; i += 1) {
    const ch = trimmed[i];
    if (ch === '\\' && i + 1 < trimmed.length && trimmed[i + 1] === '|') {
      current += '|';
      i += 1;
    } else if (ch === '|') {
      cells.push(current.trim());
      current = '';
    } else {
      current += ch;
    }
  }
  cells.push(current.trim());
  return cells;
}

export interface ParsedMarkdownTableChunk {
  prefixText: string;
  suffixText: string;
  headers: string[];
  rows: string[][];
}

/**
 * 从切片正文中解析首个标准 Markdown 管道表格块（表头 + 分隔行 + 数据行），用于控制台结构化表格渲染。
 */
export function parseMarkdownTableChunk(displayText: string): ParsedMarkdownTableChunk | null {
  const lines = displayText.replace(/\r\n?/g, '\n').split('\n');
  for (let i = 0; i < lines.length - 1; i += 1) {
    const headerLine = lines[i].trim();
    const sepLine = lines[i + 1].trim();
    if (!headerLine.includes('|') || !MARKDOWN_TABLE_SEP_RE.test(sepLine)) {
      continue;
    }
    const headers = splitMarkdownTableRow(headerLine);
    if (headers.length < 2) {
      continue;
    }
    const rows: string[][] = [];
    let endIdx = i + 2;
    while (endIdx < lines.length) {
      const rowLine = lines[endIdx].trim();
      if (!rowLine || !rowLine.includes('|')) {
        break;
      }
      if (!MARKDOWN_TABLE_SEP_RE.test(rowLine)) {
        const parsed = splitMarkdownTableRow(rowLine);
        const normalized = Array.from({ length: headers.length }, (_, col) => parsed[col] ?? '');
        rows.push(normalized);
      }
      endIdx += 1;
    }
    const prefixText = lines.slice(0, i).join('\n').trim();
    const suffixText = lines.slice(endIdx).join('\n').trim();
    return { prefixText, suffixText, headers, rows };
  }
  return null;
}

export function mapChunkRecords(records: Array<Record<string, unknown>>): DocumentChunkView[] {
  return records.map((item, idx) => {
    const fallbackLayer = normalizeLayer(item.layer);
    const rawBoxes = Array.isArray(item.prov_boxes) ? item.prov_boxes : [];
    const provBoxes = rawBoxes
      .filter((b): b is Record<string, unknown> => Boolean(b && typeof b === 'object'))
      .map((b) => {
        const hasRawBbox = Array.isArray(b.bbox) && b.bbox.length === 4;
        const coords: [number, number, number, number] = hasRawBbox
          ? [
              Number((b.bbox as unknown[])[0]),
              Number((b.bbox as unknown[])[1]),
              Number((b.bbox as unknown[])[2]),
              Number((b.bbox as unknown[])[3]),
            ]
          : [60, 120 + (idx % 5) * 110, 940, 210 + (idx % 5) * 110];
        const isDefaultFullPage =
          hasRawBbox &&
          coords[0] === 0 &&
          coords[1] === 0 &&
          coords[2] === 1000 &&
          coords[3] === 1000;
        const rawTargets = Array.isArray(b.targets)
          ? b.targets.map(String).filter(Boolean)
          : undefined;
        const targets = rawTargets && rawTargets.length > 0 ? rawTargets : undefined;
        const rawRange = b.sheet_range;
        let sheetRange:
          | {
              sheetId: number;
              startRow: number;
              startCol: number;
              endRow: number;
              endCol: number;
            }
          | undefined;
        if (rawRange && typeof rawRange === 'object' && !Array.isArray(rawRange)) {
          const r = rawRange as Record<string, unknown>;
          const sheetId = Number(r.sheet_id);
          const startRow = Number(r.start_row);
          const startCol = Number(r.start_col);
          const endRow = Number(r.end_row);
          const endCol = Number(r.end_col);
          if (
            Number.isSafeInteger(sheetId) &&
            sheetId >= 0 &&
            Number.isSafeInteger(startRow) &&
            startRow >= 0 &&
            Number.isSafeInteger(startCol) &&
            startCol >= 0 &&
            Number.isSafeInteger(endRow) &&
            endRow >= startRow &&
            Number.isSafeInteger(endCol) &&
            endCol >= startCol
          ) {
            sheetRange = { sheetId, startRow, startCol, endRow, endCol };
          }
        }
        return {
          bbox: coords,
          hasRealBbox: hasRawBbox && !isDefaultFullPage,
          pageNo: Number(b.page_no ?? item.page_start ?? 1),
          layer: b.layer ? normalizeLayer(b.layer) : fallbackLayer,
          precision:
            (b.precision as 'PrecExactElement' | 'PrecRegionBand' | 'PrecPageAnchor') ??
            'PrecPageAnchor',
          label: String(b.label ?? `切块 ${idx + 1}`),
          chunkUid: String(item.chunk_uid ?? `chk-${idx}`),
          ...(targets ? { targets } : {}),
          ...(sheetRange ? { sheetRange } : {}),
        };
      });
    const headingPath = String(item.heading_path ?? '正文');
    const chunkText = String(item.chunk_text ?? '');
    const docTitle = item.doc_title ? String(item.doc_title) : undefined;
    const displayBody = formatChunkDisplayText(chunkText, headingPath, docTitle);
    const parsedTable = parseMarkdownTableChunk(displayBody);
    const pageStart = Number(item.page_start ?? 1);
    const tableTitleFromPrefix = parsedTable?.prefixText
      .split('\n')
      .find((line) => line.startsWith('表格标题:'))
      ?.replace(/^表格标题:\s*/, '')
      .trim();
    const sourcePages = Array.from(
      new Set(provBoxes.length > 0 ? provBoxes.map((b) => `P.${b.pageNo}`) : [`P.${pageStart}`]),
    );
    return {
      chunkUid: String(item.chunk_uid ?? `chk-${idx}`),
      chunkIndex: Number(item.chunk_index ?? idx),
      nodeId: String(item.node_id ?? `n-${idx}`),
      parentNodeId: item.parent_node_id ? String(item.parent_node_id) : undefined,
      headingPath,
      chunkText,
      pageStart,
      tokenCount: Number(item.token_count ?? 0),
      tagFacets: Array.isArray(item.tag_facets) ? item.tag_facets.map(String) : [],
      layer: fallbackLayer,
      provBoxes,
      kind: parsedTable ? 'table' : 'clause',
      ...(parsedTable
        ? {
            tableSummary: {
              tableTitle:
                tableTitleFromPrefix ||
                formatRelativeHeadingPath(headingPath, docTitle) ||
                '结构化表格',
              headers: parsedTable.headers,
              rows: parsedTable.rows,
              sourcePages,
            },
          }
        : {}),
    };
  });
}

const OUTLINE_TOC_HEADER_RE =
  /^(?:(?:图\s*表|插\s*图|附\s*表)\s*)?(?:目\s*[录次]|contents|table\s+of\s+contents)$/i;
const OUTLINE_TOC_LINE_RE =
  /(?:\.{3,}|…{2,}|·{3,})\s*(?:第?\s*\d{1,4}\s*页?|[IVXLCDMivxlcdm]{1,6})\s*$/;
const OUTLINE_SENTENCE_END_RE = /[。；！？…;!?：:]\s*$/;
const OUTLINE_KV_COLON_RE = /^[\u4e00-\u9fffA-Za-z0-9（）()/－_\s-]{2,14}[：:]\s*\S/;
const OUTLINE_STRUCTURAL_COLON_RE =
  /^(?:第\s*[一二三四五六七八九十百千\d]+\s*[篇编章节条]|附\s*[录件表图]\s*[A-Za-z\d一二三四五六七八九十]*)/;
const OUTLINE_MATH_FRAG_RE = /^\d+(?:\.\d+)?\s*[×xX*+=<>≤≥]$/;
const OUTLINE_BARE_MULTI_DOT_RE = /^[1-9]\d?(?:\.\d{1,3}){2,7}$/;
const OUTLINE_MULTI_DOT_HEADING_RE = /^(?<num>[1-9]\d?(?:\.\d{1,3}){2,7})\s+(?<rest>\S.*)$/;
const OUTLINE_NORM_CLAUSE_RE =
  /^[1-9]\d?(?:\.\d+)+\s*(?:本文件|本规程|本标准|本规范|本办法|本制度|本细则|本方案|凡在|凡属|所有|严禁|禁止|不得)/;
const OUTLINE_PART_RE = /^第\s*[一二三四五六七八九十百千\d]+\s*(?:部分|[篇编])/;
const OUTLINE_CHAPTER_RE = /^第\s*(?<num>[一二三四五六七八九十百千\d]+)\s*章/;
const OUTLINE_APPENDIX_RE =
  /^(?:附\s*[录件]\s*[A-Za-z\d一二三四五六七八九十]+|前\s*言|引\s*言|编\s*制\s*说\s*明|参\s*考\s*文\s*献|索\s*引|致\s*谢)/;
const OUTLINE_SECTION_RE = /^第\s*[一二三四五六七八九十百千\d]+\s*节/;
const OUTLINE_CN_ENUM1_RE = /^[一二三四五六七八九十百]+、/;
const OUTLINE_CN_ENUM2_RE = /^[（(][一二三四五六七八九十百]+[)）]/;
const OUTLINE_CLAUSE_RE = /^第\s*[\d.一二三四五六七八九十百千]+\s*条/;
const OUTLINE_DOTTED_RE =
  /^(?<num>[1-9]\d?(?:\.\d{1,3}){0,7})(?:\s+|(?=[A-Za-z\u4e00-\u9fff《（(“]))(?<rest>\S.*)$/;
const OUTLINE_UNIT_AFTER_NUM_RE =
  /^(?:kV|V|kA|A|MW|kW|W|Hz|mm|cm|m|km|㎡|kg|g|t|MPa|kPa|kN|TB|GB|MB|KB|ms|%|℃|年|月|日|时|分|秒|人|台|套|处|项|个|条|页|张|次|级|号|层|跨|米|吨)\b/i;
const OUTLINE_SUB_ENUM_RE = /^(?:[（(]\d{1,3}[)）]|\d{1,3}[）)]|[①-⑳])/;
const OUTLINE_CN_DIGIT_MAP: Record<string, number> = {
  一: 1,
  二: 2,
  三: 3,
  四: 4,
  五: 5,
  六: 6,
  七: 7,
  八: 8,
  九: 9,
  十: 10,
};

function parseChineseOrArabicChapterNum(raw: string): string | null {
  const s = raw.trim();
  if (/^\d+$/.test(s)) return String(Number(s));
  if (s in OUTLINE_CN_DIGIT_MAP) return String(OUTLINE_CN_DIGIT_MAP[s]);
  if (s.startsWith('十') && s.length === 2 && s[1] in OUTLINE_CN_DIGIT_MAP) {
    return String(10 + OUTLINE_CN_DIGIT_MAP[s[1]]);
  }
  return null;
}

function isPseudoOutlineTitle(title: string): boolean {
  const s = title.replace(/\s+/g, ' ').trim();
  if (!s) return true;
  if (OUTLINE_TOC_HEADER_RE.test(s) || OUTLINE_TOC_LINE_RE.test(s)) return true;
  if (OUTLINE_SENTENCE_END_RE.test(s)) return true;
  if (OUTLINE_MATH_FRAG_RE.test(s)) return true;
  if (OUTLINE_KV_COLON_RE.test(s) && !OUTLINE_STRUCTURAL_COLON_RE.test(s)) return true;
  if (OUTLINE_NORM_CLAUSE_RE.test(s)) return true;
  const cjkLen = (s.match(/[\u4e00-\u9fff]/g) ?? []).length;
  const commaCount = (s.match(/[，,]/g) ?? []).length;
  if (cjkLen > 40 || s.length > 90) return true;
  if (commaCount >= 2 || (commaCount >= 1 && cjkLen > 20)) return true;
  return false;
}

interface FlatRawDomNode {
  nodeId: string;
  kind: string;
  title: string;
  text: string;
  level: number;
  pageNo: number;
  pageRange?: string;
  tokenCount: number;
  keyItems?: string[];
}

function flattenBodyDomNodes(
  rawNodes: Array<Record<string, unknown>>,
  out: FlatRawDomNode[] = [],
): FlatRawDomNode[] {
  for (let i = 0; i < rawNodes.length; i += 1) {
    const node = rawNodes[i];
    const layer = String(node.layer ?? 'BODY').toUpperCase();
    const kind = String(node.kind ?? 'paragraph').toLowerCase();
    if (
      layer === 'BODY' &&
      kind !== 'toc' &&
      kind !== 'table' &&
      kind !== 'figure' &&
      kind !== 'image' &&
      kind !== 'furniture'
    ) {
      const pageNo = Math.max(1, Number(node.page_no ?? 1));
      const text = String(node.text ?? '');
      const title = String(node.title ?? '')
        .replace(/\s+/g, ' ')
        .trim();
      const approxTokens =
        Number(node.token_count ?? 0) || Math.max(1, Math.round((text.length || title.length) / 2));
      out.push({
        nodeId: String(node.node_id ?? node.nodeId ?? `node-${out.length}`),
        kind,
        title,
        text: text.trim(),
        level: Math.max(1, Number(node.level ?? 1)),
        pageNo,
        pageRange: node.pageRange ? String(node.pageRange) : undefined,
        tokenCount: approxTokens,
        keyItems: Array.isArray(node.key_items) ? node.key_items.map(String) : undefined,
      });
    }
    const children = Array.isArray(node.children)
      ? (node.children as Array<Record<string, unknown>>)
      : [];
    if (children.length > 0) {
      flattenBodyDomNodes(children, out);
    }
  }
  return out;
}

interface HeadingSignature {
  rank: number;
  chapterNum?: string | null;
  dottedSegments?: string[];
  rawLevel: number;
  isUnnumbered: boolean;
}

function classifyHeadingSignature(
  title: string,
  rawLevel: number,
  hasChapterAncestor: boolean,
): HeadingSignature {
  const s = title.replace(/\s+/g, ' ').trim();
  if (OUTLINE_PART_RE.test(s)) return { rank: 10, rawLevel, isUnnumbered: false };
  const chapMatch = OUTLINE_CHAPTER_RE.exec(s);
  if (chapMatch) {
    return {
      rank: 20,
      chapterNum: parseChineseOrArabicChapterNum(chapMatch.groups?.num ?? ''),
      rawLevel,
      isUnnumbered: false,
    };
  }
  if (OUTLINE_APPENDIX_RE.test(s)) return { rank: 20, rawLevel, isUnnumbered: false };
  if (OUTLINE_SECTION_RE.test(s)) return { rank: 30, rawLevel, isUnnumbered: false };
  if (OUTLINE_CN_ENUM1_RE.test(s)) return { rank: 40, rawLevel, isUnnumbered: false };
  if (OUTLINE_CN_ENUM2_RE.test(s)) return { rank: 50, rawLevel, isUnnumbered: false };
  if (OUTLINE_CLAUSE_RE.test(s)) return { rank: 75, rawLevel, isUnnumbered: false };

  const dottedMatch = OUTLINE_DOTTED_RE.exec(s);
  if (dottedMatch?.groups?.num) {
    const rest = dottedMatch.groups.rest ?? '';
    const segments = dottedMatch.groups.num.split('.');
    if (segments.length > 1 || !OUTLINE_UNIT_AFTER_NUM_RE.test(rest)) {
      const rank =
        segments.length === 1 ? (hasChapterAncestor ? 60 : 20) : 50 + segments.length * 10;
      return { rank, dottedSegments: segments, rawLevel, isUnnumbered: false };
    }
  }

  if (OUTLINE_SUB_ENUM_RE.test(s)) return { rank: 145, rawLevel, isUnnumbered: false };
  return { rank: 20 + Math.max(0, Math.min(8, rawLevel) - 1) * 15, rawLevel, isUnnumbered: true };
}

function isDottedPrefix(parentSegs: string[], childSegs: string[]): boolean {
  if (parentSegs.length >= childSegs.length) return false;
  for (let i = 0; i < parentSegs.length; i += 1) {
    if (parentSegs[i] !== childSegs[i]) return false;
  }
  return true;
}

/**
 * 将后端 DOMNode.to_tree_dict 树提炼为干净的多级目录大纲（支持 1~8+ 层标题嵌套）：
 * - 彻底过滤无标题正文 paragraph / table / figure / toc 节点与伪标题
 * - 兼容修复断行单字尾段（如 `1.1 工程基本情` + `况`）与独立多级编号行（如 `1.2.1.1` + 标题行）
 * - 基于编号前缀与结构层级栈准确还原 3~8 层父子嵌套关系
 */
export function mapDomOutlineNodes(rawNodes: Array<Record<string, unknown>>): DomOutlineNode[] {
  const flat = flattenBodyDomNodes(rawNodes);
  if (flat.length === 0) return [];

  // 1. 提取合法标题流，同时修复被拆断的单字尾段与独立多级数字编号（如 1.2.1.1 + 标题行）
  const headings: FlatRawDomNode[] = [];
  for (let i = 0; i < flat.length; i += 1) {
    const curr = flat[i];
    const next = i + 1 < flat.length ? flat[i + 1] : null;

    // 1a) 已有标题（含 heading 节点与显式带 title 的节点）
    if (curr.title.length > 0) {
      let resolvedTitle = curr.title;
      // 修复单汉字尾段断行（如 "1.1 工程基本情" + 紧随段落 "况"）
      if (
        next &&
        !next.title &&
        next.kind === 'paragraph' &&
        next.pageNo === curr.pageNo &&
        /^[\u4e00-\u9fff]$/.test(next.text) &&
        !['无', '略', '空', '是', '否'].includes(next.text)
      ) {
        resolvedTitle = `${resolvedTitle}${next.text}`;
        i += 1;
      }
      if (!isPseudoOutlineTitle(resolvedTitle)) {
        headings.push({ ...curr, title: resolvedTitle });
      }
      continue;
    }

    // 1b) 独立多级编号段落（>= 2 个点，如 "1.2.1.1"）+ 紧随短标题段落
    if (
      curr.kind === 'paragraph' &&
      OUTLINE_BARE_MULTI_DOT_RE.test(curr.text) &&
      next &&
      !next.title &&
      next.kind === 'paragraph' &&
      next.pageNo === curr.pageNo &&
      !next.text.includes('\n') &&
      next.text.length >= 1 &&
      next.text.length <= 36 &&
      !OUTLINE_BARE_MULTI_DOT_RE.test(next.text)
    ) {
      const mergedTitle = `${curr.text} ${next.text}`.replace(/\s+/g, ' ').trim();
      if (!isPseudoOutlineTitle(mergedTitle)) {
        headings.push({
          ...curr,
          kind: 'heading',
          title: mergedTitle,
          level: Math.min(8, curr.text.split('.').length),
        });
        i += 1;
        continue;
      }
    }

    // 1c) 单行多级编号段落（如 "1.2.1.1 集中线荷载大于 20kN/m 的梁"）
    if (
      curr.kind === 'paragraph' &&
      !curr.text.includes('\n') &&
      curr.text.length <= 42 &&
      OUTLINE_MULTI_DOT_HEADING_RE.test(curr.text)
    ) {
      const clean = curr.text.replace(/\s+/g, ' ').trim();
      if (!isPseudoOutlineTitle(clean)) {
        const dots = OUTLINE_MULTI_DOT_HEADING_RE.exec(clean)?.groups?.num.split('.').length ?? 3;
        headings.push({
          ...curr,
          kind: 'heading',
          title: clean,
          level: Math.min(8, dots),
        });
      }
    }
  }

  if (headings.length === 0) return [];

  // 2. 基于编号前缀与结构层级栈构建 1~8+ 层嵌套树
  const roots: DomOutlineNode[] = [];
  const stack: Array<{ node: DomOutlineNode; sig: HeadingSignature }> = [];

  for (const h of headings) {
    const hasChapterAncestor = stack.some((item) => item.sig.chapterNum !== undefined);
    const sig = classifyHeadingSignature(h.title, h.level, hasChapterAncestor);

    let parentEntry: { node: DomOutlineNode; sig: HeadingSignature } | null = null;

    if (sig.dottedSegments && sig.dottedSegments.length >= 2) {
      // 优先匹配最近的数字前缀祖先（例如 1.2.1.1 -> 1.2.1，1.2.1 -> 1.2，1.2 -> 1）
      for (let sIdx = stack.length - 1; sIdx >= 0; sIdx -= 1) {
        const candidate = stack[sIdx];
        if (
          candidate.sig.dottedSegments &&
          isDottedPrefix(candidate.sig.dottedSegments, sig.dottedSegments)
        ) {
          stack.length = sIdx + 1;
          parentEntry = candidate;
          break;
        }
        if (
          sig.dottedSegments.length === 2 &&
          candidate.sig.chapterNum &&
          candidate.sig.chapterNum === sig.dottedSegments[0]
        ) {
          stack.length = sIdx + 1;
          parentEntry = candidate;
          break;
        }
      }
    }

    if (!parentEntry) {
      while (stack.length > 0) {
        const top = stack[stack.length - 1];
        if (sig.isUnnumbered && !top.sig.isUnnumbered) {
          if (sig.rawLevel > top.node.level) break;
        } else if (top.sig.rank < sig.rank) {
          break;
        }
        stack.pop();
      }
      parentEntry = stack.length > 0 ? stack[stack.length - 1] : null;
    }

    const depth = stack.length + 1;
    const outlineNode: DomOutlineNode = {
      nodeId: h.nodeId,
      title: h.title,
      level: depth,
      pageRange: h.pageRange ?? `第 ${h.pageNo} 页`,
      tokenCount: h.tokenCount,
      keyItems: h.keyItems,
    };

    if (parentEntry) {
      if (!parentEntry.node.children) parentEntry.node.children = [];
      parentEntry.node.children.push(outlineNode);
    } else {
      roots.push(outlineNode);
    }

    stack.push({ node: outlineNode, sig });
  }

  return roots;
}

export function mapTableMeta(rows: Array<Record<string, unknown>>): StructuredTableMeta[] {
  return rows.map((r) => ({
    tableUid: String(r.table_uid ?? ''),
    docUid: String(r.doc_uid ?? ''),
    docTitle: String(r.doc_title ?? ''),
    tableTitle: String(r.table_title ?? r.table_uid ?? '未命名表格'),
    columns: Array.isArray(r.columns) ? r.columns.map(String) : [],
    rowCount: Number(r.row_count ?? 0),
    kvContext:
      r.kv_context && typeof r.kv_context === 'object'
        ? (r.kv_context as Record<string, string>)
        : undefined,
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
  'recall.bm25': '稀疏关键词召回',
  'recall.dense': '语义向量召回',
  'recall.anchor': '精确文号召回',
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

const DOC_FILENAME_EXT_RE =
  /\.(?:pdf|ofd|docx?|xlsx?|xlsm|csv|tsv|pptx?|md|markdown|txt|html?|rtf|wps|odt|ods|odp)$/i;

function normalizeTitleForCompare(raw: string): string {
  return raw.replace(DOC_FILENAME_EXT_RE, '').replace(/\s+/g, '').trim().toLowerCase();
}

function isDocTitleSegment(segment: string, docTitle?: string): boolean {
  const trimmed = segment.trim();
  if (!trimmed) return false;
  if (DOC_FILENAME_EXT_RE.test(trimmed)) return true;
  if (!docTitle) return false;
  const normDoc = normalizeTitleForCompare(docTitle);
  if (!normDoc) return false;
  const normSeg = normalizeTitleForCompare(trimmed);
  if (normSeg === normDoc) return true;
  if (trimmed.endsWith('…')) {
    const prefix = normalizeTitleForCompare(trimmed.slice(0, -1));
    if (prefix.length >= 4 && normDoc.startsWith(prefix)) return true;
  }
  return false;
}

/**
 * 剥离 `headingPath` 首位重复的文档文件名，仅保留章节相对路径（前言/封面无章节时返回空串）。
 */
export function formatRelativeHeadingPath(headingPath: string, docTitle?: string): string {
  const parts = headingPath
    .split(/\s*>\s*/)
    .map((s) => s.trim())
    .filter(Boolean);
  if (parts.length === 0) return '';
  if (isDocTitleSegment(parts[0], docTitle)) {
    parts.shift();
  }
  while (parts.length > 0 && parts[0] === '…') {
    parts.shift();
  }
  return parts.join(' > ');
}

/**
 * 剥离后端 chunker 注入在 `chunkText` 首行的文档名或面包屑前缀，避免卡片正文与头部重复展示文件名。
 */
export function formatChunkDisplayText(
  chunkText: string,
  headingPath?: string,
  docTitle?: string,
): string {
  const body = chunkText.replace(/\r\n?/g, '\n').trim();
  if (!body) return '';

  const trimmedHeading = (headingPath ?? '').trim();
  if (trimmedHeading && body.startsWith(trimmedHeading)) {
    const rest = body.slice(trimmedHeading.length).replace(/^\n+/, '').trim();
    if (rest.length > 0) return rest;
  }

  const lines = body.split('\n');
  if (lines.length > 1) {
    const firstLine = lines[0].trim();
    const rest = lines.slice(1).join('\n').trim();
    if (rest.length > 0 && (firstLine.includes(' > ') || isDocTitleSegment(firstLine, docTitle))) {
      return rest;
    }
  }

  return body;
}

const RAW_NUMERIC_SPEC_RE =
  /^\d+(?:\.\d+)?\s*(?:mm|cm|m|km|mg|g|kg|t|ms|s|Hz|kHz|MHz|GHz|KB|MB|GB|TB|kN|MPa|kPa|%)(?:\/[a-zA-Z0-9²³]+)?$/i;

const GENERIC_FILLER_FACET_VALUES = new Set([
  '通用业务',
  '通用受众',
  '通用阶段',
  '通用知识',
  '内部受控',
]);

const DISPLAY_DIMENSION_ORDER: Record<string, number> = {
  doc_type: 1,
  org_domain: 2,
  topic_domain: 3,
  lifecycle_phase: 4,
  audience: 5,
};

/**
 * 判断分面标签是否为应从 UI 隐藏的机器噪声（如全书正则抓取的海量 mm/cm 尺寸数值或通用兜底占位词）。
 */
export function isNoisyAutoFacet(rawFacet: string): boolean {
  const trimmed = rawFacet.trim();
  if (!trimmed) return true;
  const colonIdx = trimmed.indexOf(':');
  const dim = colonIdx > 0 ? trimmed.slice(0, colonIdx).trim().toLowerCase() : '';
  const val = (colonIdx > 0 ? trimmed.slice(colonIdx + 1) : trimmed).trim();
  if (!val) return true;
  if (GENERIC_FILLER_FACET_VALUES.has(val)) return true;
  if (dim === 'spec_param' && RAW_NUMERIC_SPEC_RE.test(val)) return true;
  if (!dim && RAW_NUMERIC_SPEC_RE.test(val)) return true;
  return false;
}

/**
 * 将后端原始 `dimension:value` 标签收敛为简洁自然的中文展示标签：
 * - 过滤海量物理尺寸数值噪声与通用兜底占位词
 * - 每个标准语义维度最多保留 1 个主标签，剥离英文内部前缀并去重限流
 */
export function formatChunkDisplayTags(rawFacets: string[], maxTags = 4): string[] {
  if (!Array.isArray(rawFacets) || rawFacets.length === 0 || maxTags <= 0) return [];

  const pickedByDim = new Map<string, string>();
  const customLabels: string[] = [];

  for (const raw of rawFacets) {
    if (isNoisyAutoFacet(raw)) continue;
    const trimmed = raw.trim();
    const colonIdx = trimmed.indexOf(':');
    const dim = colonIdx > 0 ? trimmed.slice(0, colonIdx).trim().toLowerCase() : '';
    const label = formatFacetLabel(trimmed).trim();
    if (!label) continue;

    if (dim && dim in DISPLAY_DIMENSION_ORDER) {
      if (!pickedByDim.has(dim)) {
        pickedByDim.set(dim, label);
      }
    } else if (!customLabels.includes(label)) {
      customLabels.push(label);
    }
  }

  const orderedDimLabels = Array.from(pickedByDim.entries())
    .sort(([a], [b]) => (DISPLAY_DIMENSION_ORDER[a] ?? 99) - (DISPLAY_DIMENSION_ORDER[b] ?? 99))
    .map(([, label]) => label);

  const deduped: string[] = [];
  for (const label of [...orderedDimLabels, ...customLabels]) {
    if (!deduped.includes(label)) {
      deduped.push(label);
    }
    if (deduped.length >= maxTags) break;
  }
  return deduped;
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
