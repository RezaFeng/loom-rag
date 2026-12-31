export type NavSection = 'home' | 'kb' | 'retrieval' | 'ontology' | 'integrations' | 'monitor';

export type FileExtKind = 'pdf' | 'ofd' | 'xlsx' | 'docx' | 'md' | 'txt';

export type DocLifecycleState =
  'DRAFT' | 'ACTIVE' | 'PENDING_EFFECTIVE' | 'ABOLISHED' | 'SUPERSEDED_CASCADE' | 'DELETED';
export type DocIngestState =
  'QUEUED' | 'PROCESSING' | 'COMPLETED' | 'COMPLETED_WITH_DEGRADATION' | 'FAILED' | 'POISONED';

export interface KnowledgeBaseSummary {
  kbId: string;
  name: string;
  templateName: string;
  embeddingModel: string;
  docCount: number;
  configVersion: string;
  ontologyEnabled: boolean;
  status: 'normal' | 'parsing';
  updatedAt: string;
  storageLabel: string;
  indexVersion: string;
  defaultProfile: string;
  effectivePolicy: string;
}

export interface DirectoryNode {
  id: string;
  kbId: string;
  parentId: string | null;
  name: string;
  defaultTags: string[];
  children?: DirectoryNode[];
}

export interface LatestRunSummary {
  runUid: string;
  docVersion: number;
  generation?: number;
  buildUid?: string | null;
  runStatus: string;
  currentStage: string;
  outcome?: string | null;
  progressPct?: number;
  errorCode?: string | null;
  errorDetail?: string | null;
  retryable?: boolean;
  warningsCount?: number;
}

export interface DocumentRecord {
  docUid: string;
  kbId: string;
  directoryId: string;
  title: string;
  stdCode: string;
  fileExt: FileExtKind;
  pageCount: number;
  version: string;
  activeVersion?: number;
  activeBuildUid?: string | null;
  latestVersion?: number;
  visible?: boolean;
  latestRun?: LatestRunSummary | null;
  lifecycleStatus: DocLifecycleState;
  ingestStatus: DocIngestState;
  ingestProgress?: number;
  runStatus?: string;
  currentStage?: string;
  errorCode?: string;
  errorDetail?: string;
  warningsCount?: number;
  retryable?: boolean;
  amendmentNote?: string;
  chunkCount: number;
  tableCount: number;
  updatedAt: string;
  tags: string[];
  runUid?: string;
  mimeType: string;
  docpackObjectKey?: string;
  totalTokens?: number;
}

export interface UploadCapabilities {
  max_upload_bytes: number;
  max_concurrent_uploads: number;
  multipart_overhead_bytes: number;
  max_request_body_bytes: number;
  max_inline_json_bytes: number;
  temp_disk_budget_bytes: number;
  default_wait_timeout_ms: number;
  max_wait_timeout_ms: number;
  min_bandwidth_bps: number;
  vision_available: boolean;
  supported_formats: string[];
  allow_replace: boolean;
}

export interface TrackedActiveRun {
  kbId: string;
  docUid: string;
  runUid: string;
  title: string;
  updatedAt: string;
}

export interface UploadQueueItem {
  id: string;
  batchUid?: string;
  submission?: {
    directoryId: string;
    callerTags: string[];
    visionPolicy: 'strict' | 'allow_partial';
  };
  clientDocId?: string;
  fileName: string;
  sizeBytes: number;
  fileExt: FileExtKind;
  mimeType: string;
  rawFile?: File;
  precheckStatus: 'ready' | 'vision_required' | 'oversized' | 'encrypted' | 'duplicate';
  precheckDetail: string;
  uploadState?: 'ready' | 'uploading' | 'unknown_result' | 'accepted' | 'error';
  uploadError?: string;
  mode?: 'create' | 'replace';
  targetDocUid?: string;
  expectedVersion?: number;
  targetDirectoryId: string;
  tags: string[];
}

export interface ContentLayerFlags {
  BODY: boolean;
  FURNITURE: boolean;
  BACKGROUND: boolean;
  INVISIBLE: boolean;
  NOTES: boolean;
}

export interface SheetCellRange {
  sheetId: number;
  startRow: number;
  startCol: number;
  endRow: number;
  endCol: number;
}

export interface ProvBox {
  bbox: [number, number, number, number];
  hasRealBbox?: boolean;
  pageNo: number;
  layer: keyof ContentLayerFlags;
  precision: 'PrecExactElement' | 'PrecRegionBand' | 'PrecPageAnchor';
  label: string;
  chunkUid?: string;
  targets?: string[];
  sheetRange?: SheetCellRange;
}

export interface DomOutlineNode {
  nodeId: string;
  title: string;
  level: number;
  pageRange: string;
  tokenCount: number;
  keyItems?: string[];
  children?: DomOutlineNode[];
}

export interface DocumentChunkView {
  chunkUid: string;
  chunkIndex: number;
  nodeId: string;
  parentNodeId?: string;
  headingPath: string;
  chunkText: string;
  pageStart: number;
  tokenCount: number;
  tagFacets: string[];
  layer: keyof ContentLayerFlags;
  provBoxes: ProvBox[];
  kind?: 'kv_header' | 'table' | 'clause' | 'reference' | 'seal_note';
  tableSummary?: {
    tableTitle: string;
    headers: string[];
    rows: string[][];
    sourcePages: string[];
  };
}

export interface RawDomBlock {
  nodeId: string;
  parentId?: string;
  kind: string;
  title: string;
  text: string;
  level: number;
  layer: keyof ContentLayerFlags;
  pageNo: number;
  bbox?: [number, number, number, number];
  tableRows?: string[][];
}

export interface OperatorTraceEntry {
  nodeId: string;
  op: string;
  status: string;
  durationMs: number;
  detail: Record<string, unknown>;
}

export interface DocumentDiagnosticsInfo {
  latestRunUid?: string;
  pipelineName?: string;
  compiledDigest?: string;
  operatorTraces: OperatorTraceEntry[];
  visionMetrics?: Record<string, unknown>;
  repairMetrics?: Record<string, unknown>;
  ontologyMetrics?: Record<string, unknown>;
}

export interface StructuredTableMeta {
  tableUid: string;
  docUid: string;
  docTitle: string;
  tableTitle: string;
  columns: string[];
  rowCount: number;
  kvContext?: Record<string, string>;
}

export interface StructuredTableQueryResult {
  tableUid: string;
  tableTitle: string;
  columns: string[];
  rows: Record<string, unknown>[];
  totalMatchedRows: number;
  returnedRows: number;
  truncated: boolean;
  columnCorrections: Record<string, string>;
  summaryStats: {
    totalMatchedRows: number;
    columns: Record<
      string,
      {
        count: number;
        min: number | null;
        max: number | null;
        sum: number | null;
        avg: number | null;
        unit: string | null;
      }
    >;
  };
}

export interface RetrievalHit {
  rank: number;
  refKey: string;
  docUid: string;
  docTitle: string;
  stdCode: string;
  pageStart: number;
  headingPath: string;
  excerpt: string;
  fusedScore: number;
  matchTag: string;
  lifecycleStatus: DocLifecycleState;
  tags: string[];
  isAmendmentPinned?: boolean;
  amendmentSummary?: string;
  provBoxes: ProvBox[];
}

export interface RetrievalStageTrace {
  step: number;
  title: string;
  detail: string;
  durationMs: number;
  ratio: number;
  highlight?: boolean;
}

export interface RetrievalResponseView {
  query: string;
  profile: string;
  releaseCode: string;
  intent: string;
  totalDurationMs: number;
  keywordWeight: number;
  semanticWeight: number;
  hits: RetrievalHit[];
  facets: Record<string, number>;
  stages: RetrievalStageTrace[];
  rawMeta: Record<string, unknown>;
}

export interface OntologyConceptNode {
  conceptUid: string;
  conceptCode: string;
  label: string;
  category: string;
  subtitle: string;
  reviewStatus: 'APPROVED' | 'CANDIDATE' | 'REJECTED' | 'SUPERSEDED';
  parentConceptUid: string | null;
  relationKind: 'is_a' | 'part_of';
  aliases: string[];
  attributes: Record<string, string>;
  position: { x: number; y: number };
  tone: 'default' | 'primary' | 'violet' | 'warning';
}

export interface OntologyRelationEdge {
  id: string;
  sourceUid: string;
  targetUid: string;
  label: string;
  kind: 'apply' | 'cite' | 'amend' | 'include';
}

export interface OntologyRuleItem {
  assertionUid: string;
  conceptUid: string;
  conceptLabel: string;
  subjectRef: string;
  predicateLabel: string;
  allOfText: string[];
  exceptIfText: string[];
  exceptionNote: string;
  sourceRef: string;
  sourceDocUid?: string;
  reviewStatus: 'APPROVED' | 'CANDIDATE' | 'REJECTED' | 'SUPERSEDED';
  hasConflict?: boolean;
  conclusion?: string;
  validFrom?: string;
  validTo?: string;
}

export interface CanonicalTagRecord {
  id: number;
  dimension: string;
  canonicalName: string;
  aliases: string[];
  docFreq: number;
  source: 'auto_extract' | 'auto_discover' | 'manual' | 'review_needed';
  scopeLabel: string;
}

export interface LexiconTaxonomyValue {
  value: string;
  facet: string;
  doc_count: number;
}

export interface LexiconTaxonomyDimension {
  dimension: string;
  total_values: number;
  overflow_value_count: number;
  values: LexiconTaxonomyValue[];
}

export interface LexiconTaxonomyResponse {
  kb_id: string;
  active_doc_count: number;
  total_dimensions: number;
  overflow_dimension_count: number;
  dimensions: LexiconTaxonomyDimension[];
}

export interface LexiconPackageImportError {
  line: number;
  field: string;
  reason: string;
}

export interface LexiconPackageImportResponse {
  created: number;
  updated: number;
  unchanged: number;
  total: number;
  inherited_kb_ids: string[];
}

export interface LexiconPackageExportResponse {
  format: 'yaml' | 'csv';
  content: string;
  tag_count: number;
  synonym_count: number;
}

export interface LexiconCandidateRecord {
  concept_uid: string;
  dimension: string;
  canonical_name: string;
  aliases: string[];
  description?: string | null;
  review_status: string;
  doc_freq: number;
}

export interface LexiconCandidatesResponse {
  total: number;
  items: LexiconCandidateRecord[];
}

export interface LexiconCandidateReviewResponse {
  concept_uid: string;
  review_status: string;
  canonical_name?: string;
  aliases?: string[];
  description?: string | null;
  [key: string]: unknown;
}

export interface TombstoneRecord {
  id: number;
  abolishedStdCode: string;
  replacedByCode: string;
  replacedByDocUid?: string;
  reasonLabel: string;
  interceptCount: number;
  status: 'active' | 'lifted';
  effectiveDate?: string;
  relType: 'SUPERSEDES' | 'AMENDS';
}

export interface ReleaseHistoryRow {
  releaseCode: string;
  indexVersion: string;
  summary: string;
  status: 'active' | 'rollbackable' | 'archived';
  publishedAt: string;
}

export interface ApiCredentialRow {
  id: string;
  name: string;
  prefix: string;
  scope: 'retrieve_only' | 'admin_read' | 'ingest_write';
  scopeLabel: string;
  createdAt: string;
  revoked: boolean;
}

export interface QosCompartmentView {
  key: string;
  label: string;
  subtitle: string;
  thresholdText: string;
  fallbackText: string;
  state: 'closed' | 'half_open' | 'open';
  latencyMs: number;
  failures: number;
}

export interface SystemEventRow {
  seq: number;
  time: string;
  queueLabel: string;
  title: string;
  statusLabel: string;
  tone: 'success' | 'info' | 'warning' | 'danger';
  durationLabel: string;
  kind?: 'run' | 'outbox';
  runUid?: string;
  eventId?: number;
  rawStatus?: string;
}

export interface RuntimeStatus {
  mode: 'live' | 'offline-demo';
  backendHealthy: boolean;
  lastCheckedAt: string;
  errorMessage?: string;
}
