import {
  flexRender,
  getCoreRowModel,
  getPaginationRowModel,
  useReactTable,
  type ColumnDef,
  type PaginationState,
} from '@tanstack/react-table';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  ChevronDown,
  ChevronRight,
  Folder,
  FolderOpen,
  FolderPlus,
  HardDrive,
  Pencil,
  Trash2,
  Upload,
} from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { toast } from 'sonner';
import { formatApiError, isNetworkUncertainError, kbApi } from '@/api/client';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { FormField } from '@/components/FieldLabel';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { InfoPanel } from '@/components/InfoPanel';
import { PaginationBar } from '@/components/PaginationBar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { StatusBadge } from '@/components/StatusBadge';
import { TagPicker, type TagGroup } from '@/components/TagPicker';
import { Alert, AlertDescription } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Progress } from '@/components/ui/progress';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { breakpoints, useMinWidth } from '@/hooks/useMediaQuery';
import {
  formatStageLabel,
  getIngestStatusDisplay,
  getLifecycleStatusDisplay,
} from '@/lib/status-labels';
import { cn, formatBytes, formatRelativeTime } from '@/lib/utils';
import type {
  DirectoryNode,
  DocumentRecord,
  FileExtKind,
  KnowledgeBaseSummary,
  ReleaseHistoryRow,
  UploadCapabilities,
  UploadQueueItem,
} from '@/types/console';

function observeNonZeroElementRect<T extends Element>(
  instance: { scrollElement: T | null },
  cb: (rect: { width: number; height: number }) => void,
) {
  const el = instance.scrollElement;
  if (!el) return;
  const emit = () => {
    const rect = el.getBoundingClientRect();
    if (rect.height > 0 && rect.width > 0) {
      cb({ width: rect.width, height: rect.height });
    }
  };
  emit();
  if (typeof ResizeObserver === 'undefined') return;
  const ro = new ResizeObserver(emit);
  ro.observe(el);
  return () => ro.disconnect();
}

const DEFAULT_MAX_UPLOAD_BYTES = 104_857_600;
const QUEUE_PAGE_SIZE = 25;

function newUploadUid(): string {
  // 内网 HTTP 页面也可使用 getRandomValues。
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
  return [
    hex.slice(0, 8),
    hex.slice(8, 12),
    hex.slice(12, 16),
    hex.slice(16, 20),
    hex.slice(20),
  ].join('-');
}

const TAG_GROUPS: TagGroup[] = [
  { groupLabel: '安全等级', options: ['L1 常规', 'L2 受控', 'L3 核心'] },
  { groupLabel: '业务领域', options: ['信息安全', '数据治理', '财务审计', '人事行政', '产品研发'] },
  { groupLabel: '文档类型', options: ['管理规范', '操作手册', '台账明细', '修改单', '标准文件'] },
  { groupLabel: '业务活动', options: ['访问控制', '权限复核', '合规审计', '应急演练', '分级分类'] },
];

const FORMAT_OPTIONS = [
  { value: 'all', label: '全部格式' },
  { value: 'pdf', label: 'PDF 文档' },
  { value: 'ofd', label: 'OFD 签章' },
  { value: 'xlsx', label: 'Excel 表格' },
  { value: 'docx', label: 'Word 文档' },
  { value: 'md', label: 'Markdown' },
  { value: 'txt', label: '纯文本' },
];

const SUPPORTED_EXT_FALLBACK = [
  '.pdf',
  '.ofd',
  '.docx',
  '.doc',
  '.xlsx',
  '.xls',
  '.csv',
  '.md',
  '.txt',
];

const UNASSIGNED_DIR_ID = '__unassigned__';

const VISION_POLICY_OPTIONS = [
  { value: 'strict', label: '严格拦截（推荐避免漏识扫描页）' },
  { value: 'allow_partial', label: '跳过扫描页并仅解析文字页' },
];

function buildStableClientDocId(kbId: string, file: File): string {
  const safeName = file.name.replace(/\s+/g, '_').slice(0, 120);
  return `console:${kbId}:${safeName}:${file.size}:${file.lastModified}`.slice(0, 256);
}

function inferFileExt(name: string): FileExtKind | null {
  const lower = name.toLowerCase();
  if (lower.endsWith('.pdf')) return 'pdf';
  if (lower.endsWith('.ofd')) return 'ofd';
  if (lower.endsWith('.xlsx') || lower.endsWith('.xls') || lower.endsWith('.csv')) return 'xlsx';
  if (lower.endsWith('.docx') || lower.endsWith('.doc')) return 'docx';
  if (lower.endsWith('.md')) return 'md';
  if (lower.endsWith('.txt')) return 'txt';
  return null;
}

function directoryMatchesQuery(node: DirectoryNode, query: string): boolean {
  if (!query) return true;
  if (node.name.toLowerCase().includes(query)) return true;
  return Boolean(node.children?.some((child) => directoryMatchesQuery(child, query)));
}

function formatDateTimeTitle(iso?: string): string {
  if (!iso) return '';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString('zh-CN', { hour12: false });
}

function isSyntheticStdCode(code?: string): boolean {
  const trimmed = String(code ?? '').trim();
  return !trimmed || /^DOC(?:-v\d+)?$/i.test(trimmed);
}

function getDocStateMeta(doc: DocumentRecord) {
  const activeVer = doc.activeVersion ?? (doc.lifecycleStatus === 'ACTIVE' ? 1 : 0);
  const isVisible = doc.visible ?? (activeVer > 0 && doc.lifecycleStatus === 'ACTIVE');
  const hasLive = isVisible && activeVer > 0 && doc.lifecycleStatus !== 'ABOLISHED';
  const latestRunStatus = doc.latestRun?.runStatus ?? doc.runStatus ?? doc.ingestStatus;
  const isRunning = doc.ingestStatus === 'PROCESSING' || latestRunStatus === 'RUNNING';
  const isQueued =
    doc.ingestStatus === 'QUEUED' ||
    latestRunStatus === 'QUEUED' ||
    latestRunStatus === 'RETRY_WAIT';
  const isCancelled = latestRunStatus === 'CANCELLED';
  const isFailed =
    doc.ingestStatus === 'FAILED' ||
    doc.ingestStatus === 'POISONED' ||
    latestRunStatus === 'FAILED' ||
    latestRunStatus === 'POISONED';
  const isDegraded =
    doc.latestRun?.outcome === 'DEGRADED' || doc.ingestStatus === 'COMPLETED_WITH_DEGRADATION';
  const errDetail = doc.latestRun?.errorDetail || doc.errorDetail || '';
  const errCode = doc.latestRun?.errorCode || doc.errorCode || '';
  const failReason =
    [errDetail, errCode && !errDetail.includes(errCode) ? errCode : '']
      .filter(Boolean)
      .join(' · ') || (latestRunStatus === 'POISONED' ? '连续异常已暂停解析' : '解析过程发生异常');
  const pct =
    typeof doc.ingestProgress === 'number'
      ? doc.ingestProgress
      : (doc.latestRun?.progressPct ?? (isQueued ? 10 : 45));
  return {
    activeVer,
    hasLive,
    latestRunStatus,
    isRunning,
    isQueued,
    isCancelled,
    isFailed,
    isDegraded,
    failReason,
    pct,
  };
}

function flattenDirectories(nodes: DirectoryNode[]): DirectoryNode[] {
  const out: DirectoryNode[] = [];
  for (const node of nodes) {
    out.push(node);
    if (node.children) out.push(...flattenDirectories(node.children));
  }
  return out;
}

function mimeFromExt(ext: FileExtKind, browserMime?: string): string {
  if (browserMime) return browserMime;
  if (ext === 'ofd') return 'application/ofd';
  if (ext === 'xlsx') return 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';
  if (ext === 'docx')
    return 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
  if (ext === 'md') return 'text/markdown';
  if (ext === 'txt') return 'text/plain';
  return 'application/pdf';
}

export interface KnowledgeBasePageProps {
  kb: KnowledgeBaseSummary;
  isLiveMode: boolean;
  activeTab: 'docs' | 'config';
  directories: DirectoryNode[];
  documents: DocumentRecord[];
  releaseHistory: ReleaseHistoryRow[];
  uploadOpen: boolean;
  onUploadOpenChange: (open: boolean) => void;
  onViewDocument: (doc: DocumentRecord) => void;
  onDocumentsAdded: (docs: DocumentRecord[], finished: boolean) => void;
  onUpdateDocumentTags: (docUid: string, tags: string[]) => Promise<boolean> | void;
  onSaveDirectory: (dir: {
    id?: string;
    parentId: string | null;
    name: string;
    defaultTags: string[];
  }) => Promise<boolean> | void;
  onDeleteDirectory?: (dirId: string) => Promise<boolean> | void;
  onCancelRun: (docUid: string, runUid: string) => void;
  onReparseDocument: (docUid: string) => void;
  onDeleteDocument: (docUid: string) => void;
  onPublishRelease: (summary: string) => void;
  onRollbackRelease: (releaseCode: string) => void;
}

export function KnowledgeBasePage({
  kb,
  isLiveMode,
  activeTab,
  directories,
  documents,
  releaseHistory,
  uploadOpen,
  onUploadOpenChange,
  onViewDocument,
  onDocumentsAdded,
  onUpdateDocumentTags,
  onSaveDirectory,
  onDeleteDirectory,
  onCancelRun,
  onReparseDocument,
  onDeleteDocument,
  onPublishRelease,
  onRollbackRelease,
}: KnowledgeBasePageProps) {
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const [selectedDirId, setSelectedDirId] = useState<string>('all');
  const [mobileDirSheetOpen, setMobileDirSheetOpen] = useState(false);
  const [dirSearch, setDirSearch] = useState('');
  const [expandedIds, setExpandedIds] = useState<Record<string, boolean>>({
    'dir-security': true,
    'dir-data-gov': true,
  });
  const [docSearch, setDocSearch] = useState('');
  const [statusFilter, setStatusFilter] = useState<
    'all' | 'ready' | 'parsing' | 'failed' | 'abolished'
  >('all');
  const [formatFilter, setFormatFilter] = useState('all');

  const [dirDialogOpen, setDirDialogOpen] = useState(false);
  const [editingDir, setEditingDir] = useState<DirectoryNode | null>(null);
  const [dirParentId, setDirParentId] = useState<string>('root');
  const [dirName, setDirName] = useState('');
  const [dirTags, setDirTags] = useState<string[]>([]);
  const [savingDir, setSavingDir] = useState(false);

  const [tagDialogDoc, setTagDialogDoc] = useState<DocumentRecord | null>(null);
  const [tagDialogOpen, setTagDialogOpen] = useState(false);
  const [editingDocTags, setEditingDocTags] = useState<string[]>([]);
  const [savingTags, setSavingTags] = useState(false);

  const [releaseDetail, setReleaseDetail] = useState<ReleaseHistoryRow | null>(null);

  const kbDirs = useMemo(
    () => directories.filter((d) => d.kbId === kb.kbId),
    [directories, kb.kbId],
  );
  const flatDirs = useMemo(() => flattenDirectories(kbDirs), [kbDirs]);
  const initialTargetDir = flatDirs[0]?.id ?? '';
  const [uploadTargetDirId, setUploadTargetDirId] = useState<string>(initialTargetDir);
  const [uploadExtraTags, setUploadExtraTags] = useState<string[]>([]);
  const [visionPolicy, setVisionPolicy] = useState<'strict' | 'allow_partial'>('strict');
  const [isDraggingFiles, setIsDraggingFiles] = useState(false);
  const [queuePage, setQueuePage] = useState(0);
  const [progress, setProgress] = useState<{
    processed: number;
    total: number;
    failed: number;
  } | null>(null);
  const submittingUpload = progress !== null;
  const [uploadCapabilities, setUploadCapabilities] = useState<UploadCapabilities | null>(null);
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 8 });
  const fileInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (!isLiveMode) return;
    let active = true;
    kbApi
      .getUploadCapabilities(kb.kbId)
      .then((caps) => {
        if (active) setUploadCapabilities(caps);
      })
      .catch(() => {
        // 能力探测失败时回退到默认上限，服务端仍执行最终权威校验
      });
    return () => {
      active = false;
    };
  }, [isLiveMode, kb.kbId, uploadOpen]);

  const effectiveMaxUploadBytes = uploadCapabilities?.max_upload_bytes ?? DEFAULT_MAX_UPLOAD_BYTES;
  const effectiveWaitTimeoutMs = uploadCapabilities?.default_wait_timeout_ms ?? 0;
  const acceptFileTypes = useMemo(() => {
    const raw = uploadCapabilities?.supported_formats;
    if (Array.isArray(raw) && raw.length > 0) {
      return raw
        .map((ext) => {
          const clean = String(ext).trim().toLowerCase();
          return clean.startsWith('.') ? clean : `.${clean}`;
        })
        .join(',');
    }
    return SUPPORTED_EXT_FALLBACK.join(',');
  }, [uploadCapabilities]);

  useEffect(() => {
    if (uploadTargetDirId && !flatDirs.some((d) => d.id === uploadTargetDirId)) {
      setUploadTargetDirId(flatDirs[0]?.id ?? '');
    }
  }, [flatDirs, uploadTargetDirId]);

  const actionCallbacksRef = useRef({
    onCancelRun,
    onDeleteDocument,
    onReparseDocument,
    onViewDocument,
  });
  useEffect(() => {
    actionCallbacksRef.current = {
      onCancelRun,
      onDeleteDocument,
      onReparseDocument,
      onViewDocument,
    };
  });

  const resetToFirstPage = () => {
    setPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
  };

  const [uploadQueue, setUploadQueue] = useState<UploadQueueItem[]>(
    isLiveMode
      ? []
      : [
          {
            id: 'q-1',
            fileName: 'ENT-OPS-2026-005 协同平台操作手册.pdf',
            sizeBytes: 1843200,
            fileExt: 'pdf',
            mimeType: 'application/pdf',
            precheckStatus: 'ready',
            precheckDetail: '数字文字层清晰，预计无需调用外部视觉模型',
            targetDirectoryId: initialTargetDir,
            tags: ['操作手册'],
          },
          {
            id: 'q-2',
            fileName: '年度安全合规抽查扫描件.pdf',
            sizeBytes: 4210000,
            fileExt: 'pdf',
            mimeType: 'application/pdf',
            precheckStatus: 'vision_required',
            precheckDetail: '包含纯扫描签章页，将调度视觉识别解析',
            targetDirectoryId: initialTargetDir,
            tags: ['合规审计'],
          },
        ],
  );

  const queuePages = Math.max(1, Math.ceil(uploadQueue.length / QUEUE_PAGE_SIZE));
  const currentPage = Math.min(queuePage, queuePages - 1);
  const visibleUploads = uploadQueue.slice(
    currentPage * QUEUE_PAGE_SIZE,
    (currentPage + 1) * QUEUE_PAGE_SIZE,
  );

  const [configSummary, setConfigSummary] = useState('');
  const [pipelineCheckResult, setPipelineCheckResult] = useState<{
    ok: boolean;
    message: string;
  } | null>(null);
  const [validatingPipeline, setValidatingPipeline] = useState(false);
  const [previewingRelease, setPreviewingRelease] = useState(false);
  const [publishingRelease, setPublishingRelease] = useState(false);

  const kbDocs = useMemo(() => documents.filter((d) => d.kbId === kb.kbId), [documents, kb.kbId]);
  const unassignedCount = useMemo(() => kbDocs.filter((doc) => !doc.directoryId).length, [kbDocs]);

  const dirDocCount = useMemo(() => {
    const directCounts = new Map<string, number>();
    for (const doc of kbDocs) {
      if (!doc.directoryId) continue;
      directCounts.set(doc.directoryId, (directCounts.get(doc.directoryId) ?? 0) + 1);
    }
    const map: Record<string, number> = {};
    const accumulate = (node: DirectoryNode): number => {
      let total = directCounts.get(node.id) ?? 0;
      if (node.children) {
        for (const child of node.children) {
          total += accumulate(child);
        }
      }
      map[node.id] = total;
      return total;
    };
    for (const dir of kbDirs) {
      accumulate(dir);
    }
    return map;
  }, [kbDirs, kbDocs]);

  const selectedDirSet = useMemo(() => {
    if (selectedDirId === 'all' || selectedDirId === UNASSIGNED_DIR_ID) return null;
    const allowed = new Set<string>([selectedDirId]);
    const selectedNode = flatDirs.find((d) => d.id === selectedDirId);
    const collectChildren = (node?: DirectoryNode) => {
      if (!node?.children) return;
      for (const ch of node.children) {
        allowed.add(ch.id);
        collectChildren(ch);
      }
    };
    collectChildren(selectedNode);
    return allowed;
  }, [selectedDirId, flatDirs]);

  const filteredDocs = useMemo(() => {
    const trimmedQuery = docSearch.trim().toLowerCase();
    return kbDocs.filter((doc) => {
      if (selectedDirId === UNASSIGNED_DIR_ID && doc.directoryId) return false;
      if (selectedDirSet && !selectedDirSet.has(doc.directoryId)) return false;
      const latestRunStatus = doc.latestRun?.runStatus ?? doc.runStatus ?? doc.ingestStatus;
      if (
        statusFilter === 'ready' &&
        ((doc.ingestStatus !== 'COMPLETED' && doc.ingestStatus !== 'COMPLETED_WITH_DEGRADATION') ||
          doc.lifecycleStatus === 'ABOLISHED')
      ) {
        return false;
      }
      if (
        statusFilter === 'parsing' &&
        doc.ingestStatus !== 'PROCESSING' &&
        doc.ingestStatus !== 'QUEUED' &&
        latestRunStatus !== 'RETRY_WAIT'
      )
        return false;
      if (
        statusFilter === 'failed' &&
        doc.ingestStatus !== 'FAILED' &&
        doc.ingestStatus !== 'POISONED' &&
        latestRunStatus !== 'FAILED' &&
        latestRunStatus !== 'POISONED' &&
        latestRunStatus !== 'CANCELLED'
      )
        return false;
      if (statusFilter === 'abolished' && doc.lifecycleStatus !== 'ABOLISHED') return false;
      if (formatFilter !== 'all' && doc.fileExt !== formatFilter) return false;
      if (trimmedQuery) {
        if (
          !doc.title.toLowerCase().includes(trimmedQuery) &&
          !doc.stdCode.toLowerCase().includes(trimmedQuery)
        )
          return false;
      }
      return true;
    });
  }, [kbDocs, selectedDirId, selectedDirSet, statusFilter, formatFilter, docSearch]);

  const columns = useMemo<ColumnDef<DocumentRecord>[]>(
    () => [
      {
        id: 'title',
        header: '文档名称',
        cell: ({ row }) => {
          const doc = row.original;
          const showStdCode = !isSyntheticStdCode(doc.stdCode);
          return (
            <div className="flex max-w-[440px] min-w-0 items-center gap-3 py-2">
              <FileTypeIcon ext={doc.fileExt} />
              <div className="flex min-w-0 flex-col gap-0.5">
                <button
                  type="button"
                  onClick={() => actionCallbacksRef.current.onViewDocument(doc)}
                  className="cursor-pointer truncate text-left text-ui font-medium text-foreground transition-colors hover:text-[var(--nw-type-accent)]"
                  title={doc.title}
                >
                  {doc.title}
                </button>
                <div className="flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground">
                  {showStdCode && (
                    <>
                      <span className="font-mono tabular-nums">{doc.stdCode}</span>
                      <span aria-hidden="true">·</span>
                    </>
                  )}
                  <span className="tabular-nums">{doc.pageCount} 页</span>
                  {doc.tags.slice(0, 2).map((t) => (
                    <StatusBadge key={t} tone="neutral" dense>
                      {t}
                    </StatusBadge>
                  ))}
                </div>
              </div>
            </div>
          );
        },
      },
      {
        id: 'status',
        header: '状态',
        cell: ({ row }) => {
          const doc = row.original;
          if (doc.lifecycleStatus === 'ABOLISHED') {
            const life = getLifecycleStatusDisplay('ABOLISHED');
            return <StatusBadge tone={life.tone}>{life.label}</StatusBadge>;
          }
          const {
            activeVer,
            hasLive,
            latestRunStatus,
            isRunning,
            isQueued,
            isCancelled,
            isFailed,
            isDegraded,
            failReason,
            pct,
          } = getDocStateMeta(doc);
          const diagTitle = [
            activeVer > 0 ? `当前生效 v${activeVer}` : '',
            doc.activeBuildUid ? `构建 ${doc.activeBuildUid.slice(0, 8)}` : '',
          ]
            .filter(Boolean)
            .join(' · ');

          if (hasLive) {
            if (isRunning || isQueued) {
              return (
                <div className="flex w-[148px] flex-col items-start gap-1">
                  <StatusBadge tone="success">可检索</StatusBadge>
                  <span className="text-[11px] text-[var(--nw-type-accent)] tabular-nums">
                    新版更新中 {pct}%
                  </span>
                  <Progress value={pct} aria-label={`${doc.title} 解析进度`} />
                </div>
              );
            }
            if (isFailed) {
              return (
                <div className="flex max-w-[220px] flex-col items-start gap-1">
                  <StatusBadge tone="success">可检索</StatusBadge>
                  <span className="w-full truncate text-[11px] text-destructive" title={failReason}>
                    新版解析失败（原版可用）· {failReason}
                  </span>
                </div>
              );
            }
            if (isCancelled) {
              return (
                <div className="flex flex-col items-start gap-1 whitespace-nowrap">
                  <StatusBadge tone="success">可检索</StatusBadge>
                  <span className="text-[11px] text-muted-foreground">新版已中止（原版可用）</span>
                </div>
              );
            }
            return (
              <div className="flex flex-col items-start gap-1 whitespace-nowrap" title={diagTitle}>
                <StatusBadge
                  tone={isDegraded ? 'warning' : doc.amendmentNote ? 'warning' : 'success'}
                >
                  {isDegraded ? '降级可检索' : doc.amendmentNote ? '有修订 · 可检索' : '可检索'}
                </StatusBadge>
                {doc.amendmentNote && (
                  <span className="text-[11px] text-muted-foreground">{doc.amendmentNote}</span>
                )}
              </div>
            );
          }

          if (isRunning) {
            const stageLabel = formatStageLabel(doc.currentStage);
            return (
              <div className="flex w-[148px] flex-col gap-1.5">
                <span
                  className="truncate text-xs font-medium text-[var(--nw-type-accent)] tabular-nums"
                  title={stageLabel}
                >
                  {stageLabel} {pct}%
                </span>
                <Progress value={pct} aria-label={`${doc.title} 解析进度`} />
              </div>
            );
          }
          if (isQueued) {
            return (
              <div className="flex w-[148px] flex-col gap-1.5">
                <span className="text-xs font-medium text-[var(--nw-warning-strong)] tabular-nums">
                  {latestRunStatus === 'RETRY_WAIT' ? '等待重试' : '排队解析'} {pct}%
                </span>
                <Progress value={pct} aria-label={`${doc.title} 排队解析中`} />
              </div>
            );
          }
          if (isCancelled) {
            return (
              <div className="flex max-w-[200px] flex-col items-start gap-1">
                <StatusBadge tone="neutral">已中止</StatusBadge>
                {doc.errorDetail && (
                  <span className="w-full truncate text-[11px] text-muted-foreground">
                    {doc.errorDetail}
                  </span>
                )}
              </div>
            );
          }
          if (isFailed) {
            return (
              <div className="flex max-w-[220px] flex-col items-start gap-1">
                <StatusBadge tone="danger">
                  {latestRunStatus === 'POISONED' ? '已隔离' : '解析失败'}
                </StatusBadge>
                <span className="w-full truncate text-[11px] text-destructive" title={failReason}>
                  {failReason}
                </span>
              </div>
            );
          }
          return <StatusBadge tone="neutral">未生效</StatusBadge>;
        },
      },
      {
        id: 'content',
        header: '内容规模',
        cell: ({ row }) => {
          const doc = row.original;
          const { hasLive } = getDocStateMeta(doc);
          if (doc.chunkCount === 0 && doc.tableCount === 0 && !hasLive) {
            return <span className="text-xs text-muted-foreground">—</span>;
          }
          return (
            <div className="flex flex-col gap-0.5 whitespace-nowrap">
              <span className="text-xs text-foreground tabular-nums">
                {doc.chunkCount} 切片{doc.tableCount > 0 ? ` · ${doc.tableCount} 表格` : ''}
              </span>
              {(doc.warningsCount ?? 0) > 0 && (
                <span className="text-[11px] text-[var(--nw-warning-strong)] tabular-nums">
                  含 {doc.warningsCount} 项告警
                </span>
              )}
            </div>
          );
        },
      },
      {
        id: 'updatedAt',
        header: '更新时间',
        cell: ({ row }) => (
          <span
            className="text-xs whitespace-nowrap text-muted-foreground tabular-nums"
            title={formatDateTimeTitle(row.original.updatedAt)}
          >
            {formatRelativeTime(row.original.updatedAt)}
          </span>
        ),
      },
      {
        id: 'actions',
        header: '操作',
        cell: ({ row }) => {
          const doc = row.original;
          return (
            <div className="flex items-center gap-2.5 whitespace-nowrap">
              <Button
                variant="link"
                size="xs"
                className="h-auto p-0"
                onClick={() => actionCallbacksRef.current.onViewDocument(doc)}
              >
                查看
              </Button>
              <Button
                variant="link"
                size="xs"
                className="h-auto p-0"
                onClick={() => {
                  setTagDialogDoc(doc);
                  setEditingDocTags(doc.tags);
                  setTagDialogOpen(true);
                }}
              >
                标签
              </Button>
              {(doc.ingestStatus === 'PROCESSING' || doc.ingestStatus === 'QUEUED') &&
              doc.runUid ? (
                <Button
                  variant="link"
                  size="xs"
                  className="h-auto p-0 text-destructive"
                  onClick={() => {
                    void confirmDialog({
                      title: '取消本次解析',
                      description: `确定要取消“${doc.title}”当前正在执行的解析任务吗？`,
                      confirmText: '取消解析',
                      cancelText: '继续解析',
                      destructive: true,
                      onConfirm: () =>
                        actionCallbacksRef.current.onCancelRun(doc.docUid, doc.runUid!),
                    });
                  }}
                >
                  取消解析
                </Button>
              ) : (
                <Button
                  variant="link"
                  size="xs"
                  className="h-auto p-0 text-muted-foreground"
                  onClick={() => actionCallbacksRef.current.onReparseDocument(doc.docUid)}
                >
                  {doc.ingestStatus === 'FAILED' && doc.retryable !== false
                    ? '重试解析'
                    : '重新解析'}
                </Button>
              )}
              <Button
                variant="link"
                size="xs"
                className="h-auto p-0 text-destructive"
                onClick={() => {
                  void confirmDialog({
                    title: '删除文档',
                    description: `删除后“${doc.title}”及其解析内容、表格和检索索引将被移除，且无法恢复。`,
                    confirmText: '确认删除',
                    destructive: true,
                    onConfirm: () => actionCallbacksRef.current.onDeleteDocument(doc.docUid),
                  });
                }}
              >
                删除
              </Button>
            </div>
          );
        },
      },
    ],
    [],
  );

  const maxPageIndex = Math.max(0, Math.ceil(filteredDocs.length / pagination.pageSize) - 1);
  const effectivePagination = useMemo<PaginationState>(
    () =>
      pagination.pageIndex > maxPageIndex ? { ...pagination, pageIndex: maxPageIndex } : pagination,
    [pagination, maxPageIndex],
  );

  const table = useReactTable({
    data: filteredDocs,
    columns,
    state: { pagination: effectivePagination },
    onPaginationChange: setPagination,
    autoResetPageIndex: false,
    getCoreRowModel: getCoreRowModel(),
    getPaginationRowModel: getPaginationRowModel(),
  });

  const docTableScrollRef = useRef<HTMLDivElement>(null);
  const tableRows = table.getRowModel().rows;
  const docRowVirtualizer = useVirtualizer({
    count: tableRows.length,
    getScrollElement: () => docTableScrollRef.current,
    estimateSize: () => 62,
    overscan: 6,
    initialRect: { width: 960, height: 600 },
    observeElementRect: observeNonZeroElementRect,
  });
  const virtualDocRows = docRowVirtualizer.getVirtualItems();
  const docPaddingTop = virtualDocRows.length > 0 ? virtualDocRows[0].start : 0;
  const docPaddingBottom =
    virtualDocRows.length > 0
      ? Math.max(
          0,
          docRowVirtualizer.getTotalSize() - virtualDocRows[virtualDocRows.length - 1].end,
        )
      : 0;

  const openCreateDir = () => {
    setEditingDir(null);
    setDirParentId(flatDirs[0]?.id ?? 'root');
    setDirName('');
    setDirTags([]);
    setDirDialogOpen(true);
  };

  const openEditDir = (dir: DirectoryNode) => {
    setEditingDir(dir);
    setDirParentId(dir.parentId ?? 'root');
    setDirName(dir.name);
    setDirTags(dir.defaultTags);
    setDirDialogOpen(true);
  };

  const handleDirSave = async () => {
    if (!dirName.trim()) {
      toast.warning('请输入目录名称');
      return;
    }
    setSavingDir(true);
    try {
      const ok = await onSaveDirectory({
        id: editingDir?.id,
        parentId: dirParentId === 'root' ? null : dirParentId,
        name: dirName.trim(),
        defaultTags: dirTags,
      });
      if (ok !== false) {
        setDirDialogOpen(false);
      }
    } finally {
      setSavingDir(false);
    }
  };

  const handleSaveDocTags = async () => {
    if (!tagDialogDoc) return;
    setSavingTags(true);
    try {
      const ok = await onUpdateDocumentTags(tagDialogDoc.docUid, editingDocTags);
      if (ok !== false) {
        setTagDialogOpen(false);
      }
    } finally {
      setSavingTags(false);
    }
  };

  const handleFileSelected = (files: File[] | FileList | null) => {
    const fileList = files ? Array.from(files) : [];
    if (fileList.length === 0) return;
    const nextItems: UploadQueueItem[] = [];
    const unsupported: string[] = [];
    const batchUid = fileList.length > 1 ? newUploadUid() : undefined;
    setQueuePage(0);
    for (const file of fileList) {
      const ext = inferFileExt(file.name);
      if (!ext) {
        unsupported.push(file.name);
        continue;
      }
      const oversized = file.size > effectiveMaxUploadBytes;
      nextItems.push({
        id: newUploadUid(),
        batchUid,
        clientDocId: buildStableClientDocId(kb.kbId, file),
        fileName: file.name,
        sizeBytes: file.size,
        fileExt: ext,
        mimeType: mimeFromExt(ext, file.type),
        rawFile: file,
        precheckStatus: oversized ? 'oversized' : 'ready',
        precheckDetail: oversized ? '超过单文件上限' : '等待上传',
        uploadError: oversized ? '超过服务端单文件上传上限' : undefined,
        uploadState: oversized ? 'error' : 'ready',
        targetDirectoryId: uploadTargetDirId,
        tags: [...uploadExtraTags],
      });
    }
    if (unsupported.length > 0) {
      toast.warning(`已跳过不支持的文件格式：${unsupported.slice(0, 3).join('、')}`);
    }
    if (nextItems.length > 0) {
      setUploadQueue((prev) => [...nextItems, ...prev]);
    }
  };

  const handleSubmitUpload = async () => {
    const runnable = uploadQueue.filter(
      (item) => item.precheckStatus === 'ready' || item.precheckStatus === 'vision_required',
    );
    if (!runnable.length || submittingUpload) {
      toast.warning('队列中没有可提交的文档');
      return;
    }
    const inheritedTags = flatDirs.find((d) => d.id === uploadTargetDirId)?.defaultTags ?? [];
    const processed = new Map<string, UploadQueueItem>();
    const accepted: DocumentRecord[] = [];
    let completedCount = 0;
    let queuedCount = 0;
    let idempotentCount = 0;
    let failures = uploadQueue.length - runnable.length;
    let cursor = 0;
    let lastUpdate = 0;
    const publishProgress = (finished: boolean) => {
      lastUpdate = performance.now();
      const next = uploadQueue.map((item) => processed.get(item.id) ?? item);
      setUploadQueue(finished ? next.filter((item) => item.uploadState !== 'accepted') : next);
      const done = completedCount + queuedCount + idempotentCount + failures;
      setProgress(
        finished ? null : { processed: done, total: uploadQueue.length, failed: failures },
      );
      if (accepted.length || finished) onDocumentsAdded(accepted.splice(0), finished);
    };

    const submit = async (item: UploadQueueItem) => {
      const submission = item.submission ?? {
        directoryId: uploadTargetDirId,
        callerTags: Array.from(new Set([...inheritedTags, ...item.tags])),
        visionPolicy,
      };
      if (!isLiveMode) {
        accepted.push({
          docUid: `doc-local-${Date.now()}-${completedCount + queuedCount}`,
          kbId: kb.kbId,
          directoryId: submission.directoryId,
          title: item.fileName,
          stdCode: `ENT-NEW-${String(completedCount + queuedCount + 1).padStart(3, '0')}`,
          fileExt: item.fileExt,
          pageCount: 12,
          version: 'v1',
          lifecycleStatus: 'ACTIVE',
          ingestStatus: 'COMPLETED',
          chunkCount: 24,
          tableCount: 1,
          updatedAt: new Date().toISOString(),
          tags: item.tags,
          mimeType: item.mimeType,
        });
        processed.set(item.id, { ...item, uploadState: 'accepted' });
        completedCount += 1;
        return;
      }
      processed.set(item.id, { ...item, uploadState: 'uploading', uploadError: undefined });
      try {
        if (!item.rawFile) throw new Error('缺少本地文件内容，请重新选择文件');
        const result = await kbApi.uploadDocumentFile(
          kb.kbId,
          item.rawFile,
          {
            title: item.fileName,
            mimeType: item.mimeType,
            ...submission,
            clientDocId: item.clientDocId,
            mode: item.mode,
            targetDocUid: item.targetDocUid,
            expectedVersion: item.expectedVersion,
            idempotencyKey: item.id,
            batchUid: item.batchUid,
            minBandwidthBps: uploadCapabilities?.min_bandwidth_bps,
          },
          effectiveWaitTimeoutMs,
        );
        const isPending =
          result.ingest_status === 'QUEUED' || result.ingest_status === 'PROCESSING';
        accepted.push({
          docUid: result.doc_uid,
          kbId: kb.kbId,
          directoryId: submission.directoryId,
          title: item.fileName,
          stdCode: `DOC-v${result.doc_version}`,
          fileExt: item.fileExt,
          pageCount: 1,
          version: `v${result.doc_version}`,
          lifecycleStatus: result.lifecycle_status as DocumentRecord['lifecycleStatus'],
          ingestStatus: result.ingest_status as DocumentRecord['ingestStatus'],
          ingestProgress: isPending ? (result.ingest_status === 'QUEUED' ? 10 : 45) : 100,
          currentStage: isPending
            ? result.ingest_status === 'QUEUED'
              ? 'queued'
              : 'executing_pipeline'
            : 'completed',
          warningsCount: Array.isArray(result.warnings) ? result.warnings.length : 0,
          chunkCount: result.chunk_count,
          tableCount: 0,
          updatedAt: new Date().toISOString(),
          tags: item.tags,
          runUid: result.run_uid,
          mimeType: item.mimeType,
        });
        processed.set(item.id, { ...item, uploadState: 'accepted', uploadError: undefined });
        if (result.idempotent_hit) {
          idempotentCount += 1;
        } else if (isPending) {
          queuedCount += 1;
        } else {
          completedCount += 1;
        }
      } catch (err) {
        const uncertain = isNetworkUncertainError(err);
        const errMsg = uncertain
          ? '结果未知，可按原提交键恢复查询/重试'
          : formatApiError(err, '文档上传请求失败');
        failures += 1;
        processed.set(item.id, {
          ...item,
          submission,
          uploadState: uncertain ? 'unknown_result' : 'error',
          uploadError: errMsg,
        });
      }
    };

    const consume = async () => {
      while (cursor < runnable.length) {
        const item = runnable[cursor++];
        await submit(item);
        if (performance.now() - lastUpdate >= 250) publishProgress(false);
      }
    };
    const limit = Math.max(1, uploadCapabilities?.max_concurrent_uploads ?? 1);
    const uploads = Array.from({ length: Math.min(limit, runnable.length) }, consume);
    publishProgress(false);
    await Promise.all(uploads);
    publishProgress(true);
    setQueuePage(0);
    const parts: string[] = [];
    if (completedCount) parts.push(`${completedCount} 份已完成解析`);
    if (queuedCount) parts.push(`${queuedCount} 份已受理进入后台队列（完成后将自动刷新）`);
    if (idempotentCount) parts.push(`${idempotentCount} 份按提交键恢复既有任务`);
    if (failures) parts.push(`${failures} 份待处理，请查看队列状态`);
    const summaryMsg = parts.join('，');
    if (failures) toast.warning(summaryMsg);
    else if (queuedCount) toast.info(summaryMsg);
    else toast.success(summaryMsg);
    if (!failures) onUploadOpenChange(false);
  };

  const buildReleasePayload = () => ({
    ingest_routes: {
      'application/pdf': 'pdf-multimodal@1',
      'application/ofd': 'pdf-multimodal@1',
      'image/png': 'image-vision@1',
      'image/jpeg': 'image-vision@1',
      'image/tiff': 'image-vision@1',
      'image/gif': 'image-vision@1',
      'application/vnd.openxmlformats-officedocument.wordprocessingml.document':
        'office-document@1',
      'application/msword': 'office-document@1',
      'application/vnd.openxmlformats-officedocument.presentationml.presentation':
        'office-document@1',
      'application/vnd.ms-powerpoint': 'office-document@1',
      'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet': 'spreadsheet-table@1',
      'application/vnd.ms-excel.sheet.binary.macroenabled.12': 'spreadsheet-table@1',
      'application/vnd.ms-excel': 'spreadsheet-table@1',
      'text/csv': 'spreadsheet-table@1',
      'text/html': 'structured-text@1',
      'text/markdown': 'structured-text@1',
      'text/plain': 'structured-text@1',
    },
    retrieve_profiles: {
      default: 'enterprise-hybrid@1',
      fast: 'lexical-fast@1',
    },
    index_contract: {
      schema: 'chunks/v1',
      analyzer: 'zh_v1',
      vector_provider: 'qdrant',
      allow_lexical_fallback: true,
      embedding: {
        model: 'sparse_local_v1',
        revision: 'r1',
        dimensions: 1024,
        metric: 'cosine',
      },
    },
    policies: ['current-version@1', 'source-required@1', 'amends-co-recall@1'],
  });

  const handleValidatePipeline = async () => {
    setValidatingPipeline(true);
    try {
      if (!isLiveMode) {
        setPipelineCheckResult({
          ok: true,
          message: '离线演示模式：默认文档解析模板校验通过（7 个处理步骤）',
        });
        return;
      }
      const res = await kbApi.validatePipeline('pdf-multimodal@1');
      setPipelineCheckResult({
        ok: true,
        message: `校验通过，模板 ${res.name} 共 ${res.node_count} 个处理步骤`,
      });
    } catch (err) {
      const errMsg = formatApiError(err, '模板校验请求失败');
      setPipelineCheckResult({ ok: false, message: `校验失败：${errMsg}` });
      toast.error(`模板校验失败：${errMsg}`);
    } finally {
      setValidatingPipeline(false);
    }
  };

  const handlePreviewRelease = async () => {
    const nextCode = `console-v${releaseHistory.length + 1}`;
    setPreviewingRelease(true);
    try {
      if (!isLiveMode) {
        toast.info(`离线演示模式：变更预演通过，拟生成版本 ${nextCode}`);
        return;
      }
      await kbApi.previewRelease(kb.kbId, nextCode, buildReleasePayload());
      toast.success(`预演通过：版本 ${nextCode} 配置校验正常`);
    } catch (err) {
      toast.error(`预演失败：${formatApiError(err, '配置校验未通过')}`);
    } finally {
      setPreviewingRelease(false);
    }
  };

  const handlePublishConfig = async () => {
    const summary = configSummary.trim();
    if (!summary) {
      toast.warning('请先填写本次发布变更说明');
      return;
    }
    const nextCode = `console-v${releaseHistory.length + 1}`;
    const ok = await confirmDialog({
      title: `确认发布 ${nextCode}`,
      description: `发布后将切换为新配置并生效。变更说明：${summary}`,
      confirmText: '确认发布',
    });
    if (!ok) return;

    setPublishingRelease(true);
    try {
      if (isLiveMode) {
        const payload = buildReleasePayload();
        await kbApi.previewRelease(kb.kbId, nextCode, payload);
        await kbApi.publishRelease(kb.kbId, nextCode, payload, summary);
        onPublishRelease(summary);
        setConfigSummary('');
        toast.success(`已发布新版本 ${nextCode} 并生效`);
      } else {
        onPublishRelease(summary);
        setConfigSummary('');
        toast.info('离线演示模式：已新增配置版本记录');
      }
    } catch (err) {
      toast.error(`发布失败：${formatApiError(err, '配置校验未通过')}`);
    } finally {
      setPublishingRelease(false);
    }
  };

  const runnableUploadCount = useMemo(
    () =>
      uploadQueue.filter(
        (item) => item.precheckStatus === 'ready' || item.precheckStatus === 'vision_required',
      ).length,
    [uploadQueue],
  );

  const selectedDirLabel =
    selectedDirId === 'all'
      ? '全部文档'
      : selectedDirId === UNASSIGNED_DIR_ID
        ? '未分组文档'
        : (flatDirs.find((d) => d.id === selectedDirId)?.name ?? '全部文档');

  const renderDirNode = (dir: DirectoryNode, depth: number, closeOnSelect: boolean) => {
    const query = dirSearch.trim().toLowerCase();
    if (query && !directoryMatchesQuery(dir, query)) return null;
    const isExpanded = query ? true : (expandedIds[dir.id] ?? depth < 2);
    const active = selectedDirId === dir.id;
    const hasChildren = Boolean(dir.children && dir.children.length > 0);
    return (
      <div key={dir.id} className="flex flex-col gap-0.5">
        <div
          className={cn(
            'group flex h-8.5 items-center gap-1 rounded-lg px-1.5 transition-colors',
            active
              ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
              : depth > 0
                ? 'text-muted-foreground hover:bg-muted hover:text-foreground'
                : 'text-foreground hover:bg-muted',
          )}
        >
          {hasChildren ? (
            <button
              type="button"
              aria-label={isExpanded ? `收起 ${dir.name}` : `展开 ${dir.name}`}
              onClick={() => setExpandedIds((prev) => ({ ...prev, [dir.id]: !isExpanded }))}
              className="inline-flex size-5 shrink-0 cursor-pointer items-center justify-center text-muted-foreground"
            >
              {isExpanded ? (
                <ChevronDown className="size-3" />
              ) : (
                <ChevronRight className="size-3" />
              )}
            </button>
          ) : (
            <span className="inline-flex size-5 shrink-0" aria-hidden="true" />
          )}
          <button
            type="button"
            onClick={() => {
              setSelectedDirId(dir.id);
              resetToFirstPage();
              if (closeOnSelect) setMobileDirSheetOpen(false);
            }}
            className="flex min-w-0 flex-1 cursor-pointer items-center gap-2 text-left text-ui"
          >
            {hasChildren && isExpanded ? (
              <FolderOpen className="size-3.5 shrink-0" />
            ) : (
              <Folder className="size-3.5 shrink-0" />
            )}
            <span className="truncate">{dir.name}</span>
          </button>
          <span className="pr-0.5 text-xs text-muted-foreground tabular-nums">
            {dirDocCount[dir.id] ?? 0}
          </span>
          <button
            type="button"
            aria-label={`编辑目录 ${dir.name}`}
            onClick={() => {
              if (closeOnSelect) setMobileDirSheetOpen(false);
              openEditDir(dir);
            }}
            className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm text-muted-foreground opacity-100 hover:text-foreground focus-visible:opacity-100 md:opacity-0 md:group-focus-within:opacity-100 md:group-hover:opacity-100"
          >
            <Pencil className="size-3" />
          </button>
          {onDeleteDirectory && (
            <button
              type="button"
              aria-label={`删除目录 ${dir.name}`}
              onClick={() => {
                if (closeOnSelect) setMobileDirSheetOpen(false);
                void confirmDialog({
                  title: '删除目录',
                  description: `确定要删除目录“${dir.name}”吗？目录下已有文档将移入未分组或请先转移文档。`,
                  confirmText: '确认删除',
                  destructive: true,
                  onConfirm: async () => {
                    const ok = await onDeleteDirectory(dir.id);
                    if (ok !== false && selectedDirId === dir.id) {
                      setSelectedDirId('all');
                    }
                  },
                });
              }}
              className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm text-muted-foreground opacity-100 hover:text-destructive focus-visible:opacity-100 md:opacity-0 md:group-focus-within:opacity-100 md:group-hover:opacity-100"
            >
              <Trash2 className="size-3" />
            </button>
          )}
        </div>
        {isExpanded && hasChildren && (
          <div className="flex flex-col gap-0.5 pl-4">
            {dir.children!.map((child) => renderDirNode(child, depth + 1, closeOnSelect))}
          </div>
        )}
      </div>
    );
  };

  const renderDirectoryTreeContent = (closeOnSelect: boolean) => (
    <>
      <div className="flex min-h-0 flex-1 flex-col gap-3">
        <div className="flex items-center justify-between px-1">
          <span className="text-ui font-semibold text-foreground">知识库目录</span>
          <Button
            variant="link"
            size="xs"
            onClick={() => {
              if (closeOnSelect) setMobileDirSheetOpen(false);
              openCreateDir();
            }}
            className="h-auto gap-1 p-0"
          >
            <FolderPlus className="size-3.5" />
            创建
          </Button>
        </div>
        <SearchInput value={dirSearch} onChange={setDirSearch} placeholder="筛选目录..." />

        <div className="flex flex-1 flex-col gap-0.5 overflow-y-auto overscroll-contain pr-0.5">
          <button
            type="button"
            onClick={() => {
              setSelectedDirId('all');
              resetToFirstPage();
              if (closeOnSelect) setMobileDirSheetOpen(false);
            }}
            className={cn(
              'flex h-8.5 cursor-pointer items-center justify-between rounded-lg px-2.5 text-ui transition-colors',
              selectedDirId === 'all'
                ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
                : 'text-foreground hover:bg-muted',
            )}
          >
            <span className="flex items-center gap-2 truncate">
              <Folder className="size-3.5 shrink-0" />
              全部文档
            </span>
            <span className="text-xs text-muted-foreground tabular-nums">{kbDocs.length}</span>
          </button>

          {unassignedCount > 0 && (
            <button
              type="button"
              onClick={() => {
                setSelectedDirId(UNASSIGNED_DIR_ID);
                resetToFirstPage();
                if (closeOnSelect) setMobileDirSheetOpen(false);
              }}
              className={cn(
                'flex h-8.5 cursor-pointer items-center justify-between rounded-lg px-2.5 text-ui transition-colors',
                selectedDirId === UNASSIGNED_DIR_ID
                  ? 'bg-[var(--nw-nav-active-bg)] font-medium text-[var(--nw-type-accent)]'
                  : 'text-muted-foreground hover:bg-muted hover:text-foreground',
              )}
            >
              <span className="flex items-center gap-2 truncate">
                <Folder className="size-3.5 shrink-0 opacity-70" />
                未分组文档
              </span>
              <span className="text-xs text-muted-foreground tabular-nums">{unassignedCount}</span>
            </button>
          )}

          {kbDirs.map((dir) => renderDirNode(dir, 0, closeOnSelect))}
        </div>
      </div>

      <div className="flex items-center justify-between border-t border-border px-1 pt-3 text-xs text-muted-foreground">
        <span>{kb.storageLabel}</span>
        <HardDrive className="size-3.5 text-[var(--nw-folder)]" />
      </div>
    </>
  );

  const hasActiveFilters =
    Boolean(docSearch.trim()) ||
    statusFilter !== 'all' ||
    formatFilter !== 'all' ||
    selectedDirId !== 'all';

  const clearDocFilters = () => {
    setDocSearch('');
    setStatusFilter('all');
    setFormatFilter('all');
    setSelectedDirId('all');
    resetToFirstPage();
  };

  return (
    <div className="flex min-h-0 flex-1 overflow-hidden">
      {activeTab === 'config' ? (
        <div className="flex flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-3.5 py-4 sm:px-6 sm:py-5">
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 sm:gap-3.5 lg:grid-cols-4">
            {[
              {
                label: '当前配置版本',
                value: kb.configVersion.replace('配置 ', ''),
                tone: 'text-primary',
              },
              { label: '索引版本', value: kb.indexVersion, tone: 'text-foreground' },
              { label: '默认检索', value: kb.defaultProfile, tone: 'text-foreground' },
              {
                label: '生效策略',
                value: kb.effectivePolicy,
                tone: 'text-[var(--nw-success)]',
                small: true,
              },
            ].map((c) => (
              <div
                key={c.label}
                className="flex flex-col gap-1 rounded-xl border border-border bg-card px-4.5 py-4"
              >
                <span className="text-xs font-medium text-muted-foreground">{c.label}</span>
                <span
                  className={cn(
                    'font-semibold',
                    c.small ? 'text-sm' : 'text-xl tabular-nums',
                    c.tone,
                  )}
                >
                  {c.value}
                </span>
              </div>
            ))}
          </div>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-[minmax(0,1fr)_380px]">
            <section className="overflow-hidden rounded-xl border border-border bg-card">
              <div className="flex items-center justify-between border-b border-border px-5 py-3.5">
                <h2 className="text-sm font-semibold text-foreground">文档解析规则</h2>
                <Button
                  variant="link"
                  size="xs"
                  loading={validatingPipeline}
                  className="h-auto p-0"
                  onClick={() => void handleValidatePipeline()}
                >
                  校验解析模板
                </Button>
              </div>
              <div className="overflow-x-auto">
                <table className="w-full min-w-[520px] border-collapse">
                  <thead>
                    <tr className="h-10 border-b border-border bg-[var(--nw-surface-muted)] text-left">
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        文件格式
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        解析方式
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        规则说明
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {[
                      {
                        fmt: 'PDF 文档',
                        mode: '深度版面识别',
                        tone: 'info' as const,
                        desc: '自动检测文字层与扫描页，精准还原标题与表格',
                      },
                      {
                        fmt: 'OFD 签章',
                        mode: 'OFD 专用解析',
                        tone: 'info' as const,
                        desc: '提取版面与电子签章信息',
                      },
                      {
                        fmt: 'Excel 与 CSV',
                        mode: '表格结构化解析',
                        tone: 'success' as const,
                        desc: '保留多级表头与单位，支持精确筛选汇总',
                      },
                      {
                        fmt: 'Word 与 Markdown',
                        mode: '原生结构解析',
                        tone: 'info' as const,
                        desc: '保持章节大纲结构与条款引用关系',
                      },
                    ].map((r) => (
                      <tr
                        key={r.fmt}
                        className="h-12 border-b border-[var(--nw-border-subtle)] last:border-b-0"
                      >
                        <td className="px-4 text-ui font-medium whitespace-nowrap text-foreground">
                          {r.fmt}
                        </td>
                        <td className="px-4 whitespace-nowrap">
                          <StatusBadge tone={r.tone}>{r.mode}</StatusBadge>
                        </td>
                        <td className="px-4 text-xs text-muted-foreground">{r.desc}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {pipelineCheckResult && (
                <div className="border-t border-border p-3">
                  <Alert variant={pipelineCheckResult.ok ? 'success' : 'destructive'}>
                    <AlertDescription>{pipelineCheckResult.message}</AlertDescription>
                  </Alert>
                </div>
              )}
            </section>

            <section className="flex flex-col gap-3 rounded-xl border border-border bg-card p-5">
              <h2 className="text-sm font-semibold text-foreground">检索与索引设置</h2>
              {[
                ['默认召回', '混合检索（关键词与语义结合）'],
                ['排除策略', '自动屏蔽已废止版本并置顶最新修订单'],
                ['向量模型', kb.embeddingModel],
                ['分词词典', '企业通用词库与文档自动发现词表'],
              ].map(([k, v]) => (
                <div
                  key={k}
                  className="flex items-start justify-between gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2.5"
                >
                  <span className="shrink-0 text-xs text-muted-foreground">{k}</span>
                  <span className="text-right text-xs font-medium text-foreground">{v}</span>
                </div>
              ))}
              <FormField id="release-summary-input" label="发布变更说明" required className="pt-2">
                <Input
                  id="release-summary-input"
                  value={configSummary}
                  onChange={(e) => setConfigSummary(e.target.value)}
                  placeholder="例如：优化企业文档混合检索与表格直查规则"
                  className="h-8 text-ui"
                />
              </FormField>
              <div className="grid grid-cols-2 gap-2">
                <Button
                  variant="outline"
                  size="sm"
                  loading={previewingRelease}
                  disabled={publishingRelease}
                  onClick={() => void handlePreviewRelease()}
                >
                  预演变更
                </Button>
                <Button
                  size="sm"
                  loading={publishingRelease}
                  disabled={previewingRelease || !configSummary.trim()}
                  onClick={() => void handlePublishConfig()}
                >
                  发布新配置
                </Button>
              </div>
            </section>
          </div>

          <section className="overflow-hidden rounded-xl border border-border bg-card">
            <div className="border-b border-border px-4 py-3.5 sm:px-5">
              <h2 className="text-sm font-semibold text-foreground">配置变更与回滚记录</h2>
            </div>
            {releaseHistory.length === 0 ? (
              <EmptyState
                compact
                title="暂无配置发布记录"
                description="填写变更说明并点击「发布新配置」后，此处将记录版本历史。"
              />
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full min-w-[620px] border-collapse">
                  <thead>
                    <tr className="h-10 border-b border-border bg-[var(--nw-surface-muted)] text-left">
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        配置版本
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        索引版本
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        变更内容
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        状态
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        发布时间
                      </th>
                      <th scope="col" className="px-4 text-xs font-semibold text-muted-foreground">
                        操作
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {releaseHistory.map((row) => (
                      <tr
                        key={row.releaseCode}
                        className="h-11 border-b border-[var(--nw-border-subtle)] last:border-b-0"
                      >
                        <td className="px-4 font-mono text-ui font-medium text-[var(--nw-type-accent)]">
                          {row.releaseCode}
                        </td>
                        <td className="px-4 text-xs text-muted-foreground">{row.indexVersion}</td>
                        <td className="px-4 text-ui text-foreground">{row.summary}</td>
                        <td className="px-4 whitespace-nowrap">
                          <StatusBadge
                            tone={
                              row.status === 'active'
                                ? 'success'
                                : row.status === 'rollbackable'
                                  ? 'info'
                                  : 'neutral'
                            }
                          >
                            {row.status === 'active'
                              ? '当前生效'
                              : row.status === 'rollbackable'
                                ? '可回滚'
                                : '已归档'}
                          </StatusBadge>
                        </td>
                        <td className="px-4 text-xs whitespace-nowrap text-muted-foreground tabular-nums">
                          {row.publishedAt}
                        </td>
                        <td className="px-4 whitespace-nowrap">
                          <div className="flex items-center gap-3">
                            <Button
                              variant="link"
                              size="xs"
                              className="h-auto p-0"
                              onClick={() => setReleaseDetail(row)}
                            >
                              详情
                            </Button>
                            {row.status === 'rollbackable' && (
                              <Button
                                variant="link"
                                size="xs"
                                className="h-auto p-0 text-muted-foreground"
                                onClick={() => {
                                  void confirmDialog({
                                    title: `确认回滚至 ${row.releaseCode}`,
                                    description: `回滚后知识库将恢复使用“${row.releaseCode}”的解析与检索配置。`,
                                    confirmText: '确认回滚',
                                    destructive: true,
                                    onConfirm: () => onRollbackRelease(row.releaseCode),
                                  });
                                }}
                              >
                                回滚
                              </Button>
                            )}
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </div>
      ) : (
        <>
          <aside className="hidden w-[264px] shrink-0 flex-col justify-between overflow-hidden border-r border-border bg-card px-3 py-3.5 lg:flex">
            {renderDirectoryTreeContent(false)}
          </aside>

          <Sheet side="left" open={mobileDirSheetOpen} onOpenChange={setMobileDirSheetOpen}>
            <SheetContent className="w-[min(300px,86dvw)] p-0 sm:max-w-[300px]">
              <SheetHeader className="py-3">
                <SheetTitle>知识库目录</SheetTitle>
                <SheetDescription className="sr-only">按目录筛选知识库文档</SheetDescription>
              </SheetHeader>
              <div className="flex flex-1 flex-col justify-between overflow-hidden bg-card px-3 py-3.5">
                {renderDirectoryTreeContent(true)}
              </div>
            </SheetContent>
          </Sheet>

          <div className="flex min-w-0 flex-1 flex-col gap-3.5 overflow-y-auto overscroll-contain px-3.5 py-3.5 sm:px-6 sm:py-4">
            <div className="flex flex-wrap items-center gap-2 sm:gap-2.5">
              <button
                type="button"
                onClick={() => setMobileDirSheetOpen(true)}
                aria-label="打开知识库目录筛选"
                className="inline-flex h-8 max-w-[160px] cursor-pointer items-center gap-1.5 rounded-lg border border-[var(--nw-border-strong)] bg-card px-2.5 text-xs font-medium text-foreground lg:hidden"
              >
                <Folder className="size-3.5 shrink-0 text-primary" />
                <span className="truncate">{selectedDirLabel}</span>
              </button>
              <SearchInput
                value={docSearch}
                onChange={(next) => {
                  setDocSearch(next);
                  resetToFirstPage();
                }}
                placeholder="搜索文件名、标准文号..."
                className="w-full sm:w-[260px]"
              />
              <SegmentedControl
                value={statusFilter}
                onChange={(next) => {
                  setStatusFilter(next);
                  resetToFirstPage();
                }}
                size="sm"
                aria-label="按文档状态筛选"
                className="no-scrollbar max-w-full overflow-x-auto"
                options={[
                  { value: 'all', label: '全部' },
                  { value: 'ready', label: '已就绪' },
                  { value: 'parsing', label: '解析中' },
                  { value: 'failed', label: '异常' },
                  { value: 'abolished', label: '已废止' },
                ]}
              />
              <Select
                value={formatFilter}
                items={FORMAT_OPTIONS}
                onValueChange={(next) => {
                  if (typeof next === 'string') {
                    setFormatFilter(next);
                    resetToFirstPage();
                  }
                }}
              >
                <SelectTrigger size="sm" aria-label="按格式筛选" className="min-w-28">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {FORMAT_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            {!isTabletUp ? (
              <div className="flex flex-col gap-2.5">
                {table.getRowModel().rows.length === 0 ? (
                  <div className="rounded-xl border border-border bg-card px-4 py-6">
                    <EmptyState
                      compact
                      title="暂无符合条件的文档"
                      description={
                        hasActiveFilters
                          ? '可清空当前筛选条件，或点击右上角上传新文档。'
                          : '点击右上角「上传文档」添加第一份资料。'
                      }
                      action={
                        hasActiveFilters ? (
                          <Button variant="outline" size="sm" onClick={clearDocFilters}>
                            清空筛选
                          </Button>
                        ) : undefined
                      }
                    />
                  </div>
                ) : (
                  table.getRowModel().rows.map((row) => {
                    const doc = row.original;
                    const {
                      hasLive,
                      latestRunStatus,
                      isRunning,
                      isQueued,
                      isFailed,
                      isDegraded,
                      failReason,
                      pct,
                    } = getDocStateMeta(doc);
                    const isParsing = isRunning || isQueued;
                    const showStdCode = !isSyntheticStdCode(doc.stdCode);
                    const statusBadge =
                      doc.lifecycleStatus === 'ABOLISHED'
                        ? getLifecycleStatusDisplay('ABOLISHED')
                        : hasLive
                          ? {
                              label: isDegraded ? '降级可检索' : '可检索',
                              tone: (isDegraded ? 'warning' : 'success') as 'warning' | 'success',
                            }
                          : getIngestStatusDisplay(
                              isDegraded ? 'COMPLETED_WITH_DEGRADATION' : latestRunStatus,
                            );
                    return (
                      <article
                        key={doc.docUid}
                        className="flex flex-col gap-2.5 rounded-xl border border-border bg-card p-3.5"
                      >
                        <div className="flex items-start gap-2.5">
                          <FileTypeIcon ext={doc.fileExt} />
                          <div className="min-w-0 flex-1">
                            <button
                              type="button"
                              onClick={() => onViewDocument(doc)}
                              className="cursor-pointer text-left text-ui leading-snug font-semibold break-words text-foreground"
                            >
                              {doc.title}
                            </button>
                            <div className="mt-1 flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground">
                              {showStdCode && (
                                <>
                                  <span className="font-mono">{doc.stdCode}</span>
                                  <span aria-hidden="true">·</span>
                                </>
                              )}
                              <span className="tabular-nums">
                                {doc.pageCount} 页 · {doc.chunkCount} 切片
                              </span>
                            </div>
                          </div>
                        </div>

                        <div className="flex flex-wrap items-center gap-1.5">
                          <StatusBadge tone={statusBadge.tone} dense>
                            {!hasLive && isParsing && doc.currentStage
                              ? formatStageLabel(doc.currentStage)
                              : statusBadge.label}
                          </StatusBadge>
                          {hasLive && isParsing && (
                            <StatusBadge tone="info" dense>
                              新版更新中 {pct}%
                            </StatusBadge>
                          )}
                          {hasLive && isFailed && (
                            <StatusBadge tone="danger" dense>
                              新版解析失败
                            </StatusBadge>
                          )}
                          {doc.tableCount > 0 && (
                            <StatusBadge tone="neutral" dense>
                              {doc.tableCount} 表格
                            </StatusBadge>
                          )}
                          <span
                            className="ml-auto text-[11px] text-muted-foreground tabular-nums"
                            title={formatDateTimeTitle(doc.updatedAt)}
                          >
                            {formatRelativeTime(doc.updatedAt)}
                          </span>
                        </div>

                        {isParsing && <Progress value={pct} aria-label={`${doc.title} 解析进度`} />}

                        {isFailed && (
                          <p className="text-xs break-words text-destructive">
                            {hasLive ? `原版可用 · ${failReason}` : failReason}
                          </p>
                        )}

                        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--nw-border-subtle)] pt-2">
                          <div className="flex items-center gap-2">
                            <Button size="sm" onClick={() => onViewDocument(doc)}>
                              查看
                            </Button>
                            <Button
                              variant="outline"
                              size="sm"
                              onClick={() => {
                                setTagDialogDoc(doc);
                                setEditingDocTags(doc.tags);
                                setTagDialogOpen(true);
                              }}
                            >
                              标签
                            </Button>
                          </div>
                          <div className="flex items-center gap-2">
                            {isParsing && doc.runUid ? (
                              <Button
                                variant="link"
                                size="xs"
                                className="h-auto p-0 text-destructive"
                                onClick={() => {
                                  void confirmDialog({
                                    title: '取消本次解析',
                                    description: `确定要取消“${doc.title}”当前正在执行的解析任务吗？`,
                                    confirmText: '取消解析',
                                    cancelText: '继续解析',
                                    destructive: true,
                                    onConfirm: () => onCancelRun(doc.docUid, doc.runUid!),
                                  });
                                }}
                              >
                                取消解析
                              </Button>
                            ) : isFailed && doc.retryable !== false ? (
                              <Button
                                variant="link"
                                size="xs"
                                className="h-auto p-0"
                                onClick={() => onReparseDocument(doc.docUid)}
                              >
                                重试解析
                              </Button>
                            ) : (
                              <Button
                                variant="link"
                                size="xs"
                                className="h-auto p-0"
                                onClick={() => onReparseDocument(doc.docUid)}
                              >
                                重新解析
                              </Button>
                            )}
                            <Button
                              variant="link"
                              size="xs"
                              className="h-auto p-0 text-destructive"
                              onClick={() => {
                                void confirmDialog({
                                  title: '删除文档',
                                  description: `删除后“${doc.title}”及其解析内容、表格和检索索引将被移除，且无法恢复。`,
                                  confirmText: '确认删除',
                                  destructive: true,
                                  onConfirm: () => onDeleteDocument(doc.docUid),
                                });
                              }}
                            >
                              删除
                            </Button>
                          </div>
                        </div>
                      </article>
                    );
                  })
                )}
              </div>
            ) : (
              <div
                ref={docTableScrollRef}
                tabIndex={0}
                role="region"
                aria-label="知识库文档列表"
                className="max-h-[680px] overflow-auto overscroll-contain rounded-xl border border-border bg-card"
              >
                <table className="w-full border-collapse">
                  <thead>
                    {table.getHeaderGroups().map((hg) => (
                      <tr
                        key={hg.id}
                        className="sticky top-0 z-10 h-10 border-b border-border bg-[var(--nw-surface-muted)] text-left"
                      >
                        {hg.headers.map((header) => (
                          <th
                            key={header.id}
                            scope="col"
                            className="px-4 text-xs font-semibold whitespace-nowrap text-muted-foreground"
                          >
                            {flexRender(header.column.columnDef.header, header.getContext())}
                          </th>
                        ))}
                      </tr>
                    ))}
                  </thead>
                  <tbody>
                    {tableRows.length === 0 ? (
                      <tr>
                        <td colSpan={columns.length} className="p-0">
                          <EmptyState
                            compact
                            title="暂无符合条件的文档"
                            description={
                              hasActiveFilters
                                ? '可清空当前筛选条件，或点击右上角上传新文档。'
                                : '点击右上角「上传文档」添加第一份资料。'
                            }
                            action={
                              hasActiveFilters ? (
                                <Button variant="outline" size="sm" onClick={clearDocFilters}>
                                  清空筛选
                                </Button>
                              ) : undefined
                            }
                          />
                        </td>
                      </tr>
                    ) : (
                      <>
                        {docPaddingTop > 0 && (
                          <tr aria-hidden="true">
                            <td
                              colSpan={columns.length}
                              style={{ height: `${docPaddingTop}px`, padding: 0 }}
                            />
                          </tr>
                        )}
                        {virtualDocRows.map((vRow) => {
                          const row = tableRows[vRow.index];
                          return (
                            <tr
                              key={row.id}
                              className="h-[62px] border-b border-[var(--nw-border-subtle)] transition-colors last:border-b-0 hover:bg-[var(--nw-surface-muted)]"
                            >
                              {row.getVisibleCells().map((cell) => (
                                <td key={cell.id} className="px-4 align-middle">
                                  {flexRender(cell.column.columnDef.cell, cell.getContext())}
                                </td>
                              ))}
                            </tr>
                          );
                        })}
                        {docPaddingBottom > 0 && (
                          <tr aria-hidden="true">
                            <td
                              colSpan={columns.length}
                              style={{ height: `${docPaddingBottom}px`, padding: 0 }}
                            />
                          </tr>
                        )}
                      </>
                    )}
                  </tbody>
                </table>
              </div>
            )}

            <PaginationBar
              current={effectivePagination.pageIndex + 1}
              pageSize={effectivePagination.pageSize}
              total={filteredDocs.length}
              summary={`共 ${filteredDocs.length} 份`}
              size="sm"
              className="pt-1"
              onChange={(page, pageSize) =>
                setPagination({ pageIndex: Math.max(0, page - 1), pageSize })
              }
            />
          </div>
        </>
      )}

      <Sheet
        open={uploadOpen}
        onOpenChange={(open) => {
          if (!submittingUpload) onUploadOpenChange(open);
        }}
      >
        <SheetContent className="sm:max-w-[580px]">
          <SheetHeader>
            <SheetTitle>上传文档</SheetTitle>
            <SheetDescription>
              选择本地文件并指定归属目录与标签，提交后将自动排队解析。
            </SheetDescription>
          </SheetHeader>
          <div className="flex flex-1 flex-col gap-4 overflow-y-auto overscroll-contain px-6 py-5">
            <div className="flex flex-col gap-1.5">
              <span className="text-xs font-medium text-muted-foreground">目标目录</span>
              <Select
                value={uploadTargetDirId}
                items={[
                  { value: '', label: '根目录（未分组）' },
                  ...flatDirs.map((d) => ({ value: d.id, label: d.name })),
                ]}
                onValueChange={(next) => {
                  if (typeof next === 'string') setUploadTargetDirId(next);
                }}
              >
                <SelectTrigger aria-label="目标目录" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="">根目录（未分组）</SelectItem>
                  {flatDirs.map((d) => (
                    <SelectItem key={d.id} value={d.id}>
                      {d.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <TagPicker
              inheritedTags={flatDirs.find((d) => d.id === uploadTargetDirId)?.defaultTags ?? []}
              selectedTags={uploadExtraTags}
              onChange={setUploadExtraTags}
              groups={TAG_GROUPS}
              placeholder="补充上传文档业务标签..."
            />

            <div
              onClick={() => fileInputRef.current?.click()}
              onDragOver={(e) => {
                e.preventDefault();
                if (!submittingUpload) setIsDraggingFiles(true);
              }}
              onDragLeave={() => setIsDraggingFiles(false)}
              onDrop={(e) => {
                e.preventDefault();
                setIsDraggingFiles(false);
                if (!submittingUpload) handleFileSelected(e.dataTransfer.files);
              }}
              role="button"
              tabIndex={0}
              onKeyDown={(e) => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  fileInputRef.current?.click();
                }
              }}
              className={cn(
                'flex cursor-pointer flex-col items-center gap-2 rounded-xl border border-dashed px-4 py-7 text-center transition-colors',
                isDraggingFiles
                  ? 'border-primary bg-[var(--nw-primary-subtle)]'
                  : 'border-[var(--nw-border-strong)] bg-[var(--nw-surface-muted)] hover:bg-[var(--nw-primary-subtle)]',
              )}
            >
              <span className="inline-flex size-10 items-center justify-center rounded-full bg-[var(--nw-primary-subtle)] text-primary">
                <Upload className="size-4" />
              </span>
              <span className="text-ui font-semibold text-foreground">
                点击或拖拽文件到此处加入队列
              </span>
              <span className="text-xs text-muted-foreground">
                支持 PDF、OFD、DOCX、XLSX、Markdown、TXT，单文件上限{' '}
                {formatBytes(effectiveMaxUploadBytes)}
              </span>
            </div>
            <input
              ref={fileInputRef}
              type="file"
              multiple
              accept={acceptFileTypes}
              disabled={submittingUpload}
              className="hidden"
              onClick={(e) => e.stopPropagation()}
              onChange={(e) => {
                const selected = e.currentTarget.files ? Array.from(e.currentTarget.files) : [];
                e.currentTarget.value = '';
                handleFileSelected(selected);
              }}
            />

            <div className="flex flex-col gap-2">
              <div className="flex items-center justify-between">
                <span className="text-xs font-medium text-muted-foreground">待入库队列</span>
                {uploadQueue.length > 0 && (
                  <Button
                    variant="link"
                    size="xs"
                    disabled={submittingUpload}
                    className="h-auto p-0 text-muted-foreground"
                    onClick={() => {
                      setUploadQueue([]);
                      setQueuePage(0);
                    }}
                  >
                    清空队列
                  </Button>
                )}
              </div>
              {uploadQueue.length === 0 ? (
                <EmptyState
                  compact
                  className="rounded-xl border border-border bg-card py-6"
                  title="队列为空"
                  description="请选择或拖入需要上传的文档。"
                />
              ) : (
                <>
                  {queuePages > 1 && (
                    <PaginationBar
                      current={currentPage + 1}
                      pageSize={QUEUE_PAGE_SIZE}
                      total={uploadQueue.length}
                      size="sm"
                      onChange={(p) => setQueuePage(Math.max(0, p - 1))}
                    />
                  )}
                  {visibleUploads.map((item) => (
                    <div
                      key={item.id}
                      className={cn(
                        'flex flex-col gap-1.5 rounded-xl border bg-card p-3',
                        item.uploadState === 'unknown_result'
                          ? 'border-[var(--nw-warning-border)]'
                          : item.uploadError
                            ? 'border-[var(--nw-error-border)]'
                            : 'border-border',
                      )}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="truncate text-ui font-medium text-foreground">
                          {item.fileName}
                        </span>
                        <StatusBadge
                          tone={
                            item.uploadError
                              ? item.uploadState === 'unknown_result'
                                ? 'warning'
                                : 'danger'
                              : item.uploadState === 'accepted'
                                ? 'success'
                                : 'neutral'
                          }
                        >
                          {item.uploadState === 'unknown_result'
                            ? '结果未知'
                            : item.uploadError
                              ? '上传失败'
                              : item.uploadState === 'accepted'
                                ? '已受理'
                                : item.uploadState === 'uploading'
                                  ? '传输中'
                                  : item.precheckStatus === 'vision_required'
                                    ? '需视觉解析'
                                    : '待上传'}
                        </StatusBadge>
                      </div>
                      <div className="flex items-center justify-between gap-2 text-xs text-muted-foreground">
                        <span
                          className={cn(
                            'truncate',
                            item.uploadState === 'unknown_result'
                              ? 'text-[var(--nw-warning-strong)]'
                              : item.uploadError && 'text-destructive',
                          )}
                          title={item.uploadError || item.precheckDetail}
                        >
                          {item.uploadError ||
                            (item.uploadState === 'accepted' || item.uploadState === 'uploading'
                              ? item.batchUid
                                ? '批量入库'
                                : '即时入库'
                              : item.precheckDetail)}
                        </span>
                        <div className="flex shrink-0 items-center gap-2 tabular-nums">
                          <span>{formatBytes(item.sizeBytes)}</span>
                          <Button
                            variant="link"
                            size="xs"
                            className="h-auto p-0 text-muted-foreground"
                            disabled={submittingUpload}
                            onClick={() =>
                              setUploadQueue((prev) => prev.filter((q) => q.id !== item.id))
                            }
                          >
                            移除
                          </Button>
                        </div>
                      </div>
                    </div>
                  ))}
                </>
              )}
            </div>

            <div className="flex flex-col gap-1.5 border-t border-border pt-3">
              <span className="text-xs font-medium text-muted-foreground">扫描文档处理策略</span>
              <Select
                value={visionPolicy}
                items={VISION_POLICY_OPTIONS}
                onValueChange={(v) => {
                  if (v === 'strict' || v === 'allow_partial') setVisionPolicy(v);
                }}
              >
                <SelectTrigger aria-label="扫描文档处理策略" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {VISION_POLICY_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>
          <SheetFooter className="justify-between">
            <span className="text-xs text-muted-foreground tabular-nums">
              {progress
                ? `已处理 ${progress.processed}/${progress.total} 失败 ${progress.failed}`
                : `队列共 ${uploadQueue.length} 项`}
            </span>
            <div className="flex items-center gap-2">
              <Button
                variant="outline"
                size="sm"
                disabled={submittingUpload}
                onClick={() => onUploadOpenChange(false)}
              >
                取消
              </Button>
              <Button
                size="sm"
                loading={submittingUpload}
                disabled={runnableUploadCount === 0 && !submittingUpload}
                onClick={() => void handleSubmitUpload()}
              >
                {submittingUpload ? '正在上传...' : '开始上传与预检'}
              </Button>
            </div>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      <Dialog open={dirDialogOpen} onOpenChange={setDirDialogOpen}>
        <DialogContent className="sm:max-w-[500px]">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              void handleDirSave();
            }}
            className="flex flex-col gap-4"
          >
            <DialogHeader>
              <DialogTitle>{editingDir ? '编辑目录' : '新建目录'}</DialogTitle>
              <DialogDescription>
                目录下的默认业务标签会自动继承给归属该目录的文档。
              </DialogDescription>
            </DialogHeader>
            <div className="flex flex-col gap-4">
              <div className="flex flex-col gap-1.5">
                <span className="text-xs font-medium text-muted-foreground">上级目录</span>
                <Select
                  value={dirParentId}
                  items={[
                    { value: 'root', label: '无（设为一级目录）' },
                    ...flatDirs
                      .filter((d) => d.id !== editingDir?.id)
                      .map((d) => ({ value: d.id, label: d.name })),
                  ]}
                  onValueChange={(next) => {
                    if (typeof next === 'string') setDirParentId(next);
                  }}
                >
                  <SelectTrigger aria-label="上级目录" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="root">无（设为一级目录）</SelectItem>
                    {flatDirs
                      .filter((d) => d.id !== editingDir?.id)
                      .map((d) => (
                        <SelectItem key={d.id} value={d.id}>
                          {d.name}
                        </SelectItem>
                      ))}
                  </SelectContent>
                </Select>
              </div>
              <FormField id="dir-name-input" label="目录名称" required>
                <Input
                  id="dir-name-input"
                  value={dirName}
                  onChange={(e) => setDirName(e.target.value)}
                  placeholder="例如：数据合规规范"
                />
              </FormField>
              <TagPicker
                selectedTags={dirTags}
                onChange={setDirTags}
                groups={TAG_GROUPS}
                placeholder="搜索既有标签或输入新标签..."
              />
            </div>
            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={savingDir}
                onClick={() => setDirDialogOpen(false)}
              >
                取消
              </Button>
              <Button type="submit" size="sm" loading={savingDir}>
                {editingDir ? '保存修改' : '创建目录'}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      <Dialog open={tagDialogOpen} onOpenChange={setTagDialogOpen}>
        <DialogContent className="sm:max-w-[500px]">
          <DialogHeader>
            <DialogTitle>编辑文档业务标签</DialogTitle>
            <DialogDescription>继承自目录的标签需在所属目录中修改。</DialogDescription>
          </DialogHeader>
          {tagDialogDoc && (
            <div className="flex flex-col gap-4">
              <div className="flex items-center gap-3 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3">
                <FileTypeIcon ext={tagDialogDoc.fileExt} compact />
                <div className="flex min-w-0 flex-col">
                  <span className="truncate text-ui font-medium text-foreground">
                    {tagDialogDoc.title}
                  </span>
                  <span className="truncate font-mono text-xs text-muted-foreground">
                    {tagDialogDoc.stdCode}
                  </span>
                </div>
              </div>
              <TagPicker
                inheritedTags={
                  flatDirs.find((d) => d.id === tagDialogDoc.directoryId)?.defaultTags ?? []
                }
                selectedTags={editingDocTags}
                onChange={setEditingDocTags}
                groups={TAG_GROUPS}
                onEditInherited={() => {
                  const parentDir = flatDirs.find((d) => d.id === tagDialogDoc.directoryId);
                  setTagDialogOpen(false);
                  if (parentDir) openEditDir(parentDir);
                }}
              />
            </div>
          )}
          <DialogFooter>
            <Button
              variant="outline"
              size="sm"
              disabled={savingTags}
              onClick={() => setTagDialogOpen(false)}
            >
              取消
            </Button>
            <Button size="sm" loading={savingTags} onClick={() => void handleSaveDocTags()}>
              保存标签
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog
        open={releaseDetail !== null}
        onOpenChange={(open) => !open && setReleaseDetail(null)}
      >
        <DialogContent className="sm:max-w-[480px]">
          <DialogHeader>
            <DialogTitle>配置版本详情</DialogTitle>
            <DialogDescription>查看该历史发布版本的变更信息与当前状态。</DialogDescription>
          </DialogHeader>
          {releaseDetail && (
            <InfoPanel
              items={[
                { key: 'code', label: '配置版本', value: releaseDetail.releaseCode },
                { key: 'index', label: '索引版本', value: releaseDetail.indexVersion },
                { key: 'summary', label: '变更说明', value: releaseDetail.summary },
                { key: 'time', label: '发布时间', value: releaseDetail.publishedAt },
                {
                  key: 'status',
                  label: '版本状态',
                  value:
                    releaseDetail.status === 'active'
                      ? '当前生效'
                      : releaseDetail.status === 'rollbackable'
                        ? '可回滚'
                        : '已归档',
                },
              ]}
            />
          )}
          <DialogFooter>
            <Button variant="outline" size="sm" onClick={() => setReleaseDetail(null)}>
              关闭
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
