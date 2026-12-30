import { useEffect, useMemo, useRef, useState } from 'react';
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
  ChevronLeft,
  ChevronRight,
  Folder,
  FolderOpen,
  FolderPlus,
  HardDrive,
  Pencil,
  Plus,
  Upload,
} from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { FileTypeIcon } from '@/components/ui/file-icon';
import { AppDialog, AppSheet } from '@/components/ui/overlays';
import { AppInput, AppProgress, AppSelect, AppSwitch, SearchInput } from '@/components/ui/controls';
import { TagPicker, type TagGroup } from '@/components/ui/tag-picker';
import { formatBytes, formatRelativeTime, cn } from '@/lib/utils';
import { formatApiError, isNetworkUncertainError, kbApi } from '@/lib/api-client';
import { breakpoints, useMinWidth } from '@/hooks/useMediaQuery';
import { useToast } from '@/components/ui/toast';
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
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-');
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
];

const VISION_POLICY_OPTIONS = [
  { value: 'strict', label: '严格拦截（推荐避免漏识扫描页）' },
  { value: 'allow_partial', label: '跳过扫描页并仅解析文字页' },
];

const INGEST_STAGE_LABELS: Record<string, string> = {
  queued: '排队等待解析',
  loading_source: '读取原件中',
  executing_pipeline: '版面解析与切块',
  persisting_bundle: '写入归档与索引',
  completed: '已完成',
  cancelled: '已中止',
};

function buildStableClientDocId(kbId: string, file: File): string {
  const safeName = file.name.replace(/\s+/g, '_').slice(0, 120);
  return `console:${kbId}:${safeName}:${file.size}:${file.lastModified}`.slice(0, 256);
}

function inferFileExt(name: string): FileExtKind {
  const lower = name.toLowerCase();
  if (lower.endsWith('.ofd')) return 'ofd';
  if (lower.endsWith('.xlsx') || lower.endsWith('.xls') || lower.endsWith('.csv')) return 'xlsx';
  if (lower.endsWith('.docx') || lower.endsWith('.doc')) return 'docx';
  if (lower.endsWith('.md')) return 'md';
  if (lower.endsWith('.txt')) return 'txt';
  return 'pdf';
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
  if (ext === 'docx') return 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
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
  onUpdateDocumentTags: (docUid: string, tags: string[]) => void;
  onSaveDirectory: (dir: { id?: string; parentId: string | null; name: string; defaultTags: string[] }) => void;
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
  onCancelRun,
  onReparseDocument,
  onDeleteDocument,
  onPublishRelease,
  onRollbackRelease,
}: KnowledgeBasePageProps) {
  const { pushToast } = useToast();
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const [selectedDirId, setSelectedDirId] = useState<string>('all');
  const [mobileDirSheetOpen, setMobileDirSheetOpen] = useState(false);
  const [dirSearch, setDirSearch] = useState('');
  const [expandedIds, setExpandedIds] = useState<Record<string, boolean>>({ 'dir-security': true, 'dir-data-gov': true });
  const [docSearch, setDocSearch] = useState('');
  const [statusFilter, setStatusFilter] = useState<'all' | 'ready' | 'parsing' | 'abolished'>('all');
  const [formatFilter, setFormatFilter] = useState('all');

  const [dirDialogOpen, setDirDialogOpen] = useState(false);
  const [editingDir, setEditingDir] = useState<DirectoryNode | null>(null);
  const [dirParentId, setDirParentId] = useState<string>('root');
  const [dirName, setDirName] = useState('');
  const [dirTags, setDirTags] = useState<string[]>([]);

  const [tagDialogDoc, setTagDialogDoc] = useState<DocumentRecord | null>(null);
  const [editingDocTags, setEditingDocTags] = useState<string[]>([]);

  const kbDirs = useMemo(() => directories.filter((d) => d.kbId === kb.kbId), [directories, kb.kbId]);
  const flatDirs = useMemo(() => flattenDirectories(kbDirs), [kbDirs]);
  const initialTargetDir = flatDirs[0]?.id ?? '';
  const [uploadTargetDirId, setUploadTargetDirId] = useState<string>(initialTargetDir);
  const [uploadExtraTags, setUploadExtraTags] = useState<string[]>(['内部受控']);
  const [visionPolicy, setVisionPolicy] = useState<'strict' | 'allow_partial'>('strict');
  const [autoExtractTags, setAutoExtractTags] = useState(true);
  const [queuePage, setQueuePage] = useState(0);
  const [progress, setProgress] = useState<{ processed: number; total: number; failed: number } | null>(null);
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
  const visibleUploads = uploadQueue.slice(currentPage * QUEUE_PAGE_SIZE, (currentPage + 1) * QUEUE_PAGE_SIZE);

  const [configSummary, setConfigSummary] = useState('优化企业文档混合检索与表格直查规则');
  const [pipelineCheckResult, setPipelineCheckResult] = useState<string>('');

  const kbDocs = useMemo(() => documents.filter((d) => d.kbId === kb.kbId), [documents, kb.kbId]);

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
    if (selectedDirId === 'all') return null;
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
      if (selectedDirSet && !selectedDirSet.has(doc.directoryId)) return false;
      if (
        statusFilter === 'ready' &&
        ((doc.ingestStatus !== 'COMPLETED' && doc.ingestStatus !== 'COMPLETED_WITH_DEGRADATION') ||
          doc.lifecycleStatus === 'ABOLISHED')
      ) {
        return false;
      }
      if (statusFilter === 'parsing' && doc.ingestStatus !== 'PROCESSING' && doc.ingestStatus !== 'QUEUED') return false;
      if (statusFilter === 'abolished' && doc.lifecycleStatus !== 'ABOLISHED') return false;
      if (formatFilter !== 'all' && doc.fileExt !== formatFilter) return false;
      if (trimmedQuery) {
        if (!doc.title.toLowerCase().includes(trimmedQuery) && !doc.stdCode.toLowerCase().includes(trimmedQuery)) return false;
      }
      return true;
    });
  }, [kbDocs, selectedDirSet, statusFilter, formatFilter, docSearch]);

  const columns = useMemo<ColumnDef<DocumentRecord>[]>(
    () => [
      {
        id: 'title',
        header: '文档名称与文号',
        cell: ({ row }) => {
          const doc = row.original;
          return (
            <div className="flex items-center gap-3 min-w-[260px] py-2">
              <FileTypeIcon ext={doc.fileExt} />
              <div className="flex flex-col gap-0.5 min-w-0">
                <button
                  type="button"
                  onClick={() => actionCallbacksRef.current.onViewDocument(doc)}
                  className="text-left text-[13px] font-medium text-nw-ink truncate [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-type-accent"
                  title={doc.title}
                >
                  {doc.title}
                </button>
                <div className="flex items-center gap-1.5 flex-wrap">
                  <span className="text-[11px] font-mono text-nw-muted tabular-nums">
                    {doc.stdCode}
                  </span>
                  <span className="text-[11px] text-nw-muted tabular-nums">{doc.pageCount} 页</span>
                  {doc.tags.slice(0, 2).map((t) => (
                    <AppBadge key={t} tone="info" dense>
                      {t}
                    </AppBadge>
                  ))}
                </div>
              </div>
            </div>
          );
        },
      },
      {
        id: 'version',
        header: '生效版本与构建',
        cell: ({ row }) => {
          const doc = row.original;
          const activeVer = doc.activeVersion ?? (doc.lifecycleStatus === 'ACTIVE' ? 1 : 0);
          const isVisible = doc.visible ?? (activeVer > 0 && doc.lifecycleStatus === 'ACTIVE');
          return (
            <div className="flex flex-col gap-1 items-start whitespace-nowrap">
              {doc.lifecycleStatus === 'ABOLISHED' ? (
                <AppBadge tone="neutral">v{activeVer || 1} 已废止 · 不可见</AppBadge>
              ) : isVisible && activeVer > 0 ? (
                <AppBadge tone={doc.amendmentNote ? 'warning' : 'success'}>
                  v{activeVer} {doc.amendmentNote ? '有修订' : '现行'} · 可读
                </AppBadge>
              ) : (
                <AppBadge tone="neutral">未生效 · 不可见</AppBadge>
              )}
              {doc.activeBuildUid && (
                <span className="text-[11px] font-mono text-nw-muted" title={`active_build_uid: ${doc.activeBuildUid}`}>
                  构建 {doc.activeBuildUid.slice(0, 8)}
                </span>
              )}
              {doc.amendmentNote && <span className="text-[11px] text-nw-muted">{doc.amendmentNote}</span>}
            </div>
          );
        },
      },
      {
        id: 'structure',
        header: '解析结构',
        cell: ({ row }) => {
          const doc = row.original;
          const latestRunStatus = doc.latestRun?.runStatus ?? doc.runStatus;
          if (doc.ingestStatus === 'PROCESSING' || latestRunStatus === 'RUNNING') {
            const pct = typeof doc.ingestProgress === 'number' ? doc.ingestProgress : (doc.latestRun?.progressPct ?? 45);
            const stageLabel = doc.currentStage ? (INGEST_STAGE_LABELS[doc.currentStage] ?? doc.currentStage) : '解析中';
            return (
              <div className="flex flex-col gap-1.5 w-[156px]">
                <span className="text-[12px] font-medium text-nw-type-accent tabular-nums truncate" title={stageLabel}>
                  {stageLabel} {pct}%
                </span>
                <AppProgress value={pct} ariaLabel={`${doc.title} 解析进度`} />
              </div>
            );
          }
          if (doc.ingestStatus === 'QUEUED' || latestRunStatus === 'QUEUED' || latestRunStatus === 'RETRY_WAIT') {
            const pct = typeof doc.ingestProgress === 'number' ? doc.ingestProgress : 10;
            return (
              <div className="flex flex-col gap-1.5 w-[156px]">
                <span className="text-[12px] font-medium text-semantic-warning-ink tabular-nums">
                  {latestRunStatus === 'RETRY_WAIT' ? '退避重试等待中' : '后台排队解析中'} {pct}%
                </span>
                <AppProgress value={pct} ariaLabel={`${doc.title} 排队解析中`} />
              </div>
            );
          }
          if (latestRunStatus === 'CANCELLED') {
            return (
              <div className="flex flex-col gap-0.5 max-w-[220px]" title={doc.errorDetail || '任务已协作中止'}>
                <span className="text-[12px] font-medium text-semantic-warning-ink whitespace-nowrap">已中止</span>
                <span className="text-[11px] text-nw-muted truncate">{doc.errorDetail || '用户已取消本次解析任务'}</span>
              </div>
            );
          }
          if (doc.ingestStatus === 'FAILED' || doc.ingestStatus === 'POISONED' || latestRunStatus === 'FAILED' || latestRunStatus === 'POISONED') {
            const reason = doc.latestRun?.errorDetail || doc.errorDetail || doc.latestRun?.errorCode || doc.errorCode || (latestRunStatus === 'POISONED' ? '连续崩溃已熔断隔离' : '解析流水线异常');
            const targetVer = doc.latestRun?.docVersion ?? doc.latestVersion;
            return (
              <div className="flex flex-col gap-0.5 max-w-[220px]" title={reason}>
                <span className="text-[12px] font-medium text-semantic-danger-ink whitespace-nowrap">
                  {latestRunStatus === 'POISONED' ? `v${targetVer ?? ''} 异常隔离` : `v${targetVer ?? ''} 解析失败`}
                </span>
                <span className="text-[11px] text-nw-muted truncate">{reason}</span>
              </div>
            );
          }
          return (
            <div className="flex flex-col gap-0.5">
              <span className="text-[12px] text-nw-body whitespace-nowrap tabular-nums">
                {doc.chunkCount} 切片 {doc.tableCount > 0 ? `${doc.tableCount} 表` : ''}
              </span>
              {(doc.warningsCount ?? 0) > 0 && (
                <span className="text-[11px] text-semantic-warning-ink whitespace-nowrap tabular-nums">
                  含 {doc.warningsCount} 项解析告警
                </span>
              )}
            </div>
          );
        },
      },
      {
        id: 'status',
        header: '最新任务',
        cell: ({ row }) => {
          const doc = row.original;
          const latestRunStatus = doc.latestRun?.runStatus ?? doc.runStatus ?? doc.ingestStatus;
          const latestRunVer = doc.latestRun?.docVersion ?? doc.latestVersion;
          const verPrefix = latestRunVer ? `v${latestRunVer} ` : '';
          const isDegraded =
            doc.latestRun?.outcome === 'DEGRADED' || doc.ingestStatus === 'COMPLETED_WITH_DEGRADATION';
          if (doc.lifecycleStatus === 'ABOLISHED') return <AppBadge tone="neutral">已归档</AppBadge>;
          if (latestRunStatus === 'CANCELLED') return <AppBadge tone="warning">{verPrefix}已中止</AppBadge>;
          if (latestRunStatus === 'RUNNING' || doc.ingestStatus === 'PROCESSING') return <AppBadge tone="info">{verPrefix}解析中</AppBadge>;
          if (latestRunStatus === 'RETRY_WAIT') return <AppBadge tone="warning">{verPrefix}待重试</AppBadge>;
          if (latestRunStatus === 'QUEUED' || doc.ingestStatus === 'QUEUED') return <AppBadge tone="warning">{verPrefix}排队中</AppBadge>;
          if (latestRunStatus === 'POISONED' || doc.ingestStatus === 'POISONED') return <AppBadge tone="danger">{verPrefix}已隔离</AppBadge>;
          if (latestRunStatus === 'FAILED' || doc.ingestStatus === 'FAILED') return <AppBadge tone="danger">{verPrefix}失败</AppBadge>;
          if (isDegraded) return <AppBadge tone="warning">{verPrefix}降级就绪</AppBadge>;
          return <AppBadge tone="success">{verPrefix}已就绪</AppBadge>;
        },
      },
      {
        id: 'updatedAt',
        header: '更新时间',
        cell: ({ row }) => (
          <span className="text-[12px] text-nw-muted whitespace-nowrap tabular-nums">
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
            <div className="flex items-center gap-3 whitespace-nowrap">
              <AppButton variant="link" onClick={() => actionCallbacksRef.current.onViewDocument(doc)} className="text-[12px]">
                查看
              </AppButton>
              <AppButton
                variant="link"
                onClick={() => {
                  setTagDialogDoc(doc);
                  setEditingDocTags(doc.tags);
                }}
                className="text-[12px]"
              >
                标签
              </AppButton>
              {(doc.ingestStatus === 'PROCESSING' || doc.ingestStatus === 'QUEUED') && doc.runUid ? (
                <AppButton
                  variant="link"
                  onClick={() => actionCallbacksRef.current.onCancelRun(doc.docUid, doc.runUid!)}
                  className="text-[12px] text-semantic-danger-ink"
                >
                  中止
                </AppButton>
              ) : (
                <AppButton
                  variant="link"
                  onClick={() => actionCallbacksRef.current.onReparseDocument(doc.docUid)}
                  className="text-[12px] text-nw-type-muted"
                >
                  {doc.ingestStatus === 'FAILED' && doc.retryable !== false ? '重试解析' : '重新解析'}
                </AppButton>
              )}
              <AppButton
                variant="link"
                onClick={() => actionCallbacksRef.current.onDeleteDocument(doc.docUid)}
                className="text-[12px] text-semantic-danger-ink"
              >
                删除
              </AppButton>
            </div>
          );
        },
      },
    ],
    [],
  );

  const maxPageIndex = Math.max(0, Math.ceil(filteredDocs.length / pagination.pageSize) - 1);
  const effectivePagination = useMemo<PaginationState>(
    () => (pagination.pageIndex > maxPageIndex ? { ...pagination, pageIndex: maxPageIndex } : pagination),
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
      ? Math.max(0, docRowVirtualizer.getTotalSize() - virtualDocRows[virtualDocRows.length - 1].end)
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

  const handleDirSave = () => {
    if (!dirName.trim()) {
      pushToast('请输入目录名称', 'warning');
      return;
    }
    onSaveDirectory({
      id: editingDir?.id,
      parentId: dirParentId === 'root' ? null : dirParentId,
      name: dirName.trim(),
      defaultTags: dirTags,
    });
    setDirDialogOpen(false);
    pushToast(editingDir ? '目录配置已更新' : '已创建新目录', 'success');
  };

  const handleFileSelected = (files: File[] | FileList | null) => {
    const fileList = files ? Array.from(files) : [];
    if (fileList.length === 0) return;
    const nextItems: UploadQueueItem[] = [];
    const batchUid = fileList.length > 1 ? newUploadUid() : undefined;
    setQueuePage(0);
    for (const file of fileList) {
      const ext = inferFileExt(file.name);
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
    setUploadQueue((prev) => [...nextItems, ...prev]);
  };

  const handleSubmitUpload = async () => {
    const runnable = uploadQueue.filter((item) => item.precheckStatus === 'ready' || item.precheckStatus === 'vision_required');
    if (!runnable.length || submittingUpload) {
      pushToast('队列中没有可提交的文档', 'warning');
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
      setProgress(finished ? null : { processed: done, total: uploadQueue.length, failed: failures });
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
        const isPending = result.ingest_status === 'QUEUED' || result.ingest_status === 'PROCESSING';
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
          currentStage: isPending ? (result.ingest_status === 'QUEUED' ? 'queued' : 'executing_pipeline') : 'completed',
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
        processed.set(item.id, { ...item, submission, uploadState: uncertain ? 'unknown_result' : 'error', uploadError: errMsg });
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
    if (completedCount) parts.push(completedCount + ' 份已完成解析');
    if (queuedCount) parts.push(queuedCount + ' 份已受理进入后台队列（完成后将自动刷新）');
    if (idempotentCount) parts.push(idempotentCount + ' 份按提交键恢复既有任务');
    if (failures) parts.push(failures + ' 份待处理，请查看队列状态');
    pushToast(parts.join('，'), failures ? 'warning' : queuedCount ? 'info' : 'success');
    if (!failures) onUploadOpenChange(false);
  };

  if (activeTab === 'config') {
    const handleValidatePipeline = async () => {
      if (!isLiveMode) {
        setPipelineCheckResult('离线演示模式：默认文档解析模板校验通过（7 个算子节点）');
        return;
      }
      try {
        const res = await kbApi.validatePipeline('pdf-multimodal@1');
        setPipelineCheckResult(`校验通过，流水线 ${res.name} 共 ${res.node_count} 个算子节点`);
      } catch (err) {
        const errMsg = formatApiError(err, '流水线校验请求失败');
        setPipelineCheckResult(`校验失败：${errMsg}`);
        pushToast(`流水线校验失败：${errMsg}`, 'danger');
      }
    };

    const handlePreviewAndPublish = async () => {
      const nextCode = `console-v${releaseHistory.length + 1}`;
      const defPayload = {
        ingest_routes: {
          'application/pdf': 'pdf-multimodal@1',
          'application/ofd': 'pdf-multimodal@1',
          'image/png': 'image-vision@1',
          'image/jpeg': 'image-vision@1',
          'image/tiff': 'image-vision@1',
          'image/gif': 'image-vision@1',
          'application/vnd.openxmlformats-officedocument.wordprocessingml.document': 'office-document@1',
          'application/msword': 'office-document@1',
          'application/vnd.openxmlformats-officedocument.presentationml.presentation': 'office-document@1',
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
      };
      if (isLiveMode) {
        try {
          await kbApi.previewRelease(kb.kbId, nextCode, defPayload);
          await kbApi.publishRelease(kb.kbId, nextCode, defPayload, configSummary);
          onPublishRelease(configSummary);
          pushToast(`已发布新版本 ${nextCode} 并原子切换生效`, 'success');
        } catch (err) {
          pushToast(`发布失败：${err instanceof Error ? err.message : '流水线校验未通过'}`, 'danger');
        }
        return;
      }
      onPublishRelease(configSummary);
      pushToast('离线演示模式：已新增配置版本记录', 'info');
    };

    return (
      <div className="flex-1 overflow-y-auto scrollbar-thin px-3.5 py-4 sm:px-6 sm:py-5 flex flex-col gap-4">
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 sm:gap-3.5">
          {[
            { label: '当前配置版本', value: kb.configVersion.replace('配置 ', ''), tone: 'text-nw-accent' },
            { label: '索引版本', value: kb.indexVersion, tone: 'text-nw-ink' },
            { label: '默认检索', value: kb.defaultProfile, tone: 'text-nw-ink' },
            { label: '生效策略', value: kb.effectivePolicy, tone: 'text-semantic-success-ink', small: true },
          ].map((c) => (
            <div key={c.label} className="bg-canvas border border-nw-line rounded-[10px] px-[18px] py-4 flex flex-col gap-1">
              <span className="text-[12px] font-medium text-nw-muted">{c.label}</span>
              <span className={cn('font-semibold', c.small ? 'text-[14px]' : 'text-[20px] tabular-nums', c.tone)}>
                {c.value}
              </span>
            </div>
          ))}
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-[minmax(0,1fr)_380px] gap-4">
          <section className="bg-canvas border border-nw-line rounded-[12px] overflow-hidden">
            <div className="px-5 py-3.5 border-b border-nw-line flex items-center justify-between">
              <h2 className="text-[14px] font-semibold text-nw-ink">文档解析规则</h2>
              <AppButton variant="link" onClick={handleValidatePipeline} className="text-[12px]">
                静态校验流水线
              </AppButton>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full min-w-[520px] border-collapse">
                <thead>
                  <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                    <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">文件格式</th>
                    <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">解析方式</th>
                    <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">规则说明</th>
                  </tr>
                </thead>
                <tbody>
                  {[
                    { fmt: 'PDF 文档', mode: '深度版面识别', tone: 'info' as const, desc: '自动分级探针，精准还原标题与表格' },
                    { fmt: 'OFD 签章', mode: 'OFD 专用解析', tone: 'info' as const, desc: '提取版面与电子签章元数据' },
                    { fmt: 'Excel 与 CSV', mode: '表格结构化解析', tone: 'success' as const, desc: '保留多级表头与单位，支持精确聚合查询' },
                    { fmt: 'Word 与 Markdown', mode: '原生无损解析', tone: 'info' as const, desc: '保持章节大纲结构与条款引用关系' },
                  ].map((r) => (
                    <tr key={r.fmt} className="h-12 border-b border-border-row last:border-b-0">
                      <td className="px-4 text-[13px] font-medium text-nw-ink whitespace-nowrap">{r.fmt}</td>
                      <td className="px-4 whitespace-nowrap">
                        <AppBadge tone={r.tone}>{r.mode}</AppBadge>
                      </td>
                      <td className="px-4 text-[12px] text-nw-body">{r.desc}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {pipelineCheckResult && (
              <div className="px-4 py-2.5 bg-semantic-success-bg border-t border-semantic-success-border text-[12px] text-semantic-success-ink">
                {pipelineCheckResult}
              </div>
            )}
          </section>

          <section className="bg-canvas border border-nw-line rounded-[12px] p-5 flex flex-col gap-3">
            <h2 className="text-[14px] font-semibold text-nw-ink">检索与索引设置</h2>
            {[
              ['默认召回', '混合检索（关键词与语义动态融合）'],
              ['排除策略', '自动屏蔽已废止版本并置顶最新修订单'],
              ['向量模型', kb.embeddingModel],
              ['分词词典', '企业通用词库与文档自动发现词表'],
            ].map(([k, v]) => (
              <div key={k} className="flex items-start justify-between gap-3 px-3 py-2.5 rounded-[8px] bg-surface-subtle border border-nw-line">
                <span className="text-[12px] text-nw-muted shrink-0">{k}</span>
                <span className="text-[12px] font-medium text-nw-ink text-right">{v}</span>
              </div>
            ))}
            <div className="flex flex-col gap-1.5 pt-2">
              <label htmlFor="release-summary-input" className="text-[12px] font-medium text-nw-muted">
                发布变更说明
              </label>
              <AppInput
                id="release-summary-input"
                compact
                value={configSummary}
                onChange={(e) => setConfigSummary(e.target.value)}
              />
            </div>
            <AppButton variant="primary" size="sm" onClick={handlePreviewAndPublish} className="w-full">
              预演并发布新配置
            </AppButton>
          </section>
        </div>

        <section className="bg-canvas border border-nw-line rounded-[12px] overflow-hidden">
          <div className="px-4 sm:px-5 py-3.5 border-b border-nw-line">
            <h2 className="text-[14px] font-semibold text-nw-ink">配置变更与回滚记录</h2>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full min-w-[620px] border-collapse">
            <thead>
              <tr className="h-10 bg-surface-subtle border-b border-nw-line text-left">
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">配置版本</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">索引版本</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">变更内容</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">状态</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">发布时间</th>
                <th scope="col" className="px-4 text-[12px] font-semibold text-nw-muted">操作</th>
              </tr>
            </thead>
            <tbody>
              {releaseHistory.map((row) => (
                <tr key={row.releaseCode} className="h-11 border-b border-border-row last:border-b-0">
                  <td className="px-4 text-[13px] font-medium text-nw-type-accent font-mono">{row.releaseCode}</td>
                  <td className="px-4 text-[12px] text-nw-body">{row.indexVersion}</td>
                  <td className="px-4 text-[13px] text-nw-ink">{row.summary}</td>
                  <td className="px-4 whitespace-nowrap">
                    <AppBadge tone={row.status === 'active' ? 'success' : row.status === 'rollbackable' ? 'info' : 'neutral'}>
                      {row.status === 'active' ? '当前生效' : row.status === 'rollbackable' ? '可回滚' : '已归档'}
                    </AppBadge>
                  </td>
                  <td className="px-4 text-[12px] text-nw-muted tabular-nums whitespace-nowrap">{row.publishedAt}</td>
                  <td className="px-4 whitespace-nowrap">
                    <div className="flex items-center gap-3">
                      <AppButton
                        variant="link"
                        className="text-[12px]"
                        onClick={() => pushToast(`已查看 ${row.releaseCode} 编译摘要详情`, 'info')}
                      >
                        详情
                      </AppButton>
                      {row.status === 'rollbackable' && (
                        <AppButton
                          variant="link"
                          className="text-[12px] text-nw-type-muted"
                          onClick={() => onRollbackRelease(row.releaseCode)}
                        >
                          回滚
                        </AppButton>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          </div>
        </section>
      </div>
    );
  }

  const selectedDirLabel =
    selectedDirId === 'all'
      ? '全部文档'
      : flatDirs.find((d) => d.id === selectedDirId)?.name ?? '全部文档';

  const renderDirectoryTreeContent = (closeOnSelect: boolean) => (
    <>
      <div className="flex flex-col gap-3 min-h-0 flex-1">
        <div className="flex items-center justify-between px-1">
          <span className="text-[13px] font-semibold text-nw-ink">知识库目录</span>
          <AppButton
            variant="link"
            onClick={() => {
              if (closeOnSelect) setMobileDirSheetOpen(false);
              openCreateDir();
            }}
            className="text-[12px] gap-1"
          >
            <FolderPlus className="w-3.5 h-3.5" strokeWidth={1.75} />
            创建
          </AppButton>
        </div>
        <SearchInput value={dirSearch} onChange={setDirSearch} placeholder="筛选目录..." />

        <div className="flex-1 overflow-y-auto scrollbar-thin flex flex-col gap-0.5 pr-0.5">
          <button
            type="button"
            onClick={() => {
              setSelectedDirId('all');
              resetToFirstPage();
              if (closeOnSelect) setMobileDirSheetOpen(false);
            }}
            className={cn(
              'h-[34px] px-2.5 rounded-[8px] flex items-center justify-between text-[13px] transition-colors',
              selectedDirId === 'all' ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-ink [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
            )}
          >
            <span className="flex items-center gap-2 truncate">
              <Folder className="w-3.5 h-3.5 shrink-0" strokeWidth={1.75} />
              全部文档
            </span>
            <span className="text-[12px] text-nw-muted tabular-nums">{kbDocs.length}</span>
          </button>

          {kbDirs
            .filter((d) => !dirSearch.trim() || d.name.includes(dirSearch.trim()) || d.children?.some((c) => c.name.includes(dirSearch.trim())))
            .map((dir) => {
              const isExpanded = expandedIds[dir.id] ?? true;
              const active = selectedDirId === dir.id;
              return (
                <div key={dir.id} className="flex flex-col gap-0.5">
                  <div
                    className={cn(
                      'group h-[34px] px-1.5 rounded-[8px] flex items-center gap-1 transition-colors',
                      active ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-ink [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
                    )}
                  >
                    <button
                      type="button"
                      aria-label={isExpanded ? `收起 ${dir.name}` : `展开 ${dir.name}`}
                      onClick={() => setExpandedIds((prev) => ({ ...prev, [dir.id]: !isExpanded }))}
                      className="w-5 h-5 inline-flex items-center justify-center text-nw-muted shrink-0"
                    >
                      {dir.children?.length ? (
                        isExpanded ? <ChevronDown className="w-3 h-3" strokeWidth={1.75} /> : <ChevronRight className="w-3 h-3" strokeWidth={1.75} />
                      ) : null}
                    </button>
                    <button
                      type="button"
                      onClick={() => {
                        setSelectedDirId(dir.id);
                        resetToFirstPage();
                        if (closeOnSelect) setMobileDirSheetOpen(false);
                      }}
                      className="flex-1 min-w-0 flex items-center gap-2 text-left text-[13px]"
                    >
                      {isExpanded ? <FolderOpen className="w-3.5 h-3.5 shrink-0" strokeWidth={1.75} /> : <Folder className="w-3.5 h-3.5 shrink-0" strokeWidth={1.75} />}
                      <span className="truncate">{dir.name}</span>
                    </button>
                    <span className="text-[12px] text-nw-muted tabular-nums pr-1">{dirDocCount[dir.id] ?? 0}</span>
                    <button
                      type="button"
                      aria-label={`编辑目录 ${dir.name}`}
                      onClick={() => {
                        if (closeOnSelect) setMobileDirSheetOpen(false);
                        openEditDir(dir);
                      }}
                      className="opacity-100 md:opacity-0 [@media(hover:none)]:opacity-100 group-hover:opacity-100 focus:opacity-100 w-5 h-5 rounded-[4px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink"
                    >
                      <Pencil className="w-3 h-3" strokeWidth={1.75} />
                    </button>
                  </div>

                  {isExpanded && dir.children && (
                    <div className="flex flex-col gap-0.5 pl-4">
                      {dir.children.map((ch) => {
                        const chActive = selectedDirId === ch.id;
                        return (
                          <div
                            key={ch.id}
                            className={cn(
                              'group h-[34px] px-2 rounded-[8px] flex items-center gap-1.5 transition-colors',
                              chActive ? 'bg-nav-active-bg text-nw-type-accent font-medium' : 'text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted',
                            )}
                          >
                            <button
                              type="button"
                              onClick={() => {
                                setSelectedDirId(ch.id);
                                resetToFirstPage();
                                if (closeOnSelect) setMobileDirSheetOpen(false);
                              }}
                              className="flex-1 min-w-0 flex items-center gap-2 text-left text-[13px]"
                            >
                              <Folder className="w-3.5 h-3.5 shrink-0" strokeWidth={1.75} />
                              <span className="truncate">{ch.name}</span>
                            </button>
                            <span className="text-[12px] text-nw-muted tabular-nums">{dirDocCount[ch.id] ?? 0}</span>
                            <button
                              type="button"
                              aria-label={`编辑目录 ${ch.name}`}
                              onClick={() => {
                                if (closeOnSelect) setMobileDirSheetOpen(false);
                                openEditDir(ch);
                              }}
                              className={cn(
                                'w-5 h-5 rounded-[4px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-type-accent',
                                chActive ? 'opacity-100' : 'opacity-100 md:opacity-0 [@media(hover:none)]:opacity-100 group-hover:opacity-100 focus:opacity-100',
                              )}
                            >
                              <Pencil className="w-3 h-3" strokeWidth={1.75} />
                            </button>
                          </div>
                        );
                      })}
                    </div>
                  )}
                </div>
              );
            })}
        </div>
      </div>

      <div className="pt-3 border-t border-nw-line flex items-center justify-between text-[12px] text-nw-muted px-1">
        <span>{kb.storageLabel}</span>
        <HardDrive className="w-3.5 h-3.5 text-nw-placeholder" strokeWidth={1.75} />
      </div>
    </>
  );

  return (
    <div className="flex-1 min-h-0 flex overflow-hidden">
      <aside className="hidden lg:flex w-[264px] shrink-0 bg-canvas border-r border-nw-line flex-col justify-between px-3 py-3.5 overflow-hidden">
        {renderDirectoryTreeContent(false)}
      </aside>

      <AppSheet
        open={mobileDirSheetOpen}
        onOpenChange={setMobileDirSheetOpen}
        title="知识库目录"
        side="left"
        width="xs"
        noBodyPadding
      >
        <div className="flex flex-1 flex-col justify-between bg-canvas px-3 py-3.5 overflow-hidden">
          {renderDirectoryTreeContent(true)}
        </div>
      </AppSheet>

      <div className="flex-1 min-w-0 overflow-y-auto scrollbar-thin px-3.5 py-3.5 sm:px-6 sm:py-4 flex flex-col gap-3.5">
        <div className="flex flex-wrap items-center gap-2 sm:gap-2.5">
          <button
            type="button"
            onClick={() => setMobileDirSheetOpen(true)}
            aria-label="打开知识库目录筛选"
            className="lg:hidden inline-flex h-8 max-w-[160px] items-center gap-1.5 rounded-[8px] border border-border-control bg-canvas px-2.5 text-[12px] font-medium text-nw-ink"
          >
            <Folder className="w-3.5 h-3.5 text-nw-accent shrink-0" strokeWidth={1.75} />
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
          <div className="inline-flex items-center h-8 p-0.5 rounded-[8px] bg-surface-muted border border-nw-line overflow-x-auto no-scrollbar max-w-full">
            {(
              [
                ['all', '全部'],
                ['ready', '已就绪'],
                ['parsing', '解析中'],
                ['abolished', '已废止'],
              ] as const
            ).map(([key, label]) => (
              <button
                key={key}
                type="button"
                onClick={() => {
                  setStatusFilter(key);
                  resetToFirstPage();
                }}
                className={cn(
                  'h-7 px-3 rounded-[6px] text-[12px] font-medium transition-colors whitespace-nowrap shrink-0',
                  statusFilter === key ? 'bg-canvas text-nw-ink shadow-[0_1px_2px_rgba(16,31,69,0.06)]' : 'text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink',
                )}
              >
                {label}
              </button>
            ))}
          </div>
          <AppSelect
            value={formatFilter}
            onValueChange={(next) => {
              setFormatFilter(next);
              resetToFirstPage();
            }}
            options={FORMAT_OPTIONS}
            compact
            ariaLabel="按格式筛选"
          />
        </div>

        {/* 移动端文档卡片列表 / 桌面平板语义数据表（按断点单渲染避免双份 DOM） */}
        {!isTabletUp ? (
          <div className="flex flex-col gap-2.5">
            {table.getRowModel().rows.length === 0 ? (
              <div className="bg-canvas border border-nw-line rounded-[12px] py-12 px-4 text-center text-[13px] text-nw-muted">
                当前筛选条件下暂无文档，点击右上角上传文档添加内容。
              </div>
            ) : (
              table.getRowModel().rows.map((row) => {
                const doc = row.original;
                const isParsing = doc.ingestStatus === 'PROCESSING' || doc.ingestStatus === 'QUEUED';
                const isFailed = doc.ingestStatus === 'FAILED' || doc.ingestStatus === 'POISONED';
                const progressValue = doc.ingestProgress ?? (doc.ingestStatus === 'QUEUED' ? 12 : 55);
                return (
                  <article
                    key={doc.docUid}
                    className="bg-canvas border border-nw-line rounded-[12px] p-3.5 flex flex-col gap-2.5"
                  >
                    <div className="flex items-start gap-2.5">
                      <FileTypeIcon ext={doc.fileExt} />
                      <div className="min-w-0 flex-1">
                        <button
                          type="button"
                          onClick={() => onViewDocument(doc)}
                          className="text-left text-[13.5px] font-semibold text-nw-ink leading-snug break-words"
                        >
                          {doc.title}
                        </button>
                        <div className="mt-1 flex flex-wrap items-center gap-1.5 text-[11.5px] text-nw-muted">
                          <span className="font-mono">{doc.stdCode}</span>
                          <span>·</span>
                          <span>{doc.version}</span>
                          <span>·</span>
                          <span className="tabular-nums">{doc.pageCount} 页 / {doc.chunkCount} 切片</span>
                        </div>
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-1.5">
                      <AppBadge
                        tone={
                          isFailed
                            ? 'danger'
                            : isParsing
                              ? 'warning'
                              : doc.lifecycleStatus === 'ABOLISHED'
                                ? 'neutral'
                                : 'success'
                        }
                        dense
                      >
                        {isFailed
                          ? doc.ingestStatus === 'POISONED'
                            ? '异常隔离'
                            : '解析失败'
                          : isParsing
                            ? INGEST_STAGE_LABELS[doc.currentStage ?? ''] ?? '解析中'
                            : doc.lifecycleStatus === 'ABOLISHED'
                              ? '已废止'
                              : '现行有效'}
                      </AppBadge>
                      {doc.tableCount > 0 && (
                        <AppBadge tone="neutral" dense>{doc.tableCount} 表格</AppBadge>
                      )}
                      <span className="text-[11px] text-nw-muted ml-auto tabular-nums">
                        {formatRelativeTime(doc.updatedAt)}
                      </span>
                    </div>

                    {isParsing && (
                      <AppProgress value={progressValue} ariaLabel={`${doc.title} 解析进度`} />
                    )}

                    {isFailed && (
                      <p className="text-[12px] text-semantic-danger-ink break-words">
                        {doc.errorDetail || doc.errorCode || (doc.ingestStatus === 'POISONED' ? '连续崩溃已熔断隔离' : '解析流水线异常')}
                      </p>
                    )}

                    <div className="flex flex-wrap items-center justify-between gap-2 pt-1 border-t border-border-row">
                      <div className="flex items-center gap-2">
                        <AppButton variant="primary" size="sm" onClick={() => onViewDocument(doc)}>
                          查看解析
                        </AppButton>
                        <AppButton
                          variant="outline"
                          size="sm"
                          onClick={() => {
                            setTagDialogDoc(doc);
                            setEditingDocTags(doc.tags);
                          }}
                        >
                          标签
                        </AppButton>
                      </div>
                      <div className="flex items-center gap-2">
                        {isParsing && doc.runUid ? (
                          <AppButton
                            variant="link"
                            className="text-[12px] text-semantic-danger-ink"
                            onClick={() => onCancelRun(doc.docUid, doc.runUid!)}
                          >
                            取消解析
                          </AppButton>
                        ) : isFailed && doc.retryable !== false ? (
                          <AppButton
                            variant="link"
                            className="text-[12px]"
                            onClick={() => onReparseDocument(doc.docUid)}
                          >
                            重试解析
                          </AppButton>
                        ) : (
                          <AppButton
                            variant="link"
                            className="text-[12px]"
                            onClick={() => onReparseDocument(doc.docUid)}
                          >
                            重新解析
                          </AppButton>
                        )}
                        <AppButton
                          variant="link"
                          className="text-[12px] text-semantic-danger-ink"
                          onClick={() => onDeleteDocument(doc.docUid)}
                        >
                          删除
                        </AppButton>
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
            className="bg-canvas border border-nw-line rounded-[12px] overflow-auto max-h-[680px]"
          >
          <table className="w-full border-collapse">
            <thead>
              {table.getHeaderGroups().map((hg) => (
                <tr key={hg.id} className="h-10 bg-surface-subtle border-b border-nw-line text-left sticky top-0 z-10">
                  {hg.headers.map((header) => (
                    <th key={header.id} scope="col" className="px-4 text-[12px] font-semibold text-nw-muted whitespace-nowrap">
                      {flexRender(header.column.columnDef.header, header.getContext())}
                    </th>
                  ))}
                </tr>
              ))}
            </thead>
            <tbody>
              {tableRows.length === 0 ? (
                <tr>
                  <td colSpan={columns.length} className="py-16 text-center text-[13px] text-nw-muted">
                    当前筛选条件下暂无文档，点击右上角上传文档添加内容。
                  </td>
                </tr>
              ) : (
                <>
                  {docPaddingTop > 0 && (
                    <tr aria-hidden="true">
                      <td colSpan={columns.length} style={{ height: `${docPaddingTop}px`, padding: 0 }} />
                    </tr>
                  )}
                  {virtualDocRows.map((vRow) => {
                    const row = tableRows[vRow.index];
                    return (
                      <tr
                        key={row.id}
                        className="h-[62px] border-b border-border-row last:border-b-0 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-hover transition-colors"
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
                      <td colSpan={columns.length} style={{ height: `${docPaddingBottom}px`, padding: 0 }} />
                    </tr>
                  )}
                </>
              )}
            </tbody>
          </table>
          </div>
        )}

        <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] text-nw-muted pt-1">
          <span className="tabular-nums">共 {filteredDocs.length} 份</span>
          <div className="flex items-center gap-1.5">
            <AppButton
              variant="outline"
              size="sm"
              disabled={!table.getCanPreviousPage()}
              onClick={() => table.previousPage()}
              className="h-7 px-2.5 text-[12px]"
            >
              <ChevronLeft className="w-3.5 h-3.5" strokeWidth={1.75} />
              上一页
            </AppButton>
            <span className="px-2.5 h-7 rounded-[6px] border border-border-accent-soft bg-nw-soft text-nw-type-accent font-medium inline-flex items-center tabular-nums">
              {table.getState().pagination.pageIndex + 1}
            </span>
            <span className="px-1.5 tabular-nums">/ {Math.max(1, table.getPageCount())}</span>
            <AppButton
              variant="outline"
              size="sm"
              disabled={!table.getCanNextPage()}
              onClick={() => table.nextPage()}
              className="h-7 px-2.5 text-[12px]"
            >
              下一页
              <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.75} />
            </AppButton>
          </div>
        </div>
      </div>

      {/* 01.03 上传文档抽屉 */}
      <AppSheet
        open={uploadOpen}
        onOpenChange={(open) => { if (!submittingUpload) onUploadOpenChange(open); }}
        title="上传文档"
        width="md"
        footer={
          <>
            <span className="text-[12px] text-nw-muted tabular-nums">
              {progress ? <>已处理 {progress.processed}/{progress.total} · 失败 {progress.failed}</> : <>队列共 {uploadQueue.length} 项</>}
            </span>
            <div className="flex items-center gap-2">
              <AppButton variant="outline" size="sm" disabled={submittingUpload} onClick={() => onUploadOpenChange(false)}>
                取消
              </AppButton>
              <AppButton variant="primary" size="sm" disabled={submittingUpload} onClick={handleSubmitUpload}>
                {submittingUpload ? '正在上传...' : '开始上传与预检'}
              </AppButton>
            </div>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <span className="text-[12px] font-medium text-nw-body">目标目录</span>
          <AppSelect
            value={uploadTargetDirId}
            onValueChange={setUploadTargetDirId}
            options={[
              { value: '', label: '根目录（未分组）' },
              ...flatDirs.map((d) => ({ value: d.id, label: d.name })),
            ]}
            ariaLabel="目标目录"
          />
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
          role="button"
          tabIndex={0}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault();
              fileInputRef.current?.click();
            }
          }}
          className="border border-dashed border-border-control-hover bg-surface-subtle rounded-[10px] py-7 px-4 flex flex-col items-center gap-2 text-center [@media(hover:hover)_and_(pointer:fine)]:hover:bg-nw-soft/40 transition-colors cursor-pointer"
        >
          <span className="w-10 h-10 rounded-full bg-nw-soft text-nw-accent inline-flex items-center justify-center">
            <Upload className="w-4 h-4" strokeWidth={1.75} />
          </span>
          <span className="text-[13px] font-semibold text-nw-ink">点击选择文件加入解析队列</span>
          <span className="text-[12px] text-nw-muted">
            支持 PDF、OFD、DOCX、XLSX、Markdown、TXT，单文件上限 {formatBytes(effectiveMaxUploadBytes)}
          </span>
        </div>
        <input
          ref={fileInputRef}
          type="file"
          multiple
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
          <span className="text-[12px] font-medium text-nw-muted">待入库队列</span>
          {queuePages > 1 && (
            <div className="flex items-center justify-between text-[12px] text-nw-muted">
              <AppButton size="sm" variant="outline" disabled={!currentPage} onClick={() => setQueuePage(currentPage - 1)}>上一页</AppButton>
              <span>{currentPage + 1} / {queuePages}</span>
              <AppButton size="sm" variant="outline" disabled={currentPage + 1 === queuePages} onClick={() => setQueuePage(currentPage + 1)}>下一页</AppButton>
            </div>
          )}
          {visibleUploads.map((item) => (
            <div
              key={item.id}
              className={cn(
                'p-3 rounded-[10px] border bg-canvas flex flex-col gap-1.5',
                item.uploadState === 'unknown_result'
                  ? 'border-semantic-warning-border'
                  : item.uploadError
                    ? 'border-semantic-danger-border'
                    : 'border-nw-line',
              )}
            >
              <div className="flex items-center justify-between gap-2">
                <span className="text-[13px] font-medium text-nw-ink truncate">{item.fileName}</span>
                <AppBadge tone={item.uploadError ? (item.uploadState === 'unknown_result' ? 'warning' : 'danger') : item.uploadState === 'accepted' ? 'success' : 'neutral'}>
                  {item.uploadState === 'unknown_result' ? '结果未知' : item.uploadError ? '上传失败' : item.uploadState === 'accepted' ? '已受理' : item.uploadState === 'uploading' ? '传输中' : item.precheckStatus === 'vision_required' ? '需视觉解析' : '待上传'}
                </AppBadge>
              </div>
              <div className="flex items-center justify-between gap-2 text-[12px] text-nw-muted">
                <span
                  className={cn(
                    'truncate',
                    item.uploadState === 'unknown_result'
                      ? 'text-semantic-warning-ink'
                      : item.uploadError && 'text-semantic-danger-ink',
                  )}
                  title={item.uploadError || item.precheckDetail}
                >
                  {item.uploadError || (item.uploadState === 'accepted' || item.uploadState === 'uploading' ? item.batchUid ? '批量入库' : '即时入库' : item.precheckDetail)}
                </span>
                <div className="flex items-center gap-2 shrink-0 tabular-nums">
                  <span>{formatBytes(item.sizeBytes)}</span>
                  <AppButton
                    variant="link"
                    disabled={submittingUpload}
                    onClick={() => setUploadQueue((prev) => prev.filter((q) => q.id !== item.id))}
                    className="text-[12px] text-nw-muted"
                  >
                    移除
                  </AppButton>
                </div>
              </div>
            </div>
          ))}
        </div>

        <div className="flex flex-col gap-3 pt-2 border-t border-nw-line">
          <div className="flex flex-col gap-1.5">
            <span className="text-[12px] font-medium text-nw-body">扫描文档处理策略</span>
            <AppSelect value={visionPolicy} onValueChange={(v) => setVisionPolicy(v as 'strict' | 'allow_partial')} options={VISION_POLICY_OPTIONS} ariaLabel="扫描文档处理策略" />
          </div>
          <div className="flex items-center justify-between gap-3 p-3 rounded-[10px] bg-surface-subtle border border-nw-line">
            <div className="flex flex-col">
              <span className="text-[13px] font-medium text-nw-ink">入库后自动提取标签</span>
              <span className="text-[12px] text-nw-muted">解析完成自动识别维度与简称别名</span>
            </div>
            <AppSwitch checked={autoExtractTags} onCheckedChange={setAutoExtractTags} ariaLabel="入库后自动提取标签" />
          </div>
        </div>
      </AppSheet>

      {/* 01.06 目录管理弹窗 */}
      <AppDialog
        open={dirDialogOpen}
        onOpenChange={setDirDialogOpen}
        title={editingDir ? '编辑目录' : '新建目录'}
        width="md"
        footer={
          <>
            <AppButton variant="outline" size="sm" onClick={() => setDirDialogOpen(false)}>
              取消
            </AppButton>
            <AppButton variant="primary" size="sm" onClick={handleDirSave}>
              <Plus className="w-3.5 h-3.5" strokeWidth={1.75} />
              保存目录
            </AppButton>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <span className="text-[12px] font-medium text-nw-body">上级目录</span>
          <AppSelect
            value={dirParentId}
            onValueChange={setDirParentId}
            options={[{ value: 'root', label: '无（设为一级目录）' }, ...kbDirs.filter((d) => d.id !== editingDir?.id).map((d) => ({ value: d.id, label: d.name }))]}
            ariaLabel="上级目录"
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <label htmlFor="dir-name-input" className="text-[12px] font-medium text-nw-body">
            目录名称
          </label>
          <AppInput
            id="dir-name-input"
            value={dirName}
            onChange={(e) => setDirName(e.target.value)}
            placeholder="例如：数据合规规范"
          />
        </div>
        <TagPicker
          selectedTags={dirTags}
          onChange={setDirTags}
          groups={TAG_GROUPS}
          placeholder="搜索既有标签或输入新标签..."
        />
      </AppDialog>

      {/* 01.07 编辑文档标签弹窗 */}
      <AppDialog
        open={Boolean(tagDialogDoc)}
        onOpenChange={(open) => {
          if (!open) setTagDialogDoc(null);
        }}
        title="编辑文档业务标签"
        width="md"
        footer={
          <>
            <AppButton variant="outline" size="sm" onClick={() => setTagDialogDoc(null)}>
              取消
            </AppButton>
            <AppButton
              variant="primary"
              size="sm"
              onClick={() => {
                if (tagDialogDoc) {
                  onUpdateDocumentTags(tagDialogDoc.docUid, editingDocTags);
                  pushToast('文档标签已保存', 'success');
                }
                setTagDialogDoc(null);
              }}
            >
              保存标签
            </AppButton>
          </>
        }
      >
        {tagDialogDoc && (
          <>
            <div className="p-3 rounded-[10px] bg-surface-subtle border border-nw-line flex items-center gap-3">
              <FileTypeIcon ext={tagDialogDoc.fileExt} compact />
              <div className="min-w-0 flex flex-col">
                <span className="text-[13px] font-medium text-nw-ink truncate">{tagDialogDoc.title}</span>
                <span className="text-[12px] text-nw-muted font-mono truncate">{tagDialogDoc.stdCode}</span>
              </div>
            </div>
            <TagPicker
              inheritedTags={flatDirs.find((d) => d.id === tagDialogDoc.directoryId)?.defaultTags ?? []}
              selectedTags={editingDocTags}
              onChange={setEditingDocTags}
              groups={TAG_GROUPS}
              onEditInherited={() => {
                const parentDir = flatDirs.find((d) => d.id === tagDialogDoc.directoryId);
                setTagDialogDoc(null);
                if (parentDir) openEditDir(parentDir);
              }}
            />
          </>
        )}
      </AppDialog>
    </div>
  );
}
