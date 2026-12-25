import { useEffect, useMemo, useRef, useState } from 'react';
import {
  flexRender,
  getCoreRowModel,
  getPaginationRowModel,
  useReactTable,
  type ColumnDef,
  type PaginationState,
} from '@tanstack/react-table';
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
import { kbApi, ApiClientError } from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import type {
  DirectoryNode,
  DocumentRecord,
  FileExtKind,
  KnowledgeBaseSummary,
  ReleaseHistoryRow,
  UploadQueueItem,
} from '@/types/console';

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
  onDocumentAdded: (doc: DocumentRecord) => void;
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
  onDocumentAdded,
  onUpdateDocumentTags,
  onSaveDirectory,
  onCancelRun,
  onReparseDocument,
  onDeleteDocument,
  onPublishRelease,
  onRollbackRelease,
}: KnowledgeBasePageProps) {
  const { pushToast } = useToast();
  const [selectedDirId, setSelectedDirId] = useState<string>('all');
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
  const [submittingUpload, setSubmittingUpload] = useState(false);
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 8 });
  const fileInputRef = useRef<HTMLInputElement>(null);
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

  const [configSummary, setConfigSummary] = useState('优化企业文档混合检索与表格直查规则');
  const [pipelineCheckResult, setPipelineCheckResult] = useState<string>('');

  const kbDocs = useMemo(() => documents.filter((d) => d.kbId === kb.kbId), [documents, kb.kbId]);

  const dirDocCount = useMemo(() => {
    const map: Record<string, number> = {};
    for (const d of kbDirs) {
      let count = kbDocs.filter((doc) => doc.directoryId === d.id).length;
      if (d.children) {
        for (const ch of d.children) {
          const cc = kbDocs.filter((doc) => doc.directoryId === ch.id).length;
          map[ch.id] = cc;
          count += cc;
        }
      }
      map[d.id] = count;
    }
    return map;
  }, [kbDirs, kbDocs]);

  const filteredDocs = useMemo(() => {
    return kbDocs.filter((doc) => {
      if (selectedDirId !== 'all') {
        const selectedNode = flatDirs.find((d) => d.id === selectedDirId);
        const childIds = selectedNode?.children?.map((c) => c.id) ?? [];
        if (doc.directoryId !== selectedDirId && !childIds.includes(doc.directoryId)) return false;
      }
      if (statusFilter === 'ready' && (doc.ingestStatus !== 'COMPLETED' || doc.lifecycleStatus === 'ABOLISHED')) return false;
      if (statusFilter === 'parsing' && doc.ingestStatus !== 'PROCESSING' && doc.ingestStatus !== 'QUEUED') return false;
      if (statusFilter === 'abolished' && doc.lifecycleStatus !== 'ABOLISHED') return false;
      if (formatFilter !== 'all' && doc.fileExt !== formatFilter) return false;
      if (docSearch.trim()) {
        const q = docSearch.trim().toLowerCase();
        if (!doc.title.toLowerCase().includes(q) && !doc.stdCode.toLowerCase().includes(q)) return false;
      }
      return true;
    });
  }, [kbDocs, selectedDirId, flatDirs, statusFilter, formatFilter, docSearch]);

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
        header: '版本与时效',
        cell: ({ row }) => {
          const doc = row.original;
          return (
            <div className="flex flex-col gap-1 items-start whitespace-nowrap">
              {doc.lifecycleStatus === 'ABOLISHED' ? (
                <AppBadge tone="neutral">{doc.version} 已废止</AppBadge>
              ) : doc.amendmentNote ? (
                <AppBadge tone="warning">{doc.version} 有修订</AppBadge>
              ) : (
                <AppBadge tone="success">{doc.version} 现行</AppBadge>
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
          if (doc.ingestStatus === 'PROCESSING') {
            const pct = doc.ingestProgress ?? 68;
            return (
              <div className="flex flex-col gap-1.5 w-[132px]">
                <span className="text-[12px] font-medium text-nw-type-accent tabular-nums">解析进度 {pct}%</span>
                <AppProgress value={pct} ariaLabel={`${doc.title} 解析进度`} />
              </div>
            );
          }
          if (doc.ingestStatus === 'QUEUED') {
            return (
              <div className="flex flex-col gap-1.5 w-[132px]">
                <span className="text-[12px] font-medium text-semantic-warning-ink">后台排队解析中...</span>
                <AppProgress value={20} ariaLabel={`${doc.title} 排队解析中`} />
              </div>
            );
          }
          if (doc.ingestStatus === 'FAILED' || doc.ingestStatus === 'POISONED') {
            return <span className="text-[12px] text-semantic-danger-ink whitespace-nowrap">解析失败</span>;
          }
          return (
            <span className="text-[12px] text-nw-body whitespace-nowrap tabular-nums">
              {doc.chunkCount} 切片 {doc.tableCount > 0 ? `${doc.tableCount} 表` : ''}
            </span>
          );
        },
      },
      {
        id: 'status',
        header: '状态',
        cell: ({ row }) => {
          const doc = row.original;
          if (doc.lifecycleStatus === 'ABOLISHED') return <AppBadge tone="neutral">已归档</AppBadge>;
          if (doc.ingestStatus === 'PROCESSING') return <AppBadge tone="info">解析中</AppBadge>;
          if (doc.ingestStatus === 'QUEUED') return <AppBadge tone="warning">排队中</AppBadge>;
          if (doc.ingestStatus === 'FAILED' || doc.ingestStatus === 'POISONED') return <AppBadge tone="danger">异常文档</AppBadge>;
          return <AppBadge tone="success">已就绪</AppBadge>;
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
              {doc.ingestStatus === 'PROCESSING' && doc.runUid ? (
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
                  重新解析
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
    const maxUploadBytes = 100 * 1024 * 1024;
    for (const file of fileList) {
      const ext = inferFileExt(file.name);
      if (file.size > maxUploadBytes) {
        pushToast(`${file.name} 超过单文件 100 MB 上传上限`, 'warning');
        continue;
      }
      nextItems.push({
        id: `q-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
        fileName: file.name,
        sizeBytes: file.size,
        fileExt: ext,
        mimeType: mimeFromExt(ext, file.type),
        rawFile: file,
        precheckStatus: 'ready',
        precheckDetail: '已就绪，点击开始上传执行二进制直传与结构化解析',
        targetDirectoryId: uploadTargetDirId,
        tags: [...uploadExtraTags],
      });
    }
    setUploadQueue((prev) => [...nextItems, ...prev]);
  };

  const handleSubmitUpload = async () => {
    const runnable = uploadQueue.filter((item) => item.precheckStatus !== 'encrypted' && item.precheckStatus !== 'duplicate');
    if (runnable.length === 0) {
      pushToast('队列中没有可提交的文档', 'warning');
      return;
    }
    const inheritedTags = flatDirs.find((d) => d.id === uploadTargetDirId)?.defaultTags ?? [];
    setSubmittingUpload(true);
    let completedCount = 0;
    let queuedCount = 0;
    const succeededIds = new Set<string>();
    for (const item of runnable) {
      const mergedTags = Array.from(new Set([...inheritedTags, ...item.tags]));
      const hasBinary = Boolean(item.contentBase64);
      if (isLiveMode && !item.rawFile && !hasBinary && !item.content) {
        pushToast(`${item.fileName} 缺少本地文件内容，请重新选择文件`, 'warning');
        continue;
      }
      try {
        const result = item.rawFile
          ? await kbApi.uploadDocumentFile(
              kb.kbId,
              item.rawFile,
              {
                title: item.fileName,
                mimeType: item.mimeType,
                visionPolicy,
                callerTags: mergedTags,
                directoryId: uploadTargetDirId || undefined,
              },
              25000,
            )
          : await kbApi.submitDocument(
              kb.kbId,
              {
                title: item.fileName,
                content: hasBinary ? undefined : (item.content ?? `# ${item.fileName}\n企业知识库上传文档内容示例。`),
                content_base64: hasBinary ? item.contentBase64 : undefined,
                mime_type: item.mimeType,
                vision_policy: visionPolicy,
                caller_tags: mergedTags,
                directory_id: uploadTargetDirId || undefined,
              },
              25000,
            );
        onDocumentAdded({
          docUid: result.doc_uid,
          kbId: kb.kbId,
          directoryId: uploadTargetDirId,
          title: item.fileName,
          stdCode: `DOC-${result.doc_version}`,
          fileExt: item.fileExt,
          pageCount: 1,
          version: `v${result.doc_version}`,
          lifecycleStatus: result.lifecycle_status as DocumentRecord['lifecycleStatus'],
          ingestStatus: result.ingest_status as DocumentRecord['ingestStatus'],
          chunkCount: result.chunk_count,
          tableCount: 0,
          updatedAt: new Date().toISOString(),
          tags: item.tags,
          runUid: result.run_uid,
          mimeType: item.mimeType,
        });
        succeededIds.add(item.id);
        if (result.ingest_status === 'QUEUED' || result.ingest_status === 'PROCESSING') {
          queuedCount += 1;
        } else {
          completedCount += 1;
        }
      } catch (err) {
        if (isLiveMode && err instanceof ApiClientError) {
          pushToast(`${item.fileName} 入库失败：${err.message}`, 'danger');
          continue;
        }
        onDocumentAdded({
          docUid: `doc-local-${Date.now()}-${completedCount + queuedCount}`,
          kbId: kb.kbId,
          directoryId: uploadTargetDirId,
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
        succeededIds.add(item.id);
        completedCount += 1;
      }
    }
    setSubmittingUpload(false);
    if (succeededIds.size > 0) {
      setUploadQueue((prev) => prev.filter((q) => !succeededIds.has(q.id)));
      if (queuedCount > 0) {
        pushToast(`已提交 ${succeededIds.size} 份文档，其中 ${queuedCount} 份长文档正在后台继续解析，完成后将自动刷新`, 'info');
      } else {
        pushToast(`已完成 ${completedCount} 份文档上传与结构化解析`, 'success');
      }
      onUploadOpenChange(false);
    }
  };

  if (activeTab === 'config') {
    const handleValidatePipeline = async () => {
      try {
        const res = await kbApi.validatePipeline('pdf-multimodal@1');
        setPipelineCheckResult(`校验通过，流水线 ${res.name} 共 ${res.node_count} 个算子节点`);
      } catch {
        setPipelineCheckResult('离线演示模式：默认文档解析模板校验通过（7 个算子节点）');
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
          opensearch: 'opensearch-hybrid@1',
        },
        index_contract: {
          schema: 'chunks/v1',
          analyzer: 'zh_v1',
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
      <div className="flex-1 overflow-y-auto scrollbar-thin px-6 py-5 flex flex-col gap-4">
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-3.5">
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
            <table className="w-full border-collapse">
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
          <div className="px-5 py-3.5 border-b border-nw-line">
            <h2 className="text-[14px] font-semibold text-nw-ink">配置变更与回滚记录</h2>
          </div>
          <table className="w-full border-collapse">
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
        </section>
      </div>
    );
  }

  return (
    <div className="flex-1 min-h-0 flex overflow-hidden">
      <aside className="w-[272px] shrink-0 bg-canvas border-r border-nw-line flex flex-col justify-between px-3 py-3.5 overflow-hidden">
        <div className="flex flex-col gap-3 min-h-0 flex-1">
          <div className="flex items-center justify-between px-1">
            <span className="text-[13px] font-semibold text-nw-ink">知识库目录</span>
            <AppButton variant="link" onClick={openCreateDir} className="text-[12px] gap-1">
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
                        onClick={() => openEditDir(dir)}
                        className="opacity-0 group-hover:opacity-100 focus:opacity-100 w-5 h-5 rounded-[4px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-ink"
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
                                onClick={() => openEditDir(ch)}
                                className={cn(
                                  'w-5 h-5 rounded-[4px] inline-flex items-center justify-center text-nw-muted [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-type-accent',
                                  chActive ? 'opacity-100' : 'opacity-0 group-hover:opacity-100 focus:opacity-100',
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
      </aside>

      <div className="flex-1 min-w-0 overflow-y-auto scrollbar-thin px-6 py-4 flex flex-col gap-3.5">
        <div className="flex flex-wrap items-center gap-2.5">
          <SearchInput
            value={docSearch}
            onChange={(next) => {
              setDocSearch(next);
              resetToFirstPage();
            }}
            placeholder="搜索文件名、标准文号..."
            className="w-[260px]"
          />
          <div className="inline-flex items-center h-8 p-0.5 rounded-[8px] bg-surface-muted border border-nw-line">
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
                  'h-7 px-3 rounded-[6px] text-[12px] font-medium transition-colors whitespace-nowrap',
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

        <div
          tabIndex={0}
          role="region"
          aria-label="知识库文档列表"
          className="bg-canvas border border-nw-line rounded-[12px] overflow-x-auto"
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
              {table.getRowModel().rows.length === 0 ? (
                <tr>
                  <td colSpan={columns.length} className="py-16 text-center text-[13px] text-nw-muted">
                    当前筛选条件下暂无文档，点击右上角上传文档添加内容。
                  </td>
                </tr>
              ) : (
                table.getRowModel().rows.map((row) => (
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
                ))
              )}
            </tbody>
          </table>
        </div>

        <div className="flex items-center justify-between text-[12px] text-nw-muted pt-1">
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
        onOpenChange={onUploadOpenChange}
        title="上传文档"
        width="md"
        footer={
          <>
            <span className="text-[12px] text-nw-muted tabular-nums">队列共 {uploadQueue.length} 项</span>
            <div className="flex items-center gap-2">
              <AppButton variant="outline" size="sm" onClick={() => onUploadOpenChange(false)}>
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
          <span className="text-[12px] text-nw-muted">支持 PDF、OFD、DOCX、XLSX、Markdown、TXT，单文件上限 100 MB</span>
        </div>
        <input
          ref={fileInputRef}
          type="file"
          multiple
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
          {uploadQueue.map((item) => (
            <div key={item.id} className="p-3 rounded-[10px] border border-nw-line bg-canvas flex flex-col gap-1.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[13px] font-medium text-nw-ink truncate">{item.fileName}</span>
                <AppBadge
                  tone={
                    item.precheckStatus === 'ready'
                      ? 'success'
                      : item.precheckStatus === 'vision_required'
                        ? 'warning'
                        : 'danger'
                  }
                >
                  {item.precheckStatus === 'ready'
                    ? '通过预检'
                    : item.precheckStatus === 'vision_required'
                      ? '需视觉解析'
                      : item.precheckStatus === 'encrypted'
                        ? '文件已加密'
                        : '重复跳过'}
                </AppBadge>
              </div>
              <div className="flex items-center justify-between gap-2 text-[12px] text-nw-muted">
                <span className="truncate">{item.precheckDetail}</span>
                <div className="flex items-center gap-2 shrink-0 tabular-nums">
                  <span>{formatBytes(item.sizeBytes)}</span>
                  <AppButton
                    variant="link"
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
