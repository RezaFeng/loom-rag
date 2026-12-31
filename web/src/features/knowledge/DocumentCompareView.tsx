import { useVirtualizer } from '@tanstack/react-virtual';
import {
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  Cpu,
  Download,
  Eye,
  FileText,
  Maximize2,
  Minimize2,
  Minus,
  Plus,
  RefreshCw,
  Search,
  Table2,
} from 'lucide-react';
import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { toast } from 'sonner';
import {
  downloadDocumentRawFile,
  downloadTextFile,
  fetchDocumentRawBlob,
  formatApiError,
  formatChunkDisplayTags,
  formatChunkDisplayText,
  formatRelativeHeadingPath,
  kbApi,
  mapChunkRecords,
  mapDomOutlineNodes,
  mapTableMeta,
  mapTableQueryResult,
  normalizeRawDocumentFile,
  parseMarkdownTableChunk,
} from '@/api/client';
import { CopyActionButton } from '@/components/CopyActionButton';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { StatusBadge } from '@/components/StatusBadge';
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
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import {
  INITIAL_DOC_CHUNKS,
  INITIAL_DOM_OUTLINE,
  INITIAL_STRUCTURED_TABLES,
  INITIAL_TABLE_QUERY_RESULT,
} from '@/data/demo-data';
import { breakpoints, useMinWidth } from '@/hooks/useMediaQuery';
import { cn, formatBytes } from '@/lib/utils';
import type {
  ContentLayerFlags,
  DocumentChunkView,
  DocumentDiagnosticsInfo,
  DocumentRecord,
  DomOutlineNode,
  OperatorTraceEntry,
  RawDomBlock,
  StructuredTableMeta,
  StructuredTableQueryResult,
} from '@/types/console';
import { buildChunkDomTarget, buildOutlineDomTarget } from './file-viewer-dom-anchor';
import type {
  FileViewerJumpRequest,
  FileViewerMeta,
  FileViewerPaneControls,
} from './FileViewerPane';

const FileViewerPane = lazy(() => import('./FileViewerPane'));

export interface DocumentCompareViewProps {
  doc: DocumentRecord;
  kbId: string;
  isLiveMode: boolean;
}

const LAYER_LABELS: Array<{ key: keyof ContentLayerFlags; label: string }> = [
  { key: 'BODY', label: '正文' },
  { key: 'FURNITURE', label: '页眉页脚' },
  { key: 'NOTES', label: '备注与签章' },
  { key: 'BACKGROUND', label: '背景水印' },
  { key: 'INVISIBLE', label: '隐形层' },
];

const OPERATOR_LABELS: Record<string, string> = {
  'pdf.decode': 'PDF/OFD 原件读取与文本坐标提取',
  'office.decode': 'Office（Word/PPT）结构读取',
  'doc.decode': '文档原件读取与文本提取',
  'sheet.decode': '电子表格（Excel/CSV）工作表读取',
  'text.decode': '纯文本/Markdown/HTML 结构读取',
  'image.decode': '图片与多页扫描件预处理',
  'page.probe': '页面文字层与扫描页检测',
  'vision.resolve': '视觉识别与文字提取',
  'vision.page_parse': '扫描页视觉识别',
  'vision.figure_parse': '图表与插图视觉理解',
  'dom.assemble': '文档结构树组装与引用识别',
  'table.normalize': '表格结构规范化',
  'structure.repair': '跨页表格与段落结构修复',
  'chunk.hybrid': '层级切分与表格安全切分',
  'tag.skeleton': '文档与章节自动打标',
  'index.prepare': '检索索引数据打包',
  'ontology.link': '概念词与规则关联',
};

function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return '0 ms';
  if (ms < 1000) return `${ms < 10 ? ms.toFixed(1) : Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(2)} 秒`;
  const mins = Math.floor(ms / 60_000);
  const secs = ((ms % 60_000) / 1000).toFixed(1);
  return `${mins} 分 ${secs} 秒`;
}

function getEntrySizeBytes(entry: Record<string, unknown>): number {
  const raw =
    entry.uncompressed_size ?? entry.compressed_size ?? entry.size_bytes ?? entry.size ?? 0;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? n : 0;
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

function flattenDomBlocks(
  rawNodes: Array<Record<string, unknown>>,
  out: RawDomBlock[] = [],
): RawDomBlock[] {
  for (const node of rawNodes) {
    const nodeId = String(node.node_id ?? node.nodeId ?? `n-${out.length + 1}`);
    const parentId = node.parent_id ? String(node.parent_id) : undefined;
    const kind = String(node.kind ?? 'paragraph');
    const title = String(node.title ?? '');
    const text = String(node.text ?? '');
    const level = Math.max(1, Math.min(8, Number(node.level ?? 1)));
    const layer = normalizeLayer(node.layer);
    const pageNo = Math.max(1, Number(node.page_no ?? 1));
    const bbox =
      Array.isArray(node.bbox) && node.bbox.length === 4
        ? (node.bbox.map(Number) as [number, number, number, number])
        : undefined;
    const rawTable = Array.isArray(node.table_rows)
      ? (node.table_rows as unknown[]).map((row) =>
          Array.isArray(row) ? row.map((c) => String(c ?? '')) : [],
        )
      : undefined;

    if (title.trim() || text.trim() || (rawTable && rawTable.length > 0)) {
      out.push({
        nodeId,
        parentId,
        kind,
        title,
        text,
        level,
        layer,
        pageNo,
        bbox,
        tableRows: rawTable,
      });
    }

    if (Array.isArray(node.children) && node.children.length > 0) {
      flattenDomBlocks(node.children as Array<Record<string, unknown>>, out);
    }
  }
  return out;
}

function summarizeOperatorDetail(
  op: string,
  detail: Record<string, unknown>,
  diagnostics?: DocumentDiagnosticsInfo,
): string {
  const baseOp = op.split('@')[0];
  const metrics = (
    detail.metrics && typeof detail.metrics === 'object' ? detail.metrics : detail
  ) as Record<string, unknown>;
  const parts: string[] = [];

  if (detail.reason && (detail.degraded || detail.skipped)) {
    return String(detail.reason);
  }

  switch (baseOp) {
    case 'pdf.decode':
    case 'office.decode':
    case 'doc.decode':
    case 'sheet.decode':
    case 'text.decode':
    case 'image.decode': {
      const fmt = metrics.doc_format ?? detail.doc_format;
      if (fmt) parts.push(String(fmt).toUpperCase());
      if (typeof metrics.input_bytes === 'number' && metrics.input_bytes > 0) {
        parts.push(formatBytes(metrics.input_bytes));
      }
      const pages = metrics.page_count ?? metrics.total_pages ?? detail.page_count;
      if (typeof pages === 'number' && pages > 0) parts.push(`${pages} 页`);
      return parts.join(' · ') || '原件读取完成';
    }
    case 'page.probe': {
      const digital = Number(metrics.digital_pages ?? 0);
      const scan = Number(metrics.scan_pages ?? 0);
      const garbled = Number(metrics.garbled_pages ?? 0);
      if (digital + scan + garbled > 0) {
        return `数字页 ${digital} · 扫描页 ${scan} · 乱码页 ${garbled}`;
      }
      const count = detail.page_probe_count ?? metrics.total_pages ?? detail.page_count;
      return typeof count === 'number' ? `完成 ${count} 页检测` : '页面检测完成';
    }
    case 'vision.page_parse':
    case 'vision.resolve': {
      const vm = diagnostics?.visionMetrics ?? {};
      const visionPages = Number(
        detail.vision_pages ??
          metrics.vision_pages ??
          vm.vision_pages ??
          vm.resolved_pages ??
          metrics.resolved_pages ??
          metrics.scan_pages ??
          0,
      );
      return visionPages > 0 ? `视觉识别 ${visionPages} 页` : '全为文字页，跳过视觉识别';
    }
    case 'dom.assemble': {
      if (typeof detail.root_node_count === 'number') {
        parts.push(`组装 ${detail.root_node_count} 个章节节点`);
      }
      if (typeof detail.relation_count === 'number' && detail.relation_count > 0) {
        parts.push(`${detail.relation_count} 条引用`);
      }
      if (typeof detail.total_tokens === 'number' && detail.total_tokens > 0) {
        parts.push(`${detail.total_tokens.toLocaleString()} 字`);
      }
      return parts.join(' · ') || '结构组装完成';
    }
    case 'structure.repair': {
      const rm = diagnostics?.repairMetrics ?? {};
      const merged = Number(detail.merged_tables ?? rm.merged_tables ?? 0);
      const headings = Number(detail.repaired_headings ?? rm.repaired_headings ?? 0);
      const fixed = Number(detail.fixed_nodes ?? rm.fixed_nodes ?? 0);
      if (merged > 0) parts.push(`合并跨页表 ${merged} 处`);
      if (headings > 0) parts.push(`修复标题 ${headings} 处`);
      if (fixed > 0) parts.push(`修正节点 ${fixed} 处`);
      return parts.join(' · ') || '结构校验通过，无需修复';
    }
    case 'vision.figure_parse': {
      const vm = diagnostics?.visionMetrics ?? {};
      const figs = Number(
        detail.figure_count ??
          metrics.figure_count ??
          detail.parsed_figures ??
          vm.figures_parsed ??
          vm.parsed_figures ??
          0,
      );
      return figs > 0 ? `解析 ${figs} 张插图` : '未发现需视觉解析的插图';
    }
    case 'table.normalize': {
      const tables = Number(
        detail.normalized_tables ?? metrics.normalized_tables ?? detail.table_count ?? 0,
      );
      return tables > 0 ? `规范化 ${tables} 张表格` : '表格结构规范化完成';
    }
    case 'chunk.hybrid': {
      if (typeof detail.count === 'number') parts.push(`产出 ${detail.count} 条切片`);
      if (typeof detail.table_chunk_count === 'number' && detail.table_chunk_count > 0) {
        parts.push(`含 ${detail.table_chunk_count} 条表格切片`);
      }
      if (typeof detail.total_tokens === 'number' && detail.total_tokens > 0) {
        parts.push(`${detail.total_tokens.toLocaleString()} 字`);
      }
      return parts.join(' · ') || '切片完成';
    }
    case 'tag.skeleton': {
      const tagged = Number(detail.tagged_count ?? metrics.tagged_count ?? detail.tag_count ?? 0);
      return tagged > 0 ? `提取 ${tagged} 项标签` : '跳过或无需额外打标';
    }
    case 'index.prepare': {
      if (typeof detail.chunk_count === 'number') {
        parts.push(`封装 ${detail.chunk_count} 条检索索引`);
      }
      if (typeof detail.total_tokens === 'number' && detail.total_tokens > 0) {
        parts.push(`${detail.total_tokens.toLocaleString()} 字`);
      }
      return parts.join(' · ') || '索引数据打包完成';
    }
    case 'ontology.link': {
      const om = diagnostics?.ontologyMetrics ?? {};
      const linked = Number(detail.linked_count ?? om.linked_count ?? 0);
      return linked > 0 ? `关联 ${linked} 项概念规则` : '概念与规则关联完成';
    }
    default:
      return detail.reason ? String(detail.reason) : '执行完成';
  }
}

function getEntryBaseName(entryName: string): string {
  const parts = entryName.split('/');
  return parts[parts.length - 1] || entryName;
}

const ARCHIVE_EXT_MIME_MAP: Record<string, string> = {
  jpg: 'image/jpeg',
  jpeg: 'image/jpeg',
  png: 'image/png',
  gif: 'image/gif',
  webp: 'image/webp',
  bmp: 'image/bmp',
  svg: 'image/svg+xml',
  tif: 'image/tiff',
  tiff: 'image/tiff',
  emf: 'image/x-emf',
  wmf: 'image/x-wmf',
  json: 'application/json',
  html: 'text/html',
  htm: 'text/html',
  txt: 'text/plain',
  md: 'text/markdown',
};

function getEntryExtension(entryName: string): string {
  const dotIdx = entryName.lastIndexOf('.');
  return dotIdx >= 0 ? entryName.slice(dotIdx + 1).toLowerCase() : '';
}

function inferArchiveMimeType(entryName: string, serverContentType?: string | null): string {
  const normalizedServer = (serverContentType ?? '').split(';')[0]?.trim().toLowerCase() ?? '';
  if (normalizedServer && normalizedServer !== 'application/octet-stream') {
    return normalizedServer;
  }
  const ext = getEntryExtension(entryName);
  return ARCHIVE_EXT_MIME_MAP[ext] ?? 'application/octet-stream';
}

function isNativeImageMime(mime: string): boolean {
  return (
    mime === 'image/jpeg' ||
    mime === 'image/png' ||
    mime === 'image/gif' ||
    mime === 'image/webp' ||
    mime === 'image/bmp' ||
    mime === 'image/svg+xml'
  );
}

function isTiffMime(mime: string): boolean {
  return mime === 'image/tiff';
}

function isMetafileEntry(entryName: string, mime?: string): boolean {
  const ext = getEntryExtension(entryName);
  if (ext === 'emf' || ext === 'wmf') return true;
  const norm = (mime ?? '').toLowerCase();
  return norm.includes('emf') || norm.includes('wmf');
}

function base64ToBytes(base64: string): Uint8Array {
  const binary = window.atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = '';
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    const slice = bytes.subarray(i, i + chunkSize);
    binary += String.fromCharCode(...slice);
  }
  return window.btoa(binary);
}

function findSequence(haystack: Uint8Array, needle: number[], fromIndex = 0): number {
  const maxStart = haystack.length - needle.length;
  for (let i = fromIndex; i <= maxStart; i += 1) {
    let matched = true;
    for (let j = 0; j < needle.length; j += 1) {
      if (haystack[i + j] !== needle[j]) {
        matched = false;
        break;
      }
    }
    if (matched) return i;
  }
  return -1;
}

function findLastSequence(haystack: Uint8Array, needle: number[], minIndex: number): number {
  for (let i = haystack.length - needle.length; i >= minIndex; i -= 1) {
    let matched = true;
    for (let j = 0; j < needle.length; j += 1) {
      if (haystack[i + j] !== needle[j]) {
        matched = false;
        break;
      }
    }
    if (matched) return i;
  }
  return -1;
}

function extractEmbeddedRasterFromEmf(bytes: Uint8Array): { mime: string; base64: string } | null {
  // EMF+ / GDI comment 内嵌标准 PNG（签名 89 50 4E 47 0D 0A 1A 0A .. IEND + 4B CRC）
  const pngSig = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
  const pngIend = [0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82];
  const pngStart = findSequence(bytes, pngSig);
  if (pngStart >= 0) {
    const pngEnd = findSequence(bytes, pngIend, pngStart + pngSig.length);
    if (pngEnd > pngStart) {
      const pngBytes = bytes.subarray(pngStart, pngEnd + pngIend.length);
      return { mime: 'image/png', base64: bytesToBase64(pngBytes) };
    }
  }

  // 部分 EMF 内嵌 JPEG（FF D8 FF .. 最后一个 FF D9）
  const jpegStart = findSequence(bytes, [0xff, 0xd8, 0xff]);
  if (jpegStart >= 0) {
    const jpegEnd = findLastSequence(bytes, [0xff, 0xd9], jpegStart + 3);
    if (jpegEnd > jpegStart + 16) {
      const jpegBytes = bytes.subarray(jpegStart, jpegEnd + 2);
      return { mime: 'image/jpeg', base64: bytesToBase64(jpegBytes) };
    }
  }
  return null;
}

function triggerBase64Download(fileName: string, base64: string, contentType: string): void {
  const bytes = base64ToBytes(base64);
  const buffer = bytes.buffer.slice(
    bytes.byteOffset,
    bytes.byteOffset + bytes.byteLength,
  ) as ArrayBuffer;
  const blob = new Blob([buffer], { type: contentType || 'application/octet-stream' });
  const url = URL.createObjectURL(blob);
  const anchor = document.createElement('a');
  anchor.href = url;
  anchor.download = fileName;
  anchor.click();
  window.setTimeout(() => {
    if (typeof URL.revokeObjectURL === 'function') URL.revokeObjectURL(url);
  }, 1000);
}

function parseOutlinePageNo(pageRange: string | undefined, fallback = 1): number {
  const matched = String(pageRange ?? '').match(/\d+/);
  return matched ? Math.max(1, Number(matched[0])) : fallback;
}

interface OutlineTreeNodeProps {
  node: DomOutlineNode;
  depth: number;
  activeNodeId: string;
  onJump: (nodeId: string, targetPage: number, title: string) => void;
}

function OutlineTreeNode({ node, depth, activeNodeId, onJump }: OutlineTreeNodeProps) {
  const children = node.children ?? [];
  const hasChildren = children.length > 0;
  const [open, setOpen] = useState(depth <= 4);
  const isActive = activeNodeId === node.nodeId;
  const targetPage = parseOutlinePageNo(node.pageRange, 1);

  return (
    <div className="flex flex-col">
      <div
        className={cn(
          'group flex min-h-7.5 items-center gap-1 rounded-md pr-2 transition-colors',
          depth === 1 ? 'py-1' : 'py-0.5',
          isActive
            ? 'bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
            : 'hover:bg-[var(--nw-surface-muted)]',
        )}
      >
        {hasChildren ? (
          <button
            type="button"
            aria-label={open ? '收起子章节' : '展开子章节'}
            aria-expanded={open}
            onClick={(e) => {
              e.stopPropagation();
              setOpen((prev) => !prev);
            }}
            className="inline-flex size-5 shrink-0 cursor-pointer items-center justify-center rounded-sm text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            {open ? <ChevronDown className="size-3.5" /> : <ChevronRight className="size-3.5" />}
          </button>
        ) : (
          <span className="inline-flex size-5 shrink-0 items-center justify-center">
            <span
              className={cn(
                'rounded-full',
                depth <= 2 ? 'size-1.5 bg-muted-foreground/50' : 'size-1 bg-muted-foreground/40',
                isActive && 'bg-primary',
              )}
            />
          </span>
        )}
        <button
          type="button"
          title={node.title}
          onClick={() => onJump(node.nodeId, targetPage, node.title)}
          className={cn(
            'min-w-0 flex-1 cursor-pointer truncate py-0.5 text-left',
            depth === 1
              ? 'text-ui font-semibold text-foreground'
              : depth === 2
                ? 'text-xs font-medium text-foreground'
                : 'text-xs text-muted-foreground',
            isActive && 'font-semibold text-[var(--nw-type-accent)]',
          )}
        >
          {node.title}
        </button>
      </div>
      {hasChildren && open && (
        <div className="mt-0.5 ml-2.5 flex flex-col gap-0.5 border-l border-border pl-2.5">
          {children.map((child) => (
            <OutlineTreeNode
              key={child.nodeId}
              node={child}
              depth={depth + 1}
              activeNodeId={activeNodeId}
              onJump={onJump}
            />
          ))}
        </div>
      )}
    </div>
  );
}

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

function shallowEqualFileViewerMeta(a: FileViewerMeta, b: FileViewerMeta): boolean {
  return (
    a.ready === b.ready &&
    a.loading === b.loading &&
    a.page === b.page &&
    a.zoomPercent === b.zoomPercent &&
    a.canZoomIn === b.canZoomIn &&
    a.canZoomOut === b.canZoomOut &&
    a.canResetZoom === b.canResetZoom &&
    a.searchTotal === b.searchTotal &&
    a.searchIndex === b.searchIndex &&
    a.fullscreen === b.fullscreen &&
    a.error === b.error
  );
}

interface VirtualizedChunkListProps {
  chunks: DocumentChunkView[];
  docTitle: string;
  selectedChunkUid: string;
  hasMore: boolean;
  loadingMore: boolean;
  totalChunks: number;
  loadedChunksCount: number;
  onSelectChunk: (chunk: DocumentChunkView) => void;
  onLoadMore: () => void;
}

function VirtualizedChunkList({
  chunks,
  docTitle,
  selectedChunkUid,
  hasMore,
  loadingMore,
  totalChunks,
  loadedChunksCount,
  onSelectChunk,
  onLoadMore,
}: VirtualizedChunkListProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: chunks.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 176,
    overscan: 6,
    initialRect: { width: 520, height: 720 },
    observeElementRect: observeNonZeroElementRect,
    measureElement: (el) => {
      const h = el.getBoundingClientRect().height;
      return h > 0 ? h : 176;
    },
  });
  const virtualItems = virtualizer.getVirtualItems();

  return (
    <div ref={scrollRef} role="tabpanel" className="flex-1 overflow-y-auto overscroll-contain p-4">
      <div
        style={{ height: `${virtualizer.getTotalSize()}px`, position: 'relative', width: '100%' }}
      >
        {virtualItems.map((vRow) => {
          const chunk = chunks[vRow.index];
          const selected = chunk.chunkUid === selectedChunkUid;
          const sectionTitle = formatRelativeHeadingPath(chunk.headingPath, docTitle);
          const displayBody = formatChunkDisplayText(chunk.chunkText, chunk.headingPath, docTitle);
          const inlineTable = chunk.tableSummary ? parseMarkdownTableChunk(displayBody) : null;
          const leadingBody = inlineTable ? inlineTable.prefixText : displayBody;
          const trailingBody = inlineTable ? inlineTable.suffixText : '';
          const displayTags = formatChunkDisplayTags(chunk.tagFacets, 4);
          return (
            <div
              key={chunk.chunkUid}
              data-index={vRow.index}
              ref={virtualizer.measureElement}
              style={{
                position: 'absolute',
                top: 0,
                left: 0,
                width: '100%',
                transform: `translateY(${vRow.start}px)`,
              }}
              className="pb-3"
            >
              <article
                role="button"
                tabIndex={0}
                aria-pressed={selected}
                onClick={() => onSelectChunk(chunk)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    onSelectChunk(chunk);
                  }
                }}
                className={cn(
                  'flex cursor-pointer flex-col gap-2 rounded-xl border p-4 transition-colors',
                  selected
                    ? 'border-primary bg-[var(--nw-surface-muted)] ring-1 ring-primary/20'
                    : 'border-border bg-card hover:border-[var(--nw-border-strong)]',
                )}
              >
                <div className="flex items-center justify-between gap-2">
                  <div className="flex min-w-0 items-center gap-2">
                    <StatusBadge
                      tone={
                        chunk.kind === 'seal_note'
                          ? 'warning'
                          : chunk.kind === 'table'
                            ? 'info'
                            : 'neutral'
                      }
                    >
                      {chunk.kind === 'seal_note'
                        ? '印章/批注'
                        : `#${String(chunk.chunkIndex + 1).padStart(2, '0')}`}
                    </StatusBadge>
                    {sectionTitle && (
                      <span className="truncate text-xs font-semibold text-foreground">
                        {sectionTitle}
                      </span>
                    )}
                  </div>
                  <span className="text-[11px] whitespace-nowrap text-muted-foreground tabular-nums">
                    第 {chunk.pageStart} 页 {chunk.tokenCount} 字
                  </span>
                </div>

                {leadingBody && (
                  <p className="text-xs leading-relaxed break-words whitespace-pre-wrap text-muted-foreground">
                    {leadingBody}
                  </p>
                )}

                {chunk.tableSummary && (
                  <div className="mt-1 overflow-x-auto rounded-lg border border-border">
                    <table className="w-full border-collapse text-[11px]">
                      <thead>
                        <tr className="border-b border-border bg-[var(--nw-surface-muted)] text-left text-muted-foreground">
                          {chunk.tableSummary.headers.map((h, hi) => (
                            <th
                              key={`${hi}-${h}`}
                              className="px-2.5 py-1.5 font-medium whitespace-nowrap"
                            >
                              {h}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {chunk.tableSummary.rows.map((r, i) => (
                          <tr
                            key={i}
                            className="border-b border-[var(--nw-border-subtle)] last:border-b-0"
                          >
                            {r.map((cell, ci) => (
                              <td
                                key={ci}
                                className="px-2.5 py-1.5 align-top break-words text-foreground"
                              >
                                {cell}
                              </td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}

                {trailingBody && (
                  <p className="text-xs leading-relaxed break-words whitespace-pre-wrap text-muted-foreground">
                    {trailingBody}
                  </p>
                )}

                {displayTags.length > 0 && (
                  <div className="flex flex-wrap gap-1.5 pt-0.5">
                    {displayTags.map((tag) => (
                      <StatusBadge key={tag} tone="neutral" dense>
                        {tag}
                      </StatusBadge>
                    ))}
                  </div>
                )}
              </article>
            </div>
          );
        })}
      </div>
      {hasMore && (
        <div className="flex justify-center pt-2 pb-4">
          <Button variant="outline" size="sm" loading={loadingMore} onClick={onLoadMore}>
            {loadingMore
              ? '加载中...'
              : `加载更多切片（已加载 ${loadedChunksCount} / ${totalChunks}）`}
          </Button>
        </div>
      )}
    </div>
  );
}

interface VirtualizedTableResultProps {
  result: StructuredTableQueryResult;
}

function VirtualizedTableResult({ result }: VirtualizedTableResultProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const virtualizer = useVirtualizer({
    count: result.rows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => 36,
    overscan: 8,
    initialRect: { width: 520, height: 360 },
    observeElementRect: observeNonZeroElementRect,
  });
  const virtualItems = virtualizer.getVirtualItems();
  const paddingTop = virtualItems.length > 0 ? virtualItems[0].start : 0;
  const paddingBottom =
    virtualItems.length > 0
      ? Math.max(0, virtualizer.getTotalSize() - virtualItems[virtualItems.length - 1].end)
      : 0;

  return (
    <div
      ref={scrollRef}
      className="max-h-[420px] overflow-auto overscroll-contain rounded-xl border border-border bg-card"
    >
      <table className="w-full border-collapse text-xs">
        <thead>
          <tr className="sticky top-0 z-10 border-b border-border bg-[var(--nw-surface-muted)] text-left">
            {result.columns.map((col) => (
              <th
                key={col}
                className="px-3 py-2 text-xs font-semibold whitespace-nowrap text-muted-foreground"
              >
                {col}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {paddingTop > 0 && (
            <tr aria-hidden="true">
              <td
                colSpan={Math.max(1, result.columns.length)}
                style={{ height: `${paddingTop}px`, padding: 0 }}
              />
            </tr>
          )}
          {virtualItems.map((vRow) => {
            const r = result.rows[vRow.index];
            return (
              <tr
                key={vRow.index}
                className="h-9 border-b border-[var(--nw-border-subtle)] last:border-b-0"
              >
                {result.columns.map((col) => (
                  <td
                    key={col}
                    className="px-3 py-1.5 whitespace-nowrap text-foreground tabular-nums"
                  >
                    {String(r[col] ?? '—')}
                  </td>
                ))}
              </tr>
            );
          })}
          {paddingBottom > 0 && (
            <tr aria-hidden="true">
              <td
                colSpan={Math.max(1, result.columns.length)}
                style={{ height: `${paddingBottom}px`, padding: 0 }}
              />
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}

export function DocumentCompareView({ doc, kbId, isLiveMode }: DocumentCompareViewProps) {
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const [mobilePane, setMobilePane] = useState<'preview' | 'analysis'>('preview');
  const [viewMode, setViewMode] = useState<'viewer' | 'structured'>('viewer');

  const [rightTab, setRightTab] = useState<'chunks' | 'outline' | 'tables' | 'diag'>('chunks');
  const [pageNo, setPageNo] = useState(isLiveMode ? 1 : Math.min(3, Math.max(1, doc.pageCount)));
  const [domProbePages, setDomProbePages] = useState(0);
  const [zoom, setZoom] = useState(100);
  const [search, setSearch] = useState('');
  const [selectedChunkUid, setSelectedChunkUid] = useState<string>('');
  const [activeNodeId, setActiveNodeId] = useState<string>('');
  const [jumpTick, setJumpTick] = useState(0);
  const [jumpRequest, setJumpRequest] = useState<FileViewerJumpRequest | null>(null);
  const [rawReloadTick, setRawReloadTick] = useState(0);
  const [layers, setLayers] = useState<ContentLayerFlags>({
    BODY: true,
    FURNITURE: false,
    BACKGROUND: false,
    INVISIBLE: false,
    NOTES: true,
  });

  const [chunks, setChunks] = useState<DocumentChunkView[]>(isLiveMode ? [] : INITIAL_DOC_CHUNKS);
  const [totalChunks, setTotalChunks] = useState<number>(
    isLiveMode ? 0 : INITIAL_DOC_CHUNKS.length,
  );
  const [chunkPage, setChunkPage] = useState(1);
  const [loadingMoreChunks, setLoadingMoreChunks] = useState(false);
  const [outline, setOutline] = useState<DomOutlineNode[]>(isLiveMode ? [] : INITIAL_DOM_OUTLINE);
  const [domBlocks, setDomBlocks] = useState<RawDomBlock[]>([]);
  const [tables, setTables] = useState<StructuredTableMeta[]>(
    isLiveMode ? [] : INITIAL_STRUCTURED_TABLES,
  );
  const [tableResult, setTableResult] = useState<StructuredTableQueryResult | null>(
    isLiveMode ? null : INITIAL_TABLE_QUERY_RESULT,
  );
  const [activeTableUid, setActiveTableUid] = useState<string>('');
  const [loadingTableUid, setLoadingTableUid] = useState<string>('');
  const [domError, setDomError] = useState<string | null>(null);
  const [domRetryTick, setDomRetryTick] = useState(0);
  const [docpackError, setDocpackError] = useState<string | null>(null);
  const [docpackRetryTick, setDocpackRetryTick] = useState(0);
  const [obsExpanded, setObsExpanded] = useState(true);
  const [docpackExpanded, setDocpackExpanded] = useState(false);
  const [docpackActionName, setDocpackActionName] = useState('');
  const [docpackPreview, setDocpackPreview] = useState<{
    name: string;
    content: string;
    contentType: string;
    encoding: 'json' | 'utf-8' | 'base64';
    sizeBytes: number;
    previewKind: 'image' | 'tiff' | 'html' | 'text' | 'unsupported';
    previewImageSrc?: string;
    previewFile?: File;
    convertedFromMetafile?: boolean;
    unsupportedReason?: string;
  } | null>(null);
  const [previewHtmlMode, setPreviewHtmlMode] = useState<'render' | 'source'>('render');
  const [docpackEntries, setDocpackEntries] = useState<Array<Record<string, unknown>>>(
    isLiveMode
      ? []
      : [
          { name: 'dom.json', size_bytes: 14280, compression: 'zstd' },
          { name: 'chunks.json', size_bytes: 48210, compression: 'zstd' },
          { name: 'tables/t1.html', size_bytes: 6140, compression: 'store' },
        ],
  );
  const [domWarnings, setDomWarnings] = useState<Array<Record<string, unknown>>>([]);
  const [diagnostics, setDiagnostics] = useState<DocumentDiagnosticsInfo>({
    pipelineName: isLiveMode ? undefined : 'pdf-multimodal',
    operatorTraces: isLiveMode
      ? []
      : [
          {
            nodeId: 'pages',
            op: 'pdf.decode@1.0.0',
            status: 'ok',
            durationMs: 42.3,
            detail: { doc_format: 'pdf', page_count: 12 },
          },
          {
            nodeId: 'probed',
            op: 'page.probe@1.0.0',
            status: 'ok',
            durationMs: 8.1,
            detail: { total_pages: 12, digital_pages: 12, scan_pages: 0, garbled_pages: 0 },
          },
          {
            nodeId: 'chunks',
            op: 'chunk.hybrid@1.0.0',
            status: 'ok',
            durationMs: 14.5,
            detail: { count: 4, total_tokens: 1820 },
          },
        ],
  });
  const [rawFileState, setRawFileState] = useState<{
    key: string;
    file: File | null;
    loading: boolean;
    error: string | null;
  }>({
    key: '',
    file: null,
    loading: false,
    error: null,
  });
  const [viewerMeta, setViewerMeta] = useState<FileViewerMeta>({
    ready: false,
    loading: false,
    page: undefined,
    zoomPercent: 100,
    canZoomIn: true,
    canZoomOut: true,
    canResetZoom: false,
    searchTotal: 0,
    searchIndex: -1,
    fullscreen: false,
    error: null,
  });

  const viewerControlRef = useRef<FileViewerPaneControls>(null);
  const domLoadedKeyRef = useRef<string>('');
  const docpackLoadedKeyRef = useRef<string>('');

  const isParsing =
    isLiveMode && (doc.ingestStatus === 'QUEUED' || doc.ingestStatus === 'PROCESSING');
  const docDataKey = `${kbId}:${doc.docUid}:${doc.version}:${doc.ingestStatus}`;
  const rawFileKey = `${kbId}:${doc.docUid}:${doc.version}:${rawReloadTick}`;
  const activeRawFile = rawFileState.key === rawFileKey ? rawFileState.file : null;
  const rawFileLoading =
    isLiveMode && !isParsing && (rawFileState.key !== rawFileKey || rawFileState.loading);
  const rawFileError = rawFileState.key === rawFileKey ? rawFileState.error : null;

  const handleViewerMetaChange = useCallback((meta: FileViewerMeta) => {
    setViewerMeta((prev) => (shallowEqualFileViewerMeta(prev, meta) ? prev : meta));
    if (typeof meta.page === 'number' && meta.page >= 1) {
      setPageNo((prev) => (prev === meta.page ? prev : meta.page!));
    }
  }, []);

  useEffect(() => {
    domLoadedKeyRef.current = '';
    docpackLoadedKeyRef.current = '';
    let active = true;
    Promise.allSettled([
      kbApi.getDocumentChunks(kbId, doc.docUid, 1, 100),
      kbApi.listTables(kbId, doc.docUid),
      kbApi.getDocument(kbId, doc.docUid),
    ]).then(([chunkRes, tblRes, detailRes]) => {
      if (!active) return;
      if (chunkRes.status === 'fulfilled') {
        const mapped = mapChunkRecords(chunkRes.value.records);
        setChunks(mapped);
        setTotalChunks(
          typeof chunkRes.value.total === 'number' ? chunkRes.value.total : mapped.length,
        );
        setChunkPage(1);
        if (mapped.length > 0) {
          setSelectedChunkUid(mapped[0].chunkUid);
          setActiveNodeId(mapped[0].nodeId);
        }
      } else if (!isLiveMode) {
        setChunks(INITIAL_DOC_CHUNKS);
        setTotalChunks(INITIAL_DOC_CHUNKS.length);
        setSelectedChunkUid('chk-02');
      }

      if (tblRes.status === 'fulfilled') {
        setTables(mapTableMeta(tblRes.value));
      } else if (!isLiveMode) {
        setTables(INITIAL_STRUCTURED_TABLES);
      }

      if (detailRes.status === 'fulfilled' && detailRes.value) {
        const d = detailRes.value;
        const rawTraces = Array.isArray(d.operator_traces)
          ? (d.operator_traces as Array<Record<string, unknown>>)
          : [];
        const traces: OperatorTraceEntry[] = rawTraces.map((tr, idx) => ({
          nodeId: String(tr.node_id ?? `step-${idx + 1}`),
          op: String(tr.op ?? 'unknown'),
          status: String(tr.status ?? 'ok'),
          durationMs: Number(tr.duration_ms ?? 0),
          detail:
            tr.detail && typeof tr.detail === 'object'
              ? (tr.detail as Record<string, unknown>)
              : {},
        }));
        setDiagnostics({
          latestRunUid: d.latest_run_uid ? String(d.latest_run_uid) : undefined,
          pipelineName: d.pipeline_name ? String(d.pipeline_name) : undefined,
          compiledDigest: d.compiled_digest ? String(d.compiled_digest) : undefined,
          operatorTraces: traces,
          visionMetrics:
            d.vision_metrics && typeof d.vision_metrics === 'object'
              ? (d.vision_metrics as Record<string, unknown>)
              : undefined,
          repairMetrics:
            d.repair_metrics && typeof d.repair_metrics === 'object'
              ? (d.repair_metrics as Record<string, unknown>)
              : undefined,
          ontologyMetrics:
            d.ontology_metrics && typeof d.ontology_metrics === 'object'
              ? (d.ontology_metrics as Record<string, unknown>)
              : undefined,
        });
      }
    });
    return () => {
      active = false;
    };
  }, [doc.docUid, doc.ingestStatus, doc.version, kbId, isLiveMode]);

  useEffect(() => {
    const needsDom = viewMode === 'structured' || rightTab === 'outline';
    if (!needsDom || !isLiveMode) return;
    if (domLoadedKeyRef.current === docDataKey && domRetryTick === 0) return;
    let active = true;
    kbApi
      .getDocumentDom(kbId, doc.docUid)
      .then((domVal) => {
        if (!active) return;
        domLoadedKeyRef.current = docDataKey;
        setDomError(null);
        const treeObj = domVal.tree as Record<string, unknown> | undefined;
        if (Array.isArray(treeObj?.root_nodes)) {
          const rawRoots = treeObj.root_nodes as Array<Record<string, unknown>>;
          setOutline(mapDomOutlineNodes(rawRoots));
          setDomBlocks(flattenDomBlocks(rawRoots));
        }
        if (Array.isArray(treeObj?.page_probes)) {
          setDomProbePages(treeObj.page_probes.length);
        }
        setDomWarnings(Array.isArray(domVal.warnings) ? domVal.warnings : []);
      })
      .catch((err) => {
        if (!active) return;
        setDomError(formatApiError(err, '读取文档结构失败'));
      });
    return () => {
      active = false;
    };
  }, [viewMode, rightTab, isLiveMode, kbId, doc.docUid, docDataKey, domRetryTick]);

  useEffect(() => {
    if (rightTab !== 'diag' || !isLiveMode) return;
    if (docpackLoadedKeyRef.current === docDataKey && docpackRetryTick === 0) return;
    let active = true;
    kbApi
      .getDocumentDocpack(kbId, doc.docUid)
      .then((dpVal) => {
        if (!active) return;
        docpackLoadedKeyRef.current = docDataKey;
        setDocpackError(null);
        setDocpackEntries(dpVal.entries);
      })
      .catch((err) => {
        if (!active) return;
        setDocpackError(formatApiError(err, '读取归档包清单失败'));
      });
    return () => {
      active = false;
    };
  }, [rightTab, isLiveMode, kbId, doc.docUid, docDataKey, docpackRetryTick]);

  useEffect(() => {
    if (!isLiveMode || isParsing) return;
    const controller = new AbortController();
    const reqKey = rawFileKey;

    fetchDocumentRawBlob(kbId, doc.docUid, controller.signal)
      .then(async ({ blob, contentType }) => {
        const normalized = await normalizeRawDocumentFile(blob, doc.title, contentType);
        if (controller.signal.aborted) return;
        setRawFileState({
          key: reqKey,
          file: normalized,
          loading: false,
          error: null,
        });
      })
      .catch((err) => {
        if (controller.signal.aborted) return;
        setRawFileState({
          key: reqKey,
          file: null,
          loading: false,
          error: err instanceof Error ? err.message : '原件加载失败',
        });
      });

    return () => {
      controller.abort();
    };
  }, [kbId, doc.docUid, doc.title, doc.version, isLiveMode, isParsing, rawFileKey]);

  const selectedChunk = useMemo(
    () => chunks.find((c) => c.chunkUid === selectedChunkUid) ?? null,
    [chunks, selectedChunkUid],
  );

  useEffect(() => {
    if (jumpTick === 0 || viewMode !== 'structured') return;
    const rafId = window.requestAnimationFrame(() => {
      const candidateIds = [
        activeNodeId,
        selectedChunk?.nodeId,
        selectedChunk?.parentNodeId,
      ].filter(Boolean) as string[];
      let targetEl: HTMLElement | null = null;
      for (const nid of candidateIds) {
        targetEl = document.getElementById(`dom-node-${nid}`);
        if (targetEl) break;
      }
      if (targetEl && typeof targetEl.scrollIntoView === 'function') {
        targetEl.scrollIntoView({ behavior: 'smooth', block: 'center' });
      }
    });
    return () => window.cancelAnimationFrame(rafId);
  }, [jumpTick, viewMode, pageNo, activeNodeId, selectedChunk]);

  const loadMoreChunks = async () => {
    if (loadingMoreChunks || chunks.length >= totalChunks) return;
    setLoadingMoreChunks(true);
    try {
      const nextPage = chunkPage + 1;
      const res = await kbApi.getDocumentChunks(kbId, doc.docUid, nextPage, 100);
      const mapped = mapChunkRecords(res.records);
      setChunks((prev) => {
        const seen = new Set(prev.map((c) => c.chunkUid));
        return [...prev, ...mapped.filter((c) => !seen.has(c.chunkUid))];
      });
      setChunkPage(nextPage);
      if (typeof res.total === 'number') setTotalChunks(res.total);
    } catch {
      toast.warning('加载更多切片失败，请稍后重试');
    } finally {
      setLoadingMoreChunks(false);
    }
  };

  const filteredChunks = useMemo(() => {
    if (!search.trim()) return chunks;
    const q = search.trim().toLowerCase();
    return chunks.filter(
      (c) => c.chunkText.toLowerCase().includes(q) || c.headingPath.toLowerCase().includes(q),
    );
  }, [chunks, search]);

  const runTableQuery = async (tableUid: string) => {
    setLoadingTableUid(tableUid);
    setActiveTableUid(tableUid);
    try {
      const raw = await kbApi.queryTable(kbId, tableUid, { limit: 20, auto_correct_columns: true });
      setTableResult(mapTableQueryResult(raw));
    } catch (err) {
      if (isLiveMode) {
        toast.error(`表格查询失败：${formatApiError(err)}`);
        return;
      }
      setTableResult(INITIAL_TABLE_QUERY_RESULT);
    } finally {
      setLoadingTableUid('');
    }
  };

  const maxDomPage = useMemo(() => {
    let maxP = 1;
    for (const blk of domBlocks) {
      if (blk.pageNo > maxP) maxP = blk.pageNo;
    }
    return maxP;
  }, [domBlocks]);

  const maxChunkPage = useMemo(
    () => chunks.reduce((maxP, c) => (c.pageStart > maxP ? c.pageStart : maxP), 1),
    [chunks],
  );

  const totalPages = Math.max(1, doc.pageCount, pageNo, domProbePages, maxDomPage, maxChunkPage);

  const currentPageDomBlocks = useMemo(() => {
    return domBlocks.filter((b) => b.pageNo === pageNo && layers[b.layer]);
  }, [domBlocks, pageNo, layers]);

  const isLiveFileViewer = viewMode === 'viewer' && isLiveMode && activeRawFile !== null;

  const handleStepPage = (delta: number) => {
    const next = Math.max(1, Math.min(totalPages, pageNo + delta));
    setPageNo(next);
    if (isLiveFileViewer) {
      viewerControlRef.current?.goToPage(next);
    }
  };

  const handleJumpToChunk = (chunk: DocumentChunkView) => {
    const targetPage = Math.max(1, chunk.pageStart);
    const pageNumbers = Array.from(
      new Set([targetPage, ...chunk.provBoxes.map((b) => Math.max(1, b.pageNo))]),
    );
    setSelectedChunkUid(chunk.chunkUid);
    setActiveNodeId(chunk.nodeId);
    setPageNo(targetPage);
    setJumpTick((t) => t + 1);
    setJumpRequest((prev) => ({
      tick: (prev?.tick ?? 0) + 1,
      pageNo: targetPage,
      pageNumbers,
      provBoxes: chunk.provBoxes,
      target: buildChunkDomTarget(chunk),
    }));
    if (!isLaptopUp) {
      setMobilePane('preview');
    }
  };

  const handleJumpToDomNode = (nodeId: string, targetPage: number, nodeTitle?: string) => {
    const safePage = Math.max(1, targetPage);
    setActiveNodeId(nodeId);
    setPageNo(safePage);
    const matchedChunk = chunks.find((c) => c.nodeId === nodeId || c.parentNodeId === nodeId);
    if (matchedChunk) {
      setSelectedChunkUid(matchedChunk.chunkUid);
    }
    setJumpTick((t) => t + 1);
    setJumpRequest((prev) => ({
      tick: (prev?.tick ?? 0) + 1,
      pageNo: safePage,
      pageNumbers: [safePage],
      provBoxes:
        matchedChunk && (!nodeTitle || matchedChunk.nodeId === nodeId)
          ? matchedChunk.provBoxes
          : undefined,
      target: buildOutlineDomTarget(nodeTitle, matchedChunk),
    }));
    if (!isLaptopUp) {
      setMobilePane('preview');
    }
  };

  const handleDownloadRaw = async () => {
    try {
      if (activeRawFile) {
        const url = URL.createObjectURL(activeRawFile);
        const anchor = document.createElement('a');
        anchor.href = url;
        anchor.download = doc.title;
        anchor.click();
        window.setTimeout(() => {
          if (typeof URL.revokeObjectURL === 'function') {
            URL.revokeObjectURL(url);
          }
        }, 1000);
        return;
      }
      await downloadDocumentRawFile(kbId, doc.docUid, doc.title);
    } catch (err) {
      toast.error(`下载原件失败：${err instanceof Error ? err.message : '请求异常'}`);
    }
  };

  const loadDocpackEntry = async (entryName: string, options?: { preview?: boolean }) => {
    if (!isLiveMode) {
      const isHtml = entryName.toLowerCase().endsWith('.html');
      return {
        name: entryName,
        content: isHtml
          ? '<table><thead><tr><th>项目</th><th>值</th></tr></thead><tbody><tr><td>示例</td><td>离线演示数据</td></tr></tbody></table>'
          : JSON.stringify({ entry: entryName, mode: 'offline-demo' }, null, 2),
        contentType: isHtml ? 'text/html' : 'application/json',
        encoding: (isHtml ? 'utf-8' : 'json') as 'json' | 'utf-8' | 'base64',
        sizeBytes: 128,
      };
    }
    const wantPreview = Boolean(options?.preview && isMetafileEntry(entryName));
    const res = await kbApi.getDocumentDocpack(
      kbId,
      doc.docUid,
      entryName,
      wantPreview ? { preview: true } : undefined,
    );
    const resolvedName = String(res.entry_name || entryName);
    const lower = resolvedName.toLowerCase();
    const isJson = res.content_encoding === 'json' || lower.endsWith('.json');
    const isBase64 = res.content_encoding === 'base64';
    const contentType = inferArchiveMimeType(resolvedName, res.content_type);
    const content = isBase64
      ? String(res.content ?? '')
      : typeof res.content === 'string'
        ? res.content
        : JSON.stringify(res.content ?? {}, null, 2);
    return {
      name: resolvedName,
      content,
      contentType,
      encoding: (isBase64 ? 'base64' : isJson ? 'json' : 'utf-8') as 'json' | 'utf-8' | 'base64',
      sizeBytes: Number(res.size_bytes ?? content.length),
    };
  };

  const handleViewDocpackEntry = async (entryName: string) => {
    setDocpackActionName(`view:${entryName}`);
    try {
      const item = await loadDocpackEntry(entryName, { preview: isMetafileEntry(entryName) });
      const metafileEntry = isMetafileEntry(entryName, item.contentType);
      const isHtml = item.name.toLowerCase().endsWith('.html') && item.encoding !== 'base64';

      if (isNativeImageMime(item.contentType)) {
        const previewImageSrc =
          item.contentType === 'image/svg+xml' && item.encoding !== 'base64'
            ? `data:image/svg+xml;charset=utf-8,${encodeURIComponent(item.content)}`
            : `data:${item.contentType};base64,${item.content}`;
        setDocpackPreview({
          ...item,
          previewKind: 'image',
          previewImageSrc,
          convertedFromMetafile: metafileEntry,
        });
        return;
      }

      if (isTiffMime(item.contentType) && item.encoding === 'base64') {
        const bytes = base64ToBytes(item.content);
        const buffer = bytes.buffer.slice(
          bytes.byteOffset,
          bytes.byteOffset + bytes.byteLength,
        ) as ArrayBuffer;
        setDocpackPreview({
          ...item,
          previewKind: 'tiff',
          previewFile: new File([buffer], getEntryBaseName(item.name), { type: 'image/tiff' }),
        });
        return;
      }

      if (metafileEntry && item.encoding === 'base64') {
        const embedded = extractEmbeddedRasterFromEmf(base64ToBytes(item.content));
        if (embedded) {
          setDocpackPreview({
            ...item,
            previewKind: 'image',
            previewImageSrc: `data:${embedded.mime};base64,${embedded.base64}`,
            convertedFromMetafile: true,
          });
          return;
        }
        setDocpackPreview({
          ...item,
          previewKind: 'unsupported',
          convertedFromMetafile: true,
          unsupportedReason:
            '该 EMF/WMF 矢量图元未生成预览图，请重启后端服务或下载原文件到本地查看。',
        });
        return;
      }

      if (isHtml) {
        setPreviewHtmlMode('render');
        setDocpackPreview({ ...item, previewKind: 'html' });
        return;
      }

      if (item.encoding !== 'base64') {
        setPreviewHtmlMode('source');
        setDocpackPreview({ ...item, previewKind: 'text' });
        return;
      }

      setDocpackPreview({
        ...item,
        previewKind: 'unsupported',
        unsupportedReason: '二进制文件不支持文本预览，请点击下方「下载文件」保存到本地查看。',
      });
    } catch (err) {
      toast.error(`读取归档文件失败：${formatApiError(err)}`);
    } finally {
      setDocpackActionName('');
    }
  };

  const handleDownloadDocpackEntry = async (entryName: string) => {
    setDocpackActionName(`dl:${entryName}`);
    try {
      const item = await loadDocpackEntry(entryName);
      const fileName = getEntryBaseName(item.name);
      if (item.encoding === 'base64') {
        triggerBase64Download(fileName, item.content, item.contentType);
      } else {
        downloadTextFile(fileName, item.content, `${item.contentType};charset=utf-8`);
      }
    } catch (err) {
      toast.error(`下载归档文件失败：${formatApiError(err)}`);
    } finally {
      setDocpackActionName('');
    }
  };

  const totalOpMs = useMemo(
    () =>
      diagnostics.operatorTraces.reduce(
        (acc, tr) => acc + (Number.isFinite(tr.durationMs) ? tr.durationMs : 0),
        0,
      ),
    [diagnostics.operatorTraces],
  );

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden lg:flex-row">
      <div className="flex shrink-0 items-center gap-2 border-b border-border bg-card px-3 py-2 lg:hidden">
        <SegmentedControl
          value={mobilePane}
          onChange={setMobilePane}
          block
          size="sm"
          aria-label="文档对照视图切换"
          options={[
            { value: 'preview', label: '电子原件' },
            {
              value: 'analysis',
              label: `解析结果 (${Math.max(totalChunks, filteredChunks.length)})`,
            },
          ]}
        />
      </div>

      <section
        className={cn(
          'flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden border-border bg-[var(--nw-page-bg)] lg:border-r',
          !isLaptopUp && mobilePane !== 'preview' && 'hidden',
        )}
      >
        <div className="no-scrollbar flex h-[46px] shrink-0 items-center justify-between gap-2 overflow-x-auto border-b border-border bg-card px-3 sm:px-4">
          <div className="flex shrink-0 items-center gap-2">
            <span className="text-ui font-semibold whitespace-nowrap text-foreground">
              电子原件页
            </span>
            <div className="inline-flex h-7 items-center gap-1 rounded-lg border border-[var(--nw-border-strong)] bg-[var(--nw-surface-muted)] px-1">
              <button
                type="button"
                aria-label="上一页"
                disabled={pageNo <= 1}
                onClick={() => handleStepPage(-1)}
                className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm hover:bg-card disabled:cursor-not-allowed disabled:opacity-40"
              >
                <ChevronLeft className="size-3.5" />
              </button>
              <span className="px-1.5 text-xs font-medium whitespace-nowrap tabular-nums">
                {pageNo} / {totalPages}
              </span>
              <button
                type="button"
                aria-label="下一页"
                disabled={pageNo >= totalPages}
                onClick={() => handleStepPage(1)}
                className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm hover:bg-card disabled:cursor-not-allowed disabled:opacity-40"
              >
                <ChevronRight className="size-3.5" />
              </button>
            </div>
            <div className="inline-flex h-7 items-center gap-1 rounded-lg border border-[var(--nw-border-strong)] bg-[var(--nw-surface-muted)] px-1">
              <button
                type="button"
                aria-label="缩小页面"
                disabled={isLiveFileViewer && !viewerMeta.canZoomOut}
                onClick={() => {
                  if (isLiveFileViewer) viewerControlRef.current?.zoomOut();
                  else setZoom((z) => Math.max(70, z - 10));
                }}
                className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm disabled:opacity-40"
              >
                <Minus className="size-3" />
              </button>
              <button
                type="button"
                aria-label="重置缩放"
                title="恢复 100%"
                onClick={() => {
                  if (isLiveFileViewer) viewerControlRef.current?.resetZoom();
                  else setZoom(100);
                }}
                className="w-10 cursor-pointer rounded-sm text-center text-xs tabular-nums hover:bg-card"
              >
                {isLiveFileViewer ? viewerMeta.zoomPercent : zoom}%
              </button>
              <button
                type="button"
                aria-label="放大页面"
                disabled={isLiveFileViewer && !viewerMeta.canZoomIn}
                onClick={() => {
                  if (isLiveFileViewer) viewerControlRef.current?.zoomIn();
                  else setZoom((z) => Math.min(150, z + 10));
                }}
                className="inline-flex size-5 cursor-pointer items-center justify-center rounded-sm disabled:opacity-40"
              >
                <Plus className="size-3" />
              </button>
            </div>
            <SegmentedControl
              value={viewMode}
              onChange={setViewMode}
              size="sm"
              aria-label="左侧视图模式"
              options={[
                {
                  value: 'viewer',
                  label: (
                    <span className="inline-flex items-center gap-1">
                      <Eye className="size-3" />
                      原件视图
                    </span>
                  ),
                },
                {
                  value: 'structured',
                  label: (
                    <span className="inline-flex items-center gap-1">
                      <FileText className="size-3" />
                      解析结构
                    </span>
                  ),
                },
              ]}
            />
            {isLiveFileViewer && viewerMeta.ready && (
              <>
                <Button
                  variant="outline"
                  size="xs"
                  className="h-7"
                  onClick={() => viewerControlRef.current?.toggleSearch()}
                >
                  <Search className="size-3" />
                  搜索原文
                </Button>
                <Button
                  variant="outline"
                  size="icon-xs"
                  className="size-7"
                  aria-label={viewerMeta.fullscreen ? '退出全屏' : '全屏'}
                  title={viewerMeta.fullscreen ? '退出全屏' : '全屏'}
                  onClick={() => viewerControlRef.current?.toggleFullscreen()}
                >
                  {viewerMeta.fullscreen ? (
                    <Minimize2 className="size-3.5" />
                  ) : (
                    <Maximize2 className="size-3.5" />
                  )}
                </Button>
              </>
            )}
            {isLiveMode && (
              <Button
                variant="outline"
                size="xs"
                className="h-7"
                onClick={() => void handleDownloadRaw()}
              >
                <Download className="size-3" />
                下载原件
              </Button>
            )}
          </div>

          <div className="flex shrink-0 items-center gap-1.5">
            {diagnostics.pipelineName && (
              <button
                type="button"
                onClick={() => {
                  setRightTab('diag');
                  if (!isLaptopUp) setMobilePane('analysis');
                }}
                title="查看解析流程详情"
                className="inline-flex h-6 cursor-pointer items-center gap-1 rounded-md border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-2 text-[11px] font-medium whitespace-nowrap text-[var(--nw-type-accent)]"
              >
                <Cpu className="size-3" />
                <span>{diagnostics.pipelineName}</span>
                {diagnostics.operatorTraces.length > 0 && (
                  <span className="opacity-75">{diagnostics.operatorTraces.length} 步骤</span>
                )}
              </button>
            )}
            {(viewMode === 'structured' || !isLiveMode) &&
              LAYER_LABELS.map((item) => {
                const on = layers[item.key];
                return (
                  <button
                    key={item.key}
                    type="button"
                    aria-pressed={on}
                    onClick={() => setLayers((prev) => ({ ...prev, [item.key]: !prev[item.key] }))}
                    className={cn(
                      'h-6 cursor-pointer rounded-md border px-2 text-[11px] font-medium whitespace-nowrap transition-colors',
                      on
                        ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                        : 'border-[var(--nw-border-strong)] bg-card text-muted-foreground',
                    )}
                  >
                    {item.label}
                  </button>
                );
              })}
          </div>
        </div>

        {viewMode === 'viewer' && isLiveMode ? (
          <div className="flex min-h-0 flex-1 flex-col overflow-hidden bg-[var(--nw-page-bg)]">
            {isParsing ? (
              <div className="flex flex-1 flex-col items-center justify-center gap-2 p-8 text-center">
                <span className="text-ui font-medium text-[var(--nw-type-accent)]">
                  文档正在后台解析与构建索引，完成后将自动加载电子原件与切片...
                </span>
                <span className="text-[11px] text-muted-foreground">{doc.title}</span>
              </div>
            ) : rawFileLoading ? (
              <div className="flex flex-1 flex-col items-center justify-center gap-2 p-8 text-center">
                <span className="text-ui font-medium text-foreground">正在加载原始文档文件...</span>
                <span className="text-[11px] text-muted-foreground">{doc.title}</span>
              </div>
            ) : activeRawFile ? (
              <Suspense
                fallback={
                  <div className="flex flex-1 items-center justify-center text-ui text-muted-foreground">
                    正在初始化文档预览组件...
                  </div>
                }
              >
                <FileViewerPane
                  key={rawFileKey}
                  file={activeRawFile}
                  jumpRequest={jumpRequest}
                  onMetaChange={handleViewerMetaChange}
                  onRetry={() => setRawReloadTick((n) => n + 1)}
                  onFallbackStructure={() => setViewMode('structured')}
                  controlRef={viewerControlRef}
                />
              </Suspense>
            ) : (
              <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
                <span className="text-ui font-medium text-destructive">
                  {rawFileError || '暂未获取到电子原件文件'}
                </span>
                <div className="flex items-center gap-2">
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setRawReloadTick((n) => n + 1)}
                  >
                    <RefreshCw className="size-3.5" />
                    重新拉取原件
                  </Button>
                  <Button variant="outline" size="sm" onClick={() => setViewMode('structured')}>
                    切换至解析结构
                  </Button>
                </div>
              </div>
            )}
          </div>
        ) : (
          <div className="flex flex-1 items-start justify-center overflow-auto overscroll-contain p-3.5 sm:p-6">
            <div
              style={{ width: `min(100%, ${Math.round(660 * (zoom / 100))}px)` }}
              className="relative shrink-0 overflow-hidden rounded-lg border border-[var(--nw-border-strong)] bg-card shadow-[var(--nw-floating-shadow)]"
            >
              {viewMode === 'structured' ? (
                <div className="flex min-h-[520px] flex-col gap-3 p-4 sm:min-h-[760px] sm:p-8">
                  <div className="flex items-center justify-between gap-2 border-b border-border pb-3">
                    <div className="min-w-0">
                      <h2 className="truncate text-base leading-snug font-semibold text-foreground">
                        {doc.title}
                      </h2>
                      <span className="font-mono text-[11px] text-muted-foreground">
                        第 {pageNo} / {totalPages} 页 {doc.stdCode} 文档解析结构视图
                      </span>
                    </div>
                    <StatusBadge tone="info" dense>
                      {currentPageDomBlocks.length} 区块
                    </StatusBadge>
                  </div>

                  {domError && (
                    <Alert variant="destructive">
                      <AlertDescription className="flex w-full items-center justify-between gap-2">
                        <span>{domError}</span>
                        <Button
                          variant="outline"
                          size="xs"
                          onClick={() => setDomRetryTick((t) => t + 1)}
                        >
                          重试
                        </Button>
                      </AlertDescription>
                    </Alert>
                  )}

                  {isParsing ? (
                    <div className="py-20 text-center text-ui text-[var(--nw-type-accent)]">
                      文档正在后台解析与构建索引，完成后将自动加载原页正文、表格与切片...
                    </div>
                  ) : currentPageDomBlocks.length === 0 ? (
                    <EmptyState
                      compact
                      title={`第 ${pageNo} 页暂无结构化内容`}
                      description="可切换顶部图层开关，或切回「原件视图」查看原始版面。"
                    />
                  ) : (
                    <div className="flex flex-col gap-2.5">
                      {currentPageDomBlocks.map((blk) => {
                        const isHighlighted =
                          blk.nodeId === activeNodeId ||
                          (selectedChunk !== null &&
                            (blk.nodeId === selectedChunk.nodeId ||
                              blk.nodeId === selectedChunk.parentNodeId));
                        const handleClickBlock = () => {
                          setActiveNodeId(blk.nodeId);
                          const match = chunks.find(
                            (c) => c.nodeId === blk.nodeId || c.parentNodeId === blk.nodeId,
                          );
                          if (match) {
                            setSelectedChunkUid(match.chunkUid);
                            setRightTab('chunks');
                          }
                        };
                        return (
                          <button
                            key={blk.nodeId}
                            type="button"
                            id={`dom-node-${blk.nodeId}`}
                            onClick={handleClickBlock}
                            className={cn(
                              'w-full cursor-pointer rounded-md border-l-2 px-3 py-2 text-left transition-colors focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
                              isHighlighted
                                ? 'border-l-4 border-primary bg-[var(--nw-primary-subtle)] ring-1 ring-primary/30'
                                : 'border-transparent hover:bg-[var(--nw-surface-muted)]',
                            )}
                          >
                            {blk.layer === 'FURNITURE' && (
                              <span className="mb-0.5 block text-[10px] font-medium tracking-wide text-muted-foreground uppercase">
                                页眉 / 页脚
                              </span>
                            )}
                            {blk.kind === 'heading' ? (
                              <div
                                className={cn(
                                  'leading-snug font-semibold text-foreground',
                                  blk.level <= 1
                                    ? 'text-base'
                                    : blk.level === 2
                                      ? 'text-sm'
                                      : 'text-ui',
                                )}
                              >
                                {blk.title || blk.text}
                              </div>
                            ) : blk.kind === 'table' &&
                              blk.tableRows &&
                              blk.tableRows.length > 0 ? (
                              <div className="my-1 overflow-x-auto rounded-md border border-border">
                                <table className="w-full border-collapse text-[11px]">
                                  <thead>
                                    <tr className="border-b border-border bg-[var(--nw-surface-muted)] text-left">
                                      {blk.tableRows[0].map((cell, ci) => (
                                        <th
                                          key={ci}
                                          className="border-r border-border px-2.5 py-1.5 font-semibold text-foreground last:border-r-0"
                                        >
                                          {cell}
                                        </th>
                                      ))}
                                    </tr>
                                  </thead>
                                  <tbody>
                                    {blk.tableRows.slice(1).map((row, ri) => (
                                      <tr
                                        key={ri}
                                        className="border-b border-[var(--nw-border-subtle)] last:border-b-0"
                                      >
                                        {row.map((cell, ci) => (
                                          <td
                                            key={ci}
                                            className="border-r border-border px-2.5 py-1.5 align-top text-muted-foreground last:border-r-0"
                                          >
                                            {cell}
                                          </td>
                                        ))}
                                      </tr>
                                    ))}
                                  </tbody>
                                </table>
                              </div>
                            ) : (
                              <p className="text-ui leading-[1.7] break-words whitespace-pre-wrap text-muted-foreground">
                                {blk.text || blk.title}
                              </p>
                            )}
                          </button>
                        );
                      })}
                    </div>
                  )}
                </div>
              ) : (
                <div className="flex min-h-[680px] flex-col gap-5 p-7">
                  <div className="flex flex-col gap-1 border-b border-border pb-3">
                    <span className="text-[11px] font-medium text-muted-foreground">
                      离线演示版面预览
                    </span>
                    <h2 className="text-lg leading-snug font-semibold text-foreground">
                      {doc.title}
                    </h2>
                    <span className="font-mono text-[11px] text-muted-foreground">
                      文号 {doc.stdCode} 第 {pageNo} 页 共 {totalPages} 页
                    </span>
                  </div>

                  {layers.BODY && (
                    <div className="flex flex-col gap-2 rounded-lg border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] p-4">
                      <span className="text-[11px] font-semibold text-[var(--nw-type-accent)]">
                        #01 文档正文摘要
                      </span>
                      <p className="text-xs leading-relaxed text-foreground">
                        {chunks.find((c) => c.pageStart === pageNo)?.chunkText ??
                          chunks[0]?.chunkText ??
                          '当前页暂无可展示的解析文本切片。'}
                      </p>
                    </div>
                  )}

                  {layers.NOTES && (
                    <div className="flex items-center justify-between gap-4 rounded-lg border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] p-4">
                      <div className="flex flex-col gap-1 text-[11px] text-muted-foreground">
                        <span className="font-semibold text-[var(--nw-error)]">
                          #02 执行说明与签章识别
                        </span>
                        <span>1. 文档自生效日期起执行，原旧版规范同步归档。</span>
                        <span>2. 签章识别已完成版面核验。</span>
                      </div>
                      <div className="flex size-16 shrink-0 items-center justify-center rounded-full border-2 border-[var(--nw-error)] text-center text-[10px] leading-tight font-semibold text-[var(--nw-error)]">
                        受控文件
                        <br />
                        专用章
                      </div>
                    </div>
                  )}

                  {layers.BACKGROUND && (
                    <div className="rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] p-3 text-[11px] text-[var(--nw-warning-strong)]">
                      背景水印图层已自动剥离，不进入检索文本索引。
                    </div>
                  )}
                </div>
              )}
            </div>
          </div>
        )}
      </section>

      <section
        className={cn(
          'flex min-h-0 w-full flex-1 shrink-0 flex-col overflow-hidden bg-card lg:w-[min(560px,46vw)] lg:flex-none',
          !isLaptopUp && mobilePane !== 'analysis' && 'hidden',
        )}
      >
        <div className="h-[46px] shrink-0 border-b border-border bg-card">
          <Tabs
            value={rightTab}
            onValueChange={(v) => {
              if (typeof v === 'string') setRightTab(v as typeof rightTab);
            }}
            className="h-full gap-0"
          >
            <TabsList
              variant="line"
              className="no-scrollbar h-full overflow-x-auto border-b-0 bg-card px-4"
            >
              <TabsTrigger value="chunks" className="h-full pt-0 pb-0">
                解析切片 (
                {search.trim()
                  ? filteredChunks.length
                  : Math.max(totalChunks, filteredChunks.length)}
                )
              </TabsTrigger>
              <TabsTrigger value="outline" className="h-full pt-0 pb-0">
                文档大纲
              </TabsTrigger>
              <TabsTrigger value="tables" className="h-full pt-0 pb-0">
                结构化表格 ({tables.length})
              </TabsTrigger>
              <TabsTrigger value="diag" className="h-full pt-0 pb-0">
                解析诊断
              </TabsTrigger>
            </TabsList>
          </Tabs>
        </div>

        {rightTab === 'chunks' && (
          <>
            <div className="shrink-0 border-b border-border bg-card px-4 py-2.5">
              <SearchInput
                value={search}
                onChange={setSearch}
                placeholder="检索切片内容..."
                className="w-full"
              />
            </div>
            {filteredChunks.length === 0 ? (
              <div role="tabpanel" className="flex-1 overflow-y-auto overscroll-contain p-4">
                <EmptyState
                  compact
                  title={isParsing ? '文档正在解析中' : '未找到匹配的切片'}
                  description={
                    isParsing
                      ? '完成后将自动刷新展示切片与表格。'
                      : search.trim() && chunks.length < totalChunks
                        ? `当前仅在已加载的 ${chunks.length} / ${totalChunks} 条切片中搜索，可清空搜索词后加载更多切片。`
                        : '当前文档暂无符合条件的解析切片。'
                  }
                />
              </div>
            ) : (
              <>
                {search.trim() && chunks.length < totalChunks && (
                  <div className="shrink-0 border-b border-border bg-[var(--nw-warning-bg)] px-4 py-1.5 text-[11px] text-[var(--nw-warning-strong)]">
                    仅在已加载的 {chunks.length} / {totalChunks} 条切片中筛选
                  </div>
                )}
                <VirtualizedChunkList
                  chunks={filteredChunks}
                  docTitle={doc.title}
                  selectedChunkUid={selectedChunkUid}
                  hasMore={!search.trim() && chunks.length < totalChunks}
                  loadingMore={loadingMoreChunks}
                  totalChunks={totalChunks}
                  loadedChunksCount={chunks.length}
                  onSelectChunk={handleJumpToChunk}
                  onLoadMore={() => void loadMoreChunks()}
                />
              </>
            )}
          </>
        )}

        {rightTab === 'outline' && (
          <div
            role="tabpanel"
            className="flex flex-1 flex-col gap-1 overflow-y-auto overscroll-contain p-4"
          >
            {domError && (
              <Alert variant="destructive" className="mb-2">
                <AlertDescription className="flex w-full items-center justify-between gap-2">
                  <span>{domError}</span>
                  <Button variant="outline" size="xs" onClick={() => setDomRetryTick((t) => t + 1)}>
                    重试
                  </Button>
                </AlertDescription>
              </Alert>
            )}
            {outline.length === 0 ? (
              <EmptyState
                compact
                title="暂无文档大纲"
                description="当前文档未提取到章节层级目录。"
              />
            ) : (
              outline.map((node) => (
                <OutlineTreeNode
                  key={node.nodeId}
                  node={node}
                  depth={1}
                  activeNodeId={activeNodeId}
                  onJump={handleJumpToDomNode}
                />
              ))
            )}
          </div>
        )}

        {rightTab === 'tables' && (
          <div
            role="tabpanel"
            className="flex flex-1 flex-col gap-3 overflow-y-auto overscroll-contain p-4"
          >
            <div className="flex flex-col gap-2">
              {tables.length === 0 ? (
                <EmptyState
                  compact
                  title="未提取到结构化表格"
                  description="当前文档中没有可单独预览的结构化数据表。"
                />
              ) : (
                tables.map((t) => {
                  const isActive = activeTableUid === t.tableUid;
                  return (
                    <div
                      key={t.tableUid}
                      className={cn(
                        'flex items-center justify-between gap-3 rounded-xl border p-3 transition-colors',
                        isActive
                          ? 'border-primary bg-[var(--nw-primary-subtle)]'
                          : 'border-border bg-[var(--nw-surface-muted)]',
                      )}
                    >
                      <div className="flex min-w-0 items-center gap-2.5">
                        <Table2 className="size-4 shrink-0 text-primary" />
                        <div className="flex min-w-0 flex-col">
                          <span className="truncate text-ui font-medium text-foreground">
                            {t.tableTitle}
                          </span>
                          <span className="text-[11px] text-muted-foreground tabular-nums">
                            {t.rowCount} 行 {t.columns.length} 列
                          </span>
                        </div>
                      </div>
                      <Button
                        variant={isActive ? 'default' : 'outline'}
                        size="sm"
                        loading={loadingTableUid === t.tableUid}
                        onClick={() => void runTableQuery(t.tableUid)}
                      >
                        {loadingTableUid === t.tableUid ? '加载中...' : '预览数据'}
                      </Button>
                    </div>
                  );
                })
              )}
            </div>

            {tableResult && (
              <div className="flex flex-col gap-1.5">
                {tableResult.totalMatchedRows > tableResult.rows.length && (
                  <span className="text-[11px] text-muted-foreground tabular-nums">
                    当前仅预览前 {tableResult.rows.length} 行（共 {tableResult.totalMatchedRows}{' '}
                    行）
                  </span>
                )}
                <VirtualizedTableResult result={tableResult} />
              </div>
            )}
          </div>
        )}

        {rightTab === 'diag' &&
          (() => {
            const safeTraces = diagnostics.operatorTraces;
            const totalDocpackBytes = docpackEntries.reduce(
              (acc, entry) => acc + getEntrySizeBytes(entry),
              0,
            );
            const timelineSteps = safeTraces.reduce<
              Array<{
                tr: OperatorTraceEntry;
                idx: number;
                startMs: number;
                endMs: number;
                pct: number;
                label: string;
              }>
            >((acc, tr, idx) => {
              const dur = Number.isFinite(tr.durationMs) && tr.durationMs > 0 ? tr.durationMs : 0;
              const startMs = acc.length > 0 ? acc[acc.length - 1].endMs : 0;
              const endMs = startMs + dur;
              const pct = totalOpMs > 0 ? Math.round((dur / totalOpMs) * 100) : 0;
              const baseOp = tr.op.split('@')[0];
              acc.push({
                tr,
                idx,
                startMs,
                endMs,
                pct,
                label: OPERATOR_LABELS[baseOp] ?? tr.op,
              });
              return acc;
            }, []);
            const slowestStep = timelineSteps.reduce<(typeof timelineSteps)[number] | null>(
              (best, cur) => (!best || cur.tr.durationMs > best.tr.durationMs ? cur : best),
              null,
            );
            const showDocpackBody = docpackExpanded || Boolean(docpackError);

            return (
              <div
                role="tabpanel"
                className="flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto overscroll-contain p-4"
              >
                <div className="flex shrink-0 flex-col gap-1.5 rounded-xl border border-border bg-[var(--nw-surface-muted)] p-3.5">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-ui font-semibold text-foreground">
                      解析流程与执行明细
                    </span>
                    {diagnostics.pipelineName && (
                      <StatusBadge tone="info" dense>
                        {diagnostics.pipelineName}
                      </StatusBadge>
                    )}
                  </div>
                  <span className="text-xs text-muted-foreground tabular-nums">
                    {safeTraces.length > 0
                      ? `共执行 ${safeTraces.length} 个解析步骤，总耗时 ${formatDurationMs(totalOpMs)}；识别 ${totalPages} 页、${Math.max(totalChunks, chunks.length)} 条切片、${tables.length} 张表格。`
                      : domProbePages > 0
                        ? `已完成 ${domProbePages} 页版面与文字层检测，共提取 ${Math.max(totalChunks, chunks.length)} 条切片、${tables.length} 张表格。`
                        : `已提取 ${Math.max(totalChunks, chunks.length)} 条切片、${tables.length} 张表格。`}
                  </span>
                  {slowestStep && totalOpMs > 0 && (
                    <span className="text-[11px] text-[var(--nw-type-accent)] tabular-nums">
                      最耗时步骤：{slowestStep.label}（{formatDurationMs(slowestStep.tr.durationMs)}
                      ，占 {slowestStep.pct}%）
                    </span>
                  )}
                  {domWarnings.length > 0 && (
                    <div className="flex flex-col gap-1 pt-1">
                      {domWarnings.map((w, idx) => (
                        <span key={idx} className="text-[11px] text-[var(--nw-warning-strong)]">
                          [{String(w.code ?? '告警')}] {String(w.message ?? JSON.stringify(w))}
                        </span>
                      ))}
                    </div>
                  )}
                </div>

                {timelineSteps.length > 0 && (
                  <div className="shrink-0 overflow-hidden rounded-xl border border-border bg-card">
                    <button
                      type="button"
                      aria-expanded={obsExpanded}
                      onClick={() => setObsExpanded((prev) => !prev)}
                      className="flex w-full cursor-pointer items-center justify-between bg-[var(--nw-surface-muted)] px-3.5 py-2.5 text-left transition-colors hover:bg-muted"
                    >
                      <span className="text-xs font-semibold text-foreground tabular-nums">
                        解析观测
                        <span className="ml-1.5 font-normal text-muted-foreground">
                          （{timelineSteps.length} 步 · {formatDurationMs(totalOpMs)}）
                        </span>
                      </span>
                      {obsExpanded ? (
                        <ChevronDown className="size-3.5 text-muted-foreground" />
                      ) : (
                        <ChevronRight className="size-3.5 text-muted-foreground" />
                      )}
                    </button>
                    {obsExpanded && (
                      <div className="border-t border-border">
                        {timelineSteps.map(({ tr, idx, startMs, endMs, pct, label }) => {
                          const leftPct =
                            totalOpMs > 0 ? Math.min(97, (startMs / totalOpMs) * 100) : 0;
                          const widthPct =
                            totalOpMs > 0
                              ? Math.max(
                                  3,
                                  Math.min(100 - leftPct, (tr.durationMs / totalOpMs) * 100),
                                )
                              : 3;
                          return (
                            <div
                              key={`${tr.nodeId}-${idx}`}
                              className="flex flex-col gap-1.5 border-b border-[var(--nw-border-subtle)] px-3.5 py-2.5 last:border-b-0"
                            >
                              <div className="flex items-center justify-between gap-2">
                                <div className="flex min-w-0 items-center gap-2">
                                  <span className="inline-flex size-5 shrink-0 items-center justify-center rounded-full bg-muted text-[11px] font-semibold text-foreground tabular-nums">
                                    {idx + 1}
                                  </span>
                                  <span
                                    className="truncate text-xs font-semibold text-foreground"
                                    title={tr.op}
                                  >
                                    {label}
                                  </span>
                                  <StatusBadge
                                    tone={tr.status === 'ok' ? 'success' : 'warning'}
                                    dense
                                  >
                                    {tr.status === 'ok' ? '正常' : '告警'}
                                  </StatusBadge>
                                </div>
                                <span className="font-mono text-[11px] whitespace-nowrap text-foreground tabular-nums">
                                  {formatDurationMs(tr.durationMs)}
                                  <span className="ml-1 text-muted-foreground">({pct}%)</span>
                                </span>
                              </div>
                              <div
                                className="relative h-1.5 w-full overflow-hidden rounded-full bg-muted"
                                aria-hidden="true"
                              >
                                <div
                                  style={{ left: `${leftPct}%`, width: `${widthPct}%` }}
                                  className={cn(
                                    'absolute inset-y-0 rounded-full',
                                    tr.status === 'ok'
                                      ? pct >= 35
                                        ? 'bg-primary'
                                        : 'bg-primary/70'
                                      : 'bg-[var(--nw-warning)]',
                                  )}
                                />
                              </div>
                              <div className="flex items-center justify-between gap-2 text-[11px] text-muted-foreground">
                                <span className="truncate">
                                  {summarizeOperatorDetail(tr.op, tr.detail, diagnostics)}
                                </span>
                                <span className="shrink-0 font-mono text-[10px] tabular-nums opacity-80">
                                  {(startMs / 1000).toFixed(2)}s – {(endMs / 1000).toFixed(2)}s
                                </span>
                              </div>
                            </div>
                          );
                        })}
                      </div>
                    )}
                  </div>
                )}

                <div className="shrink-0 overflow-hidden rounded-xl border border-border bg-card">
                  <button
                    type="button"
                    aria-expanded={showDocpackBody}
                    onClick={() => setDocpackExpanded((prev) => !prev)}
                    className="flex w-full cursor-pointer items-center justify-between bg-[var(--nw-surface-muted)] px-3.5 py-2.5 text-left transition-colors hover:bg-muted"
                  >
                    <span className="text-xs font-semibold text-foreground tabular-nums">
                      归档产物
                      <span className="ml-1.5 font-normal text-muted-foreground">
                        （{docpackEntries.length} 个文件
                        {totalDocpackBytes > 0 ? `，共 ${formatBytes(totalDocpackBytes)}` : ''}）
                      </span>
                    </span>
                    {showDocpackBody ? (
                      <ChevronDown className="size-3.5 text-muted-foreground" />
                    ) : (
                      <ChevronRight className="size-3.5 text-muted-foreground" />
                    )}
                  </button>
                  {showDocpackBody && (
                    <div className="border-t border-border">
                      {docpackError ? (
                        <div className="p-3">
                          <Alert variant="destructive">
                            <AlertDescription className="flex w-full items-center justify-between gap-2">
                              <span>{docpackError}</span>
                              <Button
                                variant="outline"
                                size="xs"
                                onClick={() => setDocpackRetryTick((t) => t + 1)}
                              >
                                重试
                              </Button>
                            </AlertDescription>
                          </Alert>
                        </div>
                      ) : docpackEntries.length === 0 ? (
                        <EmptyState compact title="暂无归档文件记录" />
                      ) : (
                        docpackEntries.map((entry, idx) => {
                          const entryName = String(entry.name ?? entry.path ?? `entry-${idx}`);
                          const rawBytes = getEntrySizeBytes(entry);
                          const compressedBytes = Number(entry.compressed_size ?? 0);
                          const showCompressed = compressedBytes > 0 && compressedBytes < rawBytes;
                          const viewing = docpackActionName === `view:${entryName}`;
                          const downloading = docpackActionName === `dl:${entryName}`;
                          return (
                            <div
                              key={entryName}
                              className="flex items-center justify-between gap-2 border-b border-[var(--nw-border-subtle)] px-3.5 py-2.5 text-xs last:border-b-0"
                            >
                              <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                                <span className="truncate font-mono text-foreground">
                                  {entryName}
                                </span>
                                <span className="text-[11px] text-muted-foreground tabular-nums">
                                  {formatBytes(rawBytes)}
                                  {showCompressed
                                    ? ` · 压缩后 ${formatBytes(compressedBytes)}`
                                    : ''}
                                </span>
                              </div>
                              <div className="flex shrink-0 items-center gap-2.5">
                                <Button
                                  variant="link"
                                  size="xs"
                                  className="h-auto p-0"
                                  loading={viewing}
                                  disabled={Boolean(docpackActionName) && !viewing}
                                  onClick={() => void handleViewDocpackEntry(entryName)}
                                >
                                  查看
                                </Button>
                                <Button
                                  variant="link"
                                  size="xs"
                                  className="h-auto p-0 text-muted-foreground"
                                  loading={downloading}
                                  disabled={Boolean(docpackActionName) && !downloading}
                                  onClick={() => void handleDownloadDocpackEntry(entryName)}
                                >
                                  下载
                                </Button>
                              </div>
                            </div>
                          );
                        })
                      )}
                    </div>
                  )}
                </div>
              </div>
            );
          })()}
      </section>

      <Dialog
        open={docpackPreview !== null}
        onOpenChange={(open) => {
          if (!open) setDocpackPreview(null);
        }}
      >
        <DialogContent className="sm:max-w-[760px]">
          <DialogHeader>
            <DialogTitle className="truncate font-mono text-sm">
              {docpackPreview?.name ?? '归档文件预览'}
            </DialogTitle>
            <DialogDescription>
              {docpackPreview
                ? `文件大小 ${formatBytes(docpackPreview.sizeBytes)}${
                    docpackPreview.convertedFromMetafile && docpackPreview.previewKind === 'image'
                      ? '（已转为位图预览，下载时保留原始文件）'
                      : ''
                  }`
                : ''}
            </DialogDescription>
          </DialogHeader>
          {docpackPreview && (
            <div className="flex flex-col gap-2.5">
              {docpackPreview.previewKind === 'html' && (
                <SegmentedControl
                  value={previewHtmlMode}
                  onChange={setPreviewHtmlMode}
                  size="sm"
                  aria-label="HTML 预览模式"
                  className="w-fit"
                  options={[
                    { value: 'render', label: '表格预览' },
                    { value: 'source', label: '源码' },
                  ]}
                />
              )}
              {docpackPreview.previewKind === 'image' && docpackPreview.previewImageSrc ? (
                <div className="flex max-h-[480px] min-h-[200px] items-center justify-center overflow-auto rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3">
                  <img
                    src={docpackPreview.previewImageSrc}
                    alt={docpackPreview.name}
                    className="max-h-[450px] max-w-full rounded object-contain"
                  />
                </div>
              ) : docpackPreview.previewKind === 'tiff' && docpackPreview.previewFile ? (
                <div className="flex h-[460px] flex-col overflow-hidden rounded-lg border border-border bg-[var(--nw-surface-muted)]">
                  <Suspense
                    fallback={
                      <div className="flex flex-1 items-center justify-center text-xs text-muted-foreground">
                        正在加载图片预览...
                      </div>
                    }
                  >
                    <FileViewerPane file={docpackPreview.previewFile} jumpRequest={null} />
                  </Suspense>
                </div>
              ) : docpackPreview.previewKind === 'unsupported' ? (
                <div className="rounded-lg border border-border bg-[var(--nw-surface-muted)] p-6 text-center text-xs text-muted-foreground">
                  {docpackPreview.unsupportedReason ??
                    '二进制文件不支持文本预览，请点击下方「下载文件」保存到本地查看。'}
                </div>
              ) : docpackPreview.previewKind === 'html' && previewHtmlMode === 'render' ? (
                <iframe
                  title={docpackPreview.name}
                  sandbox=""
                  srcDoc={`<!doctype html><meta charset="utf-8"><style>body{font-family:system-ui,sans-serif;padding:12px;font-size:12px;color:#111}table{border-collapse:collapse;width:100%}th,td{border:1px solid #d4d4d8;padding:6px 8px;text-align:left;vertical-align:top}th{background:#f4f4f5}</style>${docpackPreview.content}`}
                  className="h-[420px] w-full rounded-lg border border-border bg-white"
                />
              ) : (
                <pre className="max-h-[420px] overflow-auto rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3.5 font-mono text-xs leading-relaxed text-foreground">
                  {docpackPreview.content}
                </pre>
              )}
            </div>
          )}
          <DialogFooter>
            {docpackPreview && docpackPreview.encoding !== 'base64' && (
              <CopyActionButton
                text={docpackPreview.content}
                buttonText="复制内容"
                label="复制文件内容"
              />
            )}
            {docpackPreview && (
              <Button
                variant="outline"
                size="sm"
                onClick={() => {
                  if (docpackPreview.convertedFromMetafile) {
                    void handleDownloadDocpackEntry(docpackPreview.name);
                    return;
                  }
                  const fileName = getEntryBaseName(docpackPreview.name);
                  if (docpackPreview.encoding === 'base64') {
                    triggerBase64Download(
                      fileName,
                      docpackPreview.content,
                      docpackPreview.contentType,
                    );
                  } else {
                    downloadTextFile(
                      fileName,
                      docpackPreview.content,
                      `${docpackPreview.contentType};charset=utf-8`,
                    );
                  }
                }}
              >
                <Download className="size-3.5" />
                下载文件
              </Button>
            )}
            <Button size="sm" onClick={() => setDocpackPreview(null)}>
              关闭
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
