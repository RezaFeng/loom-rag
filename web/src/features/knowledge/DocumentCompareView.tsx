import { useEffect, useMemo, useRef, useState } from 'react';
import { Collapsible } from '@base-ui/react/collapsible';
import {
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  Cpu,
  Download,
  FileText,
  Image as ImageIcon,
  Minus,
  Plus,
  Table2,
} from 'lucide-react';
import { AppButton } from '@/components/ui/button';
import { AppBadge } from '@/components/ui/badge';
import { SearchInput, UnderlineTabs } from '@/components/ui/controls';
import { INITIAL_DOC_CHUNKS, INITIAL_DOM_OUTLINE, INITIAL_STRUCTURED_TABLES, INITIAL_TABLE_QUERY_RESULT } from '@/data/demo-data';
import {
  ApiClientError,
  downloadDocumentRawFile,
  fetchPagePreviewResource,
  kbApi,
  mapChunkRecords,
  mapDomOutlineNodes,
  mapTableMeta,
  mapTableQueryResult,
} from '@/lib/api-client';
import { useToast } from '@/components/ui/toast';
import { cn } from '@/lib/utils';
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
  'pdf.decode': 'PDF/OFD 原件解码与文本/坐标提取',
  'office.decode': 'Office（DOCX/DOC/PPT）结构化解码',
  'sheet.decode': '电子表格（XLSX/CSV）工作表解码',
  'text.decode': '纯文本/Markdown/HTML 结构解码',
  'image.decode': '图像/多页 TIFF 预解码',
  'page.probe': '页级文字层与乱码/扫描探针检测',
  'vision.resolve': '视觉模型/OCR 路由与窗口检查点',
  'dom.assemble': '统一 DOM 树组装与引用抽取',
  'structure.repair': '跨页表格与段落结构修复',
  'chunk.hybrid': '层级混合切块与安全表切分',
  'index.prepare': '稀疏向量与索引束构建封装',
  'ontology.link': '本体概念与规则实体挂载',
};

const VALID_LAYERS = new Set<keyof ContentLayerFlags>(['BODY', 'FURNITURE', 'BACKGROUND', 'INVISIBLE', 'NOTES']);

function normalizeLayer(raw: unknown): keyof ContentLayerFlags {
  const upper = String(raw ?? 'BODY').toUpperCase() as keyof ContentLayerFlags;
  return VALID_LAYERS.has(upper) ? upper : 'BODY';
}

function flattenDomBlocks(rawNodes: Array<Record<string, unknown>>, out: RawDomBlock[] = []): RawDomBlock[] {
  for (const node of rawNodes) {
    const nodeId = String(node.node_id ?? node.nodeId ?? `n-${out.length + 1}`);
    const parentId = node.parent_id ? String(node.parent_id) : undefined;
    const kind = String(node.kind ?? 'paragraph');
    const title = String(node.title ?? '');
    const text = String(node.text ?? '');
    const level = Math.max(1, Math.min(6, Number(node.level ?? 1)));
    const layer = normalizeLayer(node.layer);
    const pageNo = Math.max(1, Number(node.page_no ?? 1));
    const bbox =
      Array.isArray(node.bbox) && node.bbox.length === 4
        ? (node.bbox.map(Number) as [number, number, number, number])
        : undefined;
    const rawTable = Array.isArray(node.table_rows)
      ? (node.table_rows as unknown[]).map((row) => (Array.isArray(row) ? row.map((c) => String(c ?? '')) : []))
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

function summarizeOperatorDetail(op: string, detail: Record<string, unknown>): string {
  const parts: string[] = [];
  const metrics = (detail.metrics && typeof detail.metrics === 'object' ? detail.metrics : detail) as Record<string, unknown>;
  if (metrics.doc_format) parts.push(`格式 ${String(metrics.doc_format)}`);
  if (typeof metrics.input_bytes === 'number') parts.push(`${(metrics.input_bytes / 1024).toFixed(1)} KB`);
  if (typeof metrics.total_pages === 'number') {
    parts.push(`共 ${metrics.total_pages} 页（数字 ${metrics.digital_pages ?? 0} / 扫描 ${metrics.scan_pages ?? 0} / 乱码 ${metrics.garbled_pages ?? 0}）`);
  } else if (typeof metrics.page_count === 'number') {
    parts.push(`${metrics.page_count} 页`);
  }
  if (typeof detail.root_node_count === 'number') parts.push(`${detail.root_node_count} 根节点`);
  if (typeof detail.relation_count === 'number' && detail.relation_count > 0) parts.push(`${detail.relation_count} 条引用关系`);
  if (typeof detail.count === 'number') parts.push(`产出 ${detail.count} 切片`);
  if (typeof detail.table_chunk_count === 'number' && detail.table_chunk_count > 0) parts.push(`${detail.table_chunk_count} 表格切片`);
  if (typeof detail.chunk_count === 'number' && op.startsWith('index.prepare')) parts.push(`封装 ${detail.chunk_count} 切片`);
  if (typeof detail.total_tokens === 'number' && detail.total_tokens > 0) parts.push(`${detail.total_tokens.toLocaleString()} 字`);
  return parts.join(' · ') || '执行完成';
}

function isFullPageDegenerateBox(bbox: [number, number, number, number]): boolean {
  return bbox[2] - bbox[0] >= 940 && bbox[3] - bbox[1] >= 940;
}

export function DocumentCompareView({ doc, kbId, isLiveMode }: DocumentCompareViewProps) {
  const { pushToast } = useToast();
  const isNativeRasterDoc = doc.fileExt === 'pdf' || doc.fileExt === 'ofd';
  const [viewMode, setViewMode] = useState<'raster' | 'structured'>(isNativeRasterDoc ? 'raster' : 'structured');
  const [userPickedMode, setUserPickedMode] = useState(false);

  const [rightTab, setRightTab] = useState<'chunks' | 'outline' | 'tables' | 'diag'>('chunks');
  const [pageNo, setPageNo] = useState(isLiveMode ? 1 : Math.min(3, Math.max(1, doc.pageCount)));
  const [domProbePages, setDomProbePages] = useState(0);
  const [zoom, setZoom] = useState(100);
  const [search, setSearch] = useState('');
  const [selectedChunkUid, setSelectedChunkUid] = useState<string>('');
  const [activeNodeId, setActiveNodeId] = useState<string>('');
  const [jumpTick, setJumpTick] = useState(0);
  const [layers, setLayers] = useState<ContentLayerFlags>({
    BODY: true,
    FURNITURE: false,
    BACKGROUND: false,
    INVISIBLE: false,
    NOTES: true,
  });

  const [chunks, setChunks] = useState<DocumentChunkView[]>(isLiveMode ? [] : INITIAL_DOC_CHUNKS);
  const [totalChunks, setTotalChunks] = useState<number>(isLiveMode ? 0 : INITIAL_DOC_CHUNKS.length);
  const [chunkPage, setChunkPage] = useState(1);
  const [loadingMoreChunks, setLoadingMoreChunks] = useState(false);
  const [outline, setOutline] = useState<DomOutlineNode[]>(isLiveMode ? [] : INITIAL_DOM_OUTLINE);
  const [domBlocks, setDomBlocks] = useState<RawDomBlock[]>([]);
  const [tables, setTables] = useState<StructuredTableMeta[]>(isLiveMode ? [] : INITIAL_STRUCTURED_TABLES);
  const [tableResult, setTableResult] = useState<StructuredTableQueryResult | null>(
    isLiveMode ? null : INITIAL_TABLE_QUERY_RESULT,
  );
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
          { nodeId: 'pages', op: 'pdf.decode@1.0.0', status: 'ok', durationMs: 42.3, detail: { doc_format: 'pdf', page_count: 12 } },
          { nodeId: 'probed', op: 'page.probe@1.0.0', status: 'ok', durationMs: 8.1, detail: { total_pages: 12, digital_pages: 12, scan_pages: 0, garbled_pages: 0 } },
          { nodeId: 'chunks', op: 'chunk.hybrid@1.0.0', status: 'ok', durationMs: 14.5, detail: { count: 4, total_tokens: 1820 } },
        ],
  });
  const [previewState, setPreviewState] = useState<{
    key: string;
    url: string | null;
    renderer: string;
    failed: boolean;
  }>({
    key: '',
    url: null,
    renderer: '',
    failed: false,
  });

  const leftScrollRef = useRef<HTMLDivElement>(null);
  const pageCardRef = useRef<HTMLDivElement>(null);

  const activePreviewKey = `${kbId}:${doc.docUid}:${pageNo}`;
  const previewObjectUrl = previewState.key === activePreviewKey ? previewState.url : null;
  const previewRenderer = previewState.key === activePreviewKey ? previewState.renderer : '';
  const previewFailed = previewState.key === activePreviewKey ? previewState.failed : false;

  const isParsing = isLiveMode && (doc.ingestStatus === 'QUEUED' || doc.ingestStatus === 'PROCESSING');

  useEffect(() => {
    let active = true;
    Promise.allSettled([
      kbApi.getDocumentChunks(kbId, doc.docUid, 1, 100),
      kbApi.getDocumentDom(kbId, doc.docUid),
      kbApi.listTables(kbId, doc.docUid),
      kbApi.getDocumentDocpack(kbId, doc.docUid),
      kbApi.getDocument(kbId, doc.docUid),
    ]).then(([chunkRes, domRes, tblRes, dpRes, detailRes]) => {
      if (!active) return;
      if (chunkRes.status === 'fulfilled') {
        const mapped = mapChunkRecords(chunkRes.value.records);
        setChunks(mapped);
        setTotalChunks(typeof chunkRes.value.total === 'number' ? chunkRes.value.total : mapped.length);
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

      if (domRes.status === 'fulfilled') {
        const treeObj = domRes.value.tree as Record<string, unknown> | undefined;
        if (Array.isArray(treeObj?.root_nodes)) {
          const rawRoots = treeObj.root_nodes as Array<Record<string, unknown>>;
          setOutline(mapDomOutlineNodes(rawRoots));
          setDomBlocks(flattenDomBlocks(rawRoots));
        }
        if (Array.isArray(treeObj?.page_probes)) {
          setDomProbePages(treeObj.page_probes.length);
        }
        setDomWarnings(Array.isArray(domRes.value.warnings) ? domRes.value.warnings : []);
      } else if (!isLiveMode) {
        setOutline(INITIAL_DOM_OUTLINE);
      }

      if (tblRes.status === 'fulfilled') {
        setTables(mapTableMeta(tblRes.value));
      } else if (!isLiveMode) {
        setTables(INITIAL_STRUCTURED_TABLES);
      }

      if (dpRes.status === 'fulfilled') {
        setDocpackEntries(dpRes.value.entries);
      }

      if (detailRes.status === 'fulfilled' && detailRes.value) {
        const d = detailRes.value;
        const rawTraces = Array.isArray(d.operator_traces) ? (d.operator_traces as Array<Record<string, unknown>>) : [];
        const traces: OperatorTraceEntry[] = rawTraces.map((tr, idx) => ({
          nodeId: String(tr.node_id ?? `step-${idx + 1}`),
          op: String(tr.op ?? 'unknown'),
          status: String(tr.status ?? 'ok'),
          durationMs: Number(tr.duration_ms ?? 0),
          detail: tr.detail && typeof tr.detail === 'object' ? (tr.detail as Record<string, unknown>) : {},
        }));
        setDiagnostics({
          latestRunUid: d.latest_run_uid ? String(d.latest_run_uid) : undefined,
          pipelineName: d.pipeline_name ? String(d.pipeline_name) : undefined,
          compiledDigest: d.compiled_digest ? String(d.compiled_digest) : undefined,
          operatorTraces: traces,
          visionMetrics: d.vision_metrics && typeof d.vision_metrics === 'object' ? (d.vision_metrics as Record<string, unknown>) : undefined,
          repairMetrics: d.repair_metrics && typeof d.repair_metrics === 'object' ? (d.repair_metrics as Record<string, unknown>) : undefined,
          ontologyMetrics: d.ontology_metrics && typeof d.ontology_metrics === 'object' ? (d.ontology_metrics as Record<string, unknown>) : undefined,
        });
      }
    });
    return () => {
      active = false;
    };
  }, [doc.docUid, doc.ingestStatus, doc.version, kbId, isLiveMode]);

  useEffect(() => {
    const controller = new AbortController();
    let createdUrl: string | null = null;
    const reqKey = `${kbId}:${doc.docUid}:${pageNo}`;

    fetchPagePreviewResource(kbId, doc.docUid, pageNo, controller.signal)
      .then((res) => {
        if (controller.signal.aborted) {
          URL.revokeObjectURL(res.url);
          return;
        }
        createdUrl = res.url;
        setPreviewState({ key: reqKey, url: res.url, renderer: res.renderer, failed: false });
        if (!userPickedMode && res.renderer === 'svg_fallback') {
          setViewMode('structured');
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setPreviewState({ key: reqKey, url: null, renderer: '', failed: true });
        }
      });

    return () => {
      controller.abort();
      if (createdUrl) URL.revokeObjectURL(createdUrl);
    };
  }, [kbId, doc.docUid, doc.ingestStatus, doc.version, pageNo, userPickedMode]);

  const selectedChunk = useMemo(
    () => chunks.find((c) => c.chunkUid === selectedChunkUid) ?? null,
    [chunks, selectedChunkUid],
  );

  // Scroll left pane to active DOM node (structured view) or active BBox (raster view) on chunk/outline click
  useEffect(() => {
    if (jumpTick === 0) return;
    const rafId = window.requestAnimationFrame(() => {
      if (viewMode === 'structured') {
        const candidateIds = [activeNodeId, selectedChunk?.nodeId, selectedChunk?.parentNodeId].filter(Boolean) as string[];
        let targetEl: HTMLElement | null = null;
        for (const nid of candidateIds) {
          targetEl = document.getElementById(`dom-node-${nid}`);
          if (targetEl) break;
        }
        if (targetEl && typeof targetEl.scrollIntoView === 'function') {
          targetEl.scrollIntoView({ behavior: 'smooth', block: 'center' });
        }
      } else if (selectedChunk && leftScrollRef.current && pageCardRef.current) {
        const box = selectedChunk.provBoxes.find((b) => b.pageNo === pageNo && !isFullPageDegenerateBox(b.bbox));
        if (box) {
          const cardH = pageCardRef.current.offsetHeight || 720;
          const containerH = leftScrollRef.current.clientHeight || 600;
          const targetTop = (box.bbox[1] / 1000) * cardH - containerH * 0.25;
          leftScrollRef.current.scrollTo({ top: Math.max(0, targetTop), behavior: 'smooth' });
        }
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
      pushToast('加载更多切片失败，请稍后重试', 'warning');
    } finally {
      setLoadingMoreChunks(false);
    }
  };

  const filteredChunks = useMemo(() => {
    if (!search.trim()) return chunks;
    const q = search.trim().toLowerCase();
    return chunks.filter((c) => c.chunkText.toLowerCase().includes(q) || c.headingPath.toLowerCase().includes(q));
  }, [chunks, search]);

  const runTableQuery = async (tableUid: string) => {
    try {
      const raw = await kbApi.queryTable(kbId, tableUid, { limit: 20, auto_correct_columns: true });
      setTableResult(mapTableQueryResult(raw));
    } catch (err) {
      if (isLiveMode && err instanceof ApiClientError) {
        pushToast(`表格查询失败：${err.message}`, 'danger');
        return;
      }
      setTableResult(INITIAL_TABLE_QUERY_RESULT);
    }
  };

  const maxDomPage = useMemo(() => {
    let maxP = 1;
    for (const blk of domBlocks) {
      if (blk.pageNo > maxP) maxP = blk.pageNo;
    }
    return maxP;
  }, [domBlocks]);

  const totalPages = Math.max(
    1,
    doc.pageCount,
    pageNo,
    domProbePages,
    maxDomPage,
    ...chunks.map((c) => c.pageStart),
  );

  // Filter out full-page [0,0,1000,1000] degenerate boxes so alpha never stacks into a solid blue wall
  const activeBoxes = useMemo(() => {
    const out: Array<{ bbox: [number, number, number, number]; pageNo: number; layer: keyof ContentLayerFlags; precision: string; chunkUid: string }> = [];
    for (const c of chunks) {
      for (const box of c.provBoxes) {
        if (box.pageNo === pageNo && layers[box.layer] && !isFullPageDegenerateBox(box.bbox)) {
          out.push({
            bbox: box.bbox,
            pageNo: box.pageNo,
            layer: box.layer,
            precision: box.precision,
            chunkUid: c.chunkUid,
          });
        }
      }
    }
    return out;
  }, [chunks, pageNo, layers]);

  const currentPageDomBlocks = useMemo(() => {
    const onPage = domBlocks.filter((b) => b.pageNo === pageNo && layers[b.layer]);
    return onPage;
  }, [domBlocks, pageNo, layers]);

  const handleJumpToChunk = (chunk: DocumentChunkView) => {
    setSelectedChunkUid(chunk.chunkUid);
    setActiveNodeId(chunk.nodeId);
    setPageNo(Math.max(1, chunk.pageStart));
    setJumpTick((t) => t + 1);
  };

  const handleJumpToDomNode = (nodeId: string, targetPage: number) => {
    setActiveNodeId(nodeId);
    setPageNo(Math.max(1, targetPage));
    const matchedChunk = chunks.find((c) => c.nodeId === nodeId || c.parentNodeId === nodeId);
    if (matchedChunk) {
      setSelectedChunkUid(matchedChunk.chunkUid);
    }
    setJumpTick((t) => t + 1);
  };

  const handleDownloadRaw = async () => {
    try {
      await downloadDocumentRawFile(kbId, doc.docUid, doc.title);
    } catch (err) {
      pushToast(`下载原件失败：${err instanceof Error ? err.message : '请求异常'}`, 'danger');
    }
  };

  const totalOpMs = useMemo(
    () => diagnostics.operatorTraces.reduce((acc, tr) => acc + (Number.isFinite(tr.durationMs) ? tr.durationMs : 0), 0),
    [diagnostics.operatorTraces],
  );

  return (
    <div className="flex-1 min-h-0 flex overflow-hidden">
      <section className="flex-1 min-w-0 bg-page-bg border-r border-nw-line flex flex-col overflow-hidden">
        <div className="h-[46px] shrink-0 bg-canvas border-b border-nw-line px-4 flex items-center justify-between gap-2 overflow-x-auto">
          <div className="flex items-center gap-2 shrink-0">
            <span className="text-[13px] font-semibold text-nw-ink whitespace-nowrap">电子原件页</span>
            <div className="inline-flex items-center border border-border-control rounded-[8px] h-7 px-1 gap-1 bg-surface-subtle">
              <button
                type="button"
                aria-label="上一页"
                onClick={() => setPageNo((p) => Math.max(1, p - 1))}
                className="w-5 h-5 inline-flex items-center justify-center rounded-[4px] [@media(hover:hover)_and_(pointer:fine)]:hover:bg-canvas"
              >
                <ChevronLeft className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
              <span className="text-[12px] font-medium tabular-nums px-1.5 whitespace-nowrap">
                {pageNo} / {totalPages}
              </span>
              <button
                type="button"
                aria-label="下一页"
                onClick={() => setPageNo((p) => Math.min(totalPages, p + 1))}
                className="w-5 h-5 inline-flex items-center justify-center rounded-[4px] [@media(hover:hover)_and_(pointer:fine)]:hover:bg-canvas"
              >
                <ChevronRight className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
            </div>
            <div className="inline-flex items-center border border-border-control rounded-[8px] h-7 px-1 gap-1 bg-surface-subtle">
              <button
                type="button"
                aria-label="缩小页面"
                onClick={() => setZoom((z) => Math.max(70, z - 10))}
                className="w-5 h-5 inline-flex items-center justify-center rounded-[4px]"
              >
                <Minus className="w-3 h-3" strokeWidth={1.75} />
              </button>
              <span className="text-[12px] tabular-nums w-10 text-center">{zoom}%</span>
              <button
                type="button"
                aria-label="放大页面"
                onClick={() => setZoom((z) => Math.min(150, z + 10))}
                className="w-5 h-5 inline-flex items-center justify-center rounded-[4px]"
              >
                <Plus className="w-3 h-3" strokeWidth={1.75} />
              </button>
            </div>
            <div className="inline-flex items-center h-7 p-0.5 rounded-[8px] bg-surface-muted border border-nw-line">
              <button
                type="button"
                onClick={() => {
                  setUserPickedMode(true);
                  setViewMode('raster');
                }}
                className={cn(
                  'h-6 px-2 rounded-[6px] text-[11px] font-medium inline-flex items-center gap-1 whitespace-nowrap transition-colors',
                  viewMode === 'raster' ? 'bg-canvas text-nw-ink shadow-[0_1px_2px_rgba(16,31,69,0.06)]' : 'text-nw-muted',
                )}
              >
                <ImageIcon className="w-3 h-3" strokeWidth={1.75} />
                版面原页
              </button>
              <button
                type="button"
                onClick={() => {
                  setUserPickedMode(true);
                  setViewMode('structured');
                }}
                className={cn(
                  'h-6 px-2 rounded-[6px] text-[11px] font-medium inline-flex items-center gap-1 whitespace-nowrap transition-colors',
                  viewMode === 'structured' ? 'bg-canvas text-nw-ink shadow-[0_1px_2px_rgba(16,31,69,0.06)]' : 'text-nw-muted',
                )}
              >
                <FileText className="w-3 h-3" strokeWidth={1.75} />
                结构化原文
              </button>
            </div>
            {isLiveMode && (
              <button
                type="button"
                onClick={() => void handleDownloadRaw()}
                className="h-7 px-2.5 rounded-[8px] border border-border-control bg-canvas text-[11px] font-medium text-nw-body inline-flex items-center gap-1 whitespace-nowrap [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle"
              >
                <Download className="w-3 h-3" strokeWidth={1.75} />
                下载原件
              </button>
            )}
          </div>

          <div className="flex items-center gap-1.5 shrink-0">
            {diagnostics.pipelineName && (
              <button
                type="button"
                onClick={() => setRightTab('diag')}
                title="查看解析算子执行链路"
                className="h-6 px-2 rounded-[6px] text-[11px] font-medium bg-nw-soft border border-border-accent-soft text-nw-type-accent inline-flex items-center gap-1 whitespace-nowrap"
              >
                <Cpu className="w-3 h-3" strokeWidth={1.75} />
                <span>{diagnostics.pipelineName}</span>
                {diagnostics.operatorTraces.length > 0 && (
                  <span className="opacity-75">· {diagnostics.operatorTraces.length} 算子</span>
                )}
              </button>
            )}
            {LAYER_LABELS.map((item) => {
              const on = layers[item.key];
              return (
                <button
                  key={item.key}
                  type="button"
                  aria-pressed={on}
                  onClick={() => setLayers((prev) => ({ ...prev, [item.key]: !prev[item.key] }))}
                  className={cn(
                    'h-6 px-2 rounded-[6px] text-[11px] font-medium border transition-colors whitespace-nowrap',
                    on
                      ? 'bg-nw-soft border-border-accent-soft text-nw-type-accent'
                      : 'bg-canvas border-border-control text-nw-muted',
                  )}
                >
                  {item.label}
                </button>
              );
            })}
          </div>
        </div>

        <div ref={leftScrollRef} className="flex-1 overflow-auto scrollbar-thin p-6 flex items-start justify-center">
          <div
            ref={pageCardRef}
            style={{ width: `${Math.round((viewMode === 'structured' ? 660 : 580) * (zoom / 100))}px` }}
            className="relative bg-canvas border border-border-control rounded-[8px] shadow-[0_6px_24px_rgba(16,31,69,0.06)] overflow-hidden shrink-0"
          >
            {viewMode === 'structured' ? (
              <div className="p-8 flex flex-col gap-3 min-h-[760px]">
                <div className="border-b border-nw-line pb-3 flex items-center justify-between gap-2">
                  <div className="min-w-0">
                    <h2 className="text-[16px] font-semibold text-nw-ink leading-snug truncate">{doc.title}</h2>
                    <span className="text-[11px] text-nw-muted font-mono">
                      第 {pageNo} / {totalPages} 页 · {doc.stdCode}
                      {previewRenderer === 'svg_fallback' ? ' · 流式文档分页阅读视图' : ''}
                    </span>
                  </div>
                  <AppBadge tone="info" dense>
                    {currentPageDomBlocks.length} 区块
                  </AppBadge>
                </div>

                {isParsing ? (
                  <div className="py-20 text-center text-[13px] text-nw-type-accent">
                    文档正在后台解析与构建索引，完成后将自动加载原页正文、表格与切片...
                  </div>
                ) : currentPageDomBlocks.length === 0 ? (
                  <div className="py-16 text-center text-[13px] text-nw-muted">
                    第 {pageNo} 页在当前图层筛选下暂无结构化正文，可切换顶部图层或「版面原页」查看。
                  </div>
                ) : (
                  <div className="flex flex-col gap-2.5">
                    {currentPageDomBlocks.map((blk) => {
                      const isHighlighted =
                        blk.nodeId === activeNodeId ||
                        (selectedChunk !== null && (blk.nodeId === selectedChunk.nodeId || blk.nodeId === selectedChunk.parentNodeId));
                      const handleClickBlock = () => {
                        setActiveNodeId(blk.nodeId);
                        const match = chunks.find((c) => c.nodeId === blk.nodeId || c.parentNodeId === blk.nodeId);
                        if (match) {
                          setSelectedChunkUid(match.chunkUid);
                          setRightTab('chunks');
                        }
                      };
                      return (
                        <div
                          key={blk.nodeId}
                          id={`dom-node-${blk.nodeId}`}
                          onClick={handleClickBlock}
                          className={cn(
                            'rounded-[6px] px-3 py-2 transition-colors cursor-pointer border-l-2',
                            isHighlighted
                              ? 'border-l-4 border-nw-accent bg-nw-soft/70 ring-1 ring-nw-accent/30'
                              : 'border-transparent [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle',
                          )}
                        >
                          {blk.layer === 'FURNITURE' && (
                            <span className="text-[10px] font-medium text-nw-muted uppercase tracking-wide block mb-0.5">
                              页眉 / 页脚
                            </span>
                          )}
                          {blk.kind === 'heading' ? (
                            <div
                              className={cn(
                                'font-semibold text-nw-ink leading-snug',
                                blk.level <= 1 ? 'text-[16px]' : blk.level === 2 ? 'text-[14px]' : 'text-[13px]',
                              )}
                            >
                              {blk.title || blk.text}
                            </div>
                          ) : blk.kind === 'table' && blk.tableRows && blk.tableRows.length > 0 ? (
                            <div className="overflow-x-auto border border-nw-line rounded-[6px] my-1">
                              <table className="w-full text-[11px] border-collapse">
                                <thead>
                                  <tr className="bg-surface-subtle border-b border-nw-line text-left">
                                    {blk.tableRows[0].map((cell, ci) => (
                                      <th key={ci} className="px-2.5 py-1.5 font-semibold text-nw-ink border-r border-nw-line last:border-r-0">
                                        {cell}
                                      </th>
                                    ))}
                                  </tr>
                                </thead>
                                <tbody>
                                  {blk.tableRows.slice(1).map((row, ri) => (
                                    <tr key={ri} className="border-b border-border-row last:border-b-0">
                                      {row.map((cell, ci) => (
                                        <td key={ci} className="px-2.5 py-1.5 text-nw-body border-r border-nw-line last:border-r-0 align-top">
                                          {cell}
                                        </td>
                                      ))}
                                    </tr>
                                  ))}
                                </tbody>
                              </table>
                            </div>
                          ) : (
                            <p className="text-[13px] text-nw-body leading-[1.7] whitespace-pre-wrap break-words">
                              {blk.text || blk.title}
                            </p>
                          )}
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            ) : previewObjectUrl && !previewFailed ? (
              <>
                <img
                  src={previewObjectUrl}
                  alt={`${doc.title} 第 ${pageNo} 页预览`}
                  decoding="async"
                  className="w-full h-auto block"
                />
                {activeBoxes.length > 0 && (
                  <svg viewBox="0 0 1000 1000" preserveAspectRatio="none" className="absolute inset-0 w-full h-full pointer-events-none">
                    {activeBoxes.map((b, i) => {
                      const isSel = b.chunkUid === selectedChunkUid;
                      return (
                        <rect
                          key={`${b.chunkUid}-${i}`}
                          x={b.bbox[0]}
                          y={b.bbox[1]}
                          width={Math.max(4, b.bbox[2] - b.bbox[0])}
                          height={Math.max(4, b.bbox[3] - b.bbox[1])}
                          fill={isSel ? 'rgba(34, 100, 229, 0.16)' : 'transparent'}
                          stroke={
                            b.layer === 'NOTES'
                              ? '#C62828'
                              : b.layer === 'FURNITURE'
                                ? '#65758C'
                                : isSel
                                  ? '#2264E5'
                                  : 'rgba(34, 100, 229, 0.28)'
                          }
                          strokeWidth={isSel ? 3.5 : 1.25}
                          strokeDasharray={isSel ? undefined : '8 5'}
                          rx="4"
                        />
                      );
                    })}
                  </svg>
                )}
              </>
            ) : (
              <div className="p-7 flex flex-col gap-5 min-h-[680px]">
                <div className="border-b border-nw-line pb-3 flex flex-col gap-1">
                  <span className={cn('text-[11px] font-medium', isParsing ? 'text-nw-type-accent' : 'text-semantic-danger-ink')}>
                    {isParsing
                      ? '文档正在后台解析与构建索引，完成后将自动加载原页预览...'
                      : isLiveMode
                        ? '暂未获取原页图像预览（可切换至「结构化原文」查看完整内容）'
                        : '离线演示版面预览'}
                  </span>
                  <h2 className="text-[17px] font-semibold text-nw-ink leading-snug">{doc.title}</h2>
                  <span className="text-[11px] text-nw-muted font-mono">
                    文号 {doc.stdCode} 第 {pageNo} 页 共 {totalPages} 页
                  </span>
                </div>

                {layers.BODY && (
                  <div className="p-4 rounded-[8px] bg-nw-soft/45 border border-border-accent-soft flex flex-col gap-2">
                    <span className="text-[11px] font-semibold text-nw-type-accent">#01 文档正文摘要</span>
                    <p className="text-[12px] text-nw-ink leading-[1.6]">
                      {chunks.find((c) => c.pageStart === pageNo)?.chunkText ??
                        chunks[0]?.chunkText ??
                        '当前页暂无可展示的解析文本切片。'}
                    </p>
                  </div>
                )}

                {layers.NOTES && !isLiveMode && (
                  <div className="p-4 rounded-[8px] bg-semantic-danger-bg/60 border border-semantic-danger-border flex items-center justify-between gap-4">
                    <div className="flex flex-col gap-1 text-[11px] text-nw-body">
                      <span className="font-semibold text-semantic-danger-ink">#02 执行说明与签章识别</span>
                      <span>1. 文档自生效日期起执行，原旧版规范同步归档。</span>
                      <span>2. 签章识别已完成版面核验。</span>
                    </div>
                    <div className="w-16 h-16 rounded-full border-2 border-semantic-danger-ink/70 text-semantic-danger-ink text-[10px] font-semibold flex items-center justify-center text-center leading-tight shrink-0">
                      受控文件
                      <br />
                      专用章
                    </div>
                  </div>
                )}

                {layers.BACKGROUND && (
                  <div className="p-3 rounded-[8px] bg-semantic-warning-bg border border-semantic-warning-border text-[11px] text-semantic-warning-ink">
                    背景水印图层已自动剥离，不进入检索文本索引。
                  </div>
                )}
              </div>
            )}
          </div>
        </div>
      </section>

      <section className="w-[min(560px,48vw)] shrink-0 bg-canvas flex flex-col overflow-hidden">
        <div className="flex items-center justify-between border-b border-nw-line pr-4">
          <UnderlineTabs
            value={rightTab}
            onValueChange={(v) => setRightTab(v as typeof rightTab)}
            className="border-b-0"
            items={[
              { value: 'chunks', label: `解析切片 (${search.trim() ? filteredChunks.length : Math.max(totalChunks, filteredChunks.length)})` },
              { value: 'outline', label: '文档大纲' },
              { value: 'tables', label: `结构化表格 (${tables.length})` },
              { value: 'diag', label: '解析诊断' },
            ]}
          />
          {rightTab === 'chunks' && (
            <SearchInput value={search} onChange={setSearch} placeholder="检索切片内容..." className="w-[150px]" />
          )}
        </div>

        {rightTab === 'chunks' && (
          <div role="tabpanel" className="flex-1 overflow-y-auto scrollbar-thin p-4">
            {filteredChunks.length === 0 ? (
              <div className="py-16 text-center text-[13px] text-nw-muted">
                {isParsing
                  ? '文档正在后台解析与切块中，完成后将自动刷新展示切片与表格...'
                  : '暂无匹配的解析切片。'}
              </div>
            ) : (
              <div className="flex flex-col gap-3">
                {filteredChunks.map((chunk) => {
                  const selected = chunk.chunkUid === selectedChunkUid;
                  return (
                    <article
                      key={chunk.chunkUid}
                      role="button"
                      tabIndex={0}
                      aria-pressed={selected}
                      style={{ contentVisibility: 'auto', containIntrinsicSize: '0 168px' }}
                      onClick={() => handleJumpToChunk(chunk)}
                      onKeyDown={(e) => {
                        if (e.key === 'Enter' || e.key === ' ') {
                          e.preventDefault();
                          handleJumpToChunk(chunk);
                        }
                      }}
                      className={cn(
                        'rounded-[10px] border p-4 cursor-pointer transition-colors flex flex-col gap-2',
                        selected ? 'border-nw-accent bg-surface-hover ring-1 ring-nw-accent/20' : 'border-nw-line bg-canvas [@media(hover:hover)_and_(pointer:fine)]:hover:border-border-control-hover',
                      )}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2 min-w-0">
                          <AppBadge tone={chunk.kind === 'seal_note' ? 'danger' : chunk.kind === 'table' ? 'info' : 'neutral'}>
                            #{String(chunk.chunkIndex + 1).padStart(2, '0')}
                          </AppBadge>
                          <span className="text-[12px] font-semibold text-nw-ink truncate">{chunk.headingPath}</span>
                        </div>
                        <span className="text-[11px] text-nw-muted whitespace-nowrap tabular-nums">
                          第 {chunk.pageStart} 页 {chunk.tokenCount} 字
                        </span>
                      </div>

                      <p className="text-[12px] text-nw-body leading-[1.6] whitespace-pre-wrap break-words">{chunk.chunkText}</p>

                      {chunk.tableSummary && (
                        <div className="rounded-[8px] border border-nw-line overflow-hidden mt-1">
                          <table className="w-full text-[11px] border-collapse">
                            <thead>
                              <tr className="bg-surface-subtle border-b border-nw-line text-left text-nw-muted">
                                {chunk.tableSummary.headers.map((h) => (
                                  <th key={h} className="px-2.5 py-1.5 font-medium">{h}</th>
                                ))}
                              </tr>
                            </thead>
                            <tbody>
                              {chunk.tableSummary.rows.map((r, i) => (
                                <tr key={i} className="border-b border-border-row last:border-b-0">
                                  {r.map((cell, ci) => (
                                    <td key={ci} className="px-2.5 py-1.5 text-nw-ink">{cell}</td>
                                  ))}
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      )}

                      <div className="flex flex-wrap gap-1.5 pt-0.5">
                        {chunk.tagFacets.map((tag) => (
                          <AppBadge key={tag} tone="neutral" dense>
                            {tag}
                          </AppBadge>
                        ))}
                      </div>
                    </article>
                  );
                })}
                {!search.trim() && chunks.length < totalChunks && (
                  <div className="pt-2 pb-4 flex justify-center">
                    <AppButton variant="outline" size="sm" disabled={loadingMoreChunks} onClick={() => void loadMoreChunks()}>
                      {loadingMoreChunks ? '加载中...' : `加载更多切片（已加载 ${chunks.length} / ${totalChunks}）`}
                    </AppButton>
                  </div>
                )}
              </div>
            )}
          </div>
        )}

        {rightTab === 'outline' && (
          <div role="tabpanel" className="flex-1 overflow-y-auto scrollbar-thin p-4 flex flex-col gap-2">
            {outline.length === 0 ? (
              <div className="py-16 text-center text-[13px] text-nw-muted">当前文档暂无解析目录树。</div>
            ) : (
              outline.map((node) => {
                const nodePageMatch = String(node.pageRange ?? '').match(/\d+/);
                const nodePage = nodePageMatch ? Math.max(1, Number(nodePageMatch[0])) : 1;
                return (
                  <Collapsible.Root key={node.nodeId} defaultOpen>
                    <div className="border border-nw-line rounded-[10px] overflow-hidden bg-canvas">
                      <Collapsible.Trigger
                        onClick={() => handleJumpToDomNode(node.nodeId, nodePage)}
                        className="w-full px-3.5 py-2.5 flex items-center justify-between gap-2 text-left bg-surface-subtle [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted transition-colors"
                      >
                        <span className="flex items-center gap-2 text-[13px] font-semibold text-nw-ink truncate">
                          <ChevronDown className="w-3.5 h-3.5 text-nw-muted shrink-0" strokeWidth={1.75} />
                          <span className="truncate">{node.title}</span>
                        </span>
                        <span className="text-[11px] text-nw-muted tabular-nums whitespace-nowrap">{node.pageRange}</span>
                      </Collapsible.Trigger>
                      {(node.children?.length ?? 0) > 0 && (
                        <Collapsible.Panel>
                          <div className="p-2 flex flex-col gap-1">
                            {(node.children ?? []).map((ch) => {
                              const matched = String(ch.pageRange ?? '').match(/\d+/);
                              const chPage = matched ? Math.max(1, Number(matched[0])) : nodePage;
                              return (
                                <button
                                  key={ch.nodeId}
                                  type="button"
                                  onClick={() => handleJumpToDomNode(ch.nodeId, chPage)}
                                  className="h-8 px-3 rounded-[6px] flex items-center justify-between text-[12px] text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-nw-soft [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-type-accent"
                                >
                                  <span className="truncate">{ch.title}</span>
                                  <span className="text-nw-muted tabular-nums">{ch.pageRange} · {ch.tokenCount} 字</span>
                                </button>
                              );
                            })}
                          </div>
                        </Collapsible.Panel>
                      )}
                    </div>
                  </Collapsible.Root>
                );
              })
            )}
          </div>
        )}

        {rightTab === 'tables' && (
          <div role="tabpanel" className="flex-1 overflow-y-auto scrollbar-thin p-4 flex flex-col gap-3">
            <div className="flex flex-col gap-2">
              {tables.length === 0 ? (
                <div className="py-12 text-center text-[13px] text-nw-muted">当前文档未提取到结构化表格。</div>
              ) : (
                tables.map((t) => (
                  <div key={t.tableUid} className="p-3 rounded-[10px] border border-nw-line bg-surface-subtle flex items-center justify-between gap-3">
                    <div className="flex items-center gap-2.5 min-w-0">
                      <Table2 className="w-4 h-4 text-nw-accent shrink-0" strokeWidth={1.75} />
                      <div className="flex flex-col min-w-0">
                        <span className="text-[13px] font-medium text-nw-ink truncate">{t.tableTitle}</span>
                        <span className="text-[11px] text-nw-muted tabular-nums">{t.rowCount} 行 {t.columns.length} 列</span>
                      </div>
                    </div>
                    <AppButton variant="outline" size="sm" onClick={() => void runTableQuery(t.tableUid)}>
                      预览数据
                    </AppButton>
                  </div>
                ))
              )}
            </div>

            {tableResult && (
              <div className="border border-nw-line rounded-[10px] overflow-x-auto bg-canvas">
                <table className="w-full text-[12px] border-collapse">
                  <thead>
                    <tr className="bg-surface-subtle border-b border-nw-line text-left">
                      {tableResult.columns.map((col) => (
                        <th key={col} className="px-3 py-2 text-[12px] font-semibold text-nw-muted whitespace-nowrap">
                          {col}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {tableResult.rows.map((r, idx) => (
                      <tr key={idx} className="h-9 border-b border-border-row last:border-b-0">
                        {tableResult.columns.map((col) => (
                          <td key={col} className="px-3 py-1.5 text-nw-ink whitespace-nowrap tabular-nums">
                            {String(r[col] ?? '—')}
                          </td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )}

        {rightTab === 'diag' && (
          <div role="tabpanel" className="flex-1 overflow-y-auto scrollbar-thin p-4 flex flex-col gap-3">
            <div className="p-3.5 rounded-[10px] bg-surface-subtle border border-nw-line flex flex-col gap-1.5">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[13px] font-semibold text-nw-ink">解析流水线与算子链路</span>
                {diagnostics.pipelineName && (
                  <AppBadge tone="info" dense>
                    {diagnostics.pipelineName}
                  </AppBadge>
                )}
              </div>
              <span className="text-[12px] text-nw-body">
                {diagnostics.operatorTraces.length > 0
                  ? `共执行 ${diagnostics.operatorTraces.length} 个版本化解析算子，总耗时 ${totalOpMs.toFixed(1)} ms；识别 ${totalPages} 页、${Math.max(totalChunks, chunks.length)} 条切块、${tables.length} 张结构化表格。`
                  : domProbePages > 0
                    ? `已完成 ${domProbePages} 页版面与文字层探针检测，共提取 ${Math.max(totalChunks, chunks.length)} 条切块、${tables.length} 张结构化表格。`
                    : `已提取 ${Math.max(totalChunks, chunks.length)} 条切块、${tables.length} 张结构化表格。`}
              </span>
              {diagnostics.compiledDigest && (
                <span className="text-[11px] font-mono text-nw-muted truncate">
                  编译摘要：{diagnostics.compiledDigest.slice(0, 16)} · 执行 ID：{diagnostics.latestRunUid ?? '—'}
                </span>
              )}
              {domWarnings.length > 0 && (
                <div className="flex flex-col gap-1 pt-1">
                  {domWarnings.map((w, idx) => (
                    <span key={idx} className="text-[11px] text-semantic-warning-ink">
                      [{String(w.code ?? 'WARN')}] {String(w.message ?? JSON.stringify(w))}
                    </span>
                  ))}
                </div>
              )}
            </div>

            {diagnostics.operatorTraces.length > 0 && (
              <div className="border border-nw-line rounded-[10px] overflow-hidden bg-canvas">
                <div className="px-3.5 py-2.5 bg-surface-subtle border-b border-nw-line flex items-center justify-between">
                  <span className="text-[12px] font-semibold text-nw-muted">算子执行明细（DAG 拓扑顺序）</span>
                  <Cpu className="w-3.5 h-3.5 text-nw-muted" strokeWidth={1.75} />
                </div>
                {diagnostics.operatorTraces.map((tr, idx) => {
                  const baseOp = tr.op.split('@')[0];
                  const label = OPERATOR_LABELS[baseOp] ?? tr.op;
                  return (
                    <div key={`${tr.nodeId}-${idx}`} className="px-3.5 py-2.5 border-b border-border-row last:border-b-0 flex flex-col gap-1">
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-2 min-w-0">
                          <span className="text-[11px] font-mono text-nw-muted tabular-nums">#{idx + 1}</span>
                          <span className="text-[12px] font-semibold text-nw-ink font-mono truncate">{tr.op}</span>
                          <AppBadge tone={tr.status === 'ok' ? 'success' : 'warning'} dense>
                            {tr.status === 'ok' ? '正常' : tr.status}
                          </AppBadge>
                        </div>
                        <span className="text-[11px] font-mono text-nw-muted tabular-nums whitespace-nowrap">
                          {tr.durationMs.toFixed(1)} ms
                        </span>
                      </div>
                      <div className="flex items-center justify-between gap-2 text-[11px] text-nw-muted">
                        <span>{label}</span>
                        <span className="truncate">{summarizeOperatorDetail(tr.op, tr.detail)}</span>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}

            <div className="border border-nw-line rounded-[10px] overflow-hidden">
              <div className="px-3.5 py-2.5 bg-surface-subtle border-b border-nw-line flex items-center justify-between">
                <span className="text-[12px] font-semibold text-nw-muted">归档包条目索引</span>
                <Download className="w-3.5 h-3.5 text-nw-muted" strokeWidth={1.75} />
              </div>
              {docpackEntries.length === 0 ? (
                <div className="px-3.5 py-6 text-center text-[12px] text-nw-muted">暂无归档包条目记录。</div>
              ) : (
                docpackEntries.map((entry, idx) => (
                  <div key={idx} className="px-3.5 py-2.5 border-b border-border-row last:border-b-0 flex items-center justify-between text-[12px]">
                    <span className="font-mono text-nw-ink">{String(entry.name ?? entry.path ?? `entry-${idx}`)}</span>
                    <span className="text-nw-muted tabular-nums">{String(entry.size_bytes ?? entry.size ?? 0)} B</span>
                  </div>
                ))
              )}
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
