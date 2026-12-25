import { useEffect, useState } from 'react';
import { Collapsible } from '@base-ui/react/collapsible';
import {
  ChevronLeft,
  ChevronRight,
  ChevronDown,
  Download,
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
  fetchPagePreviewObjectUrl,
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
  DocumentRecord,
  DomOutlineNode,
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

export function DocumentCompareView({ doc, kbId, isLiveMode }: DocumentCompareViewProps) {
  const { pushToast } = useToast();
  const [rightTab, setRightTab] = useState<'chunks' | 'outline' | 'tables' | 'diag'>('chunks');
  const [pageNo, setPageNo] = useState(isLiveMode ? 1 : Math.min(3, Math.max(1, doc.pageCount)));
  const [domProbePages, setDomProbePages] = useState(0);
  const [zoom, setZoom] = useState(100);
  const [search, setSearch] = useState('');
  const [selectedChunkUid, setSelectedChunkUid] = useState<string>('');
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
  const [previewState, setPreviewState] = useState<{ key: string; url: string | null; failed: boolean }>({
    key: '',
    url: null,
    failed: false,
  });
  const activePreviewKey = `${kbId}:${doc.docUid}:${pageNo}`;
  const previewObjectUrl = previewState.key === activePreviewKey ? previewState.url : null;
  const previewFailed = previewState.key === activePreviewKey ? previewState.failed : false;

  const isParsing = isLiveMode && (doc.ingestStatus === 'QUEUED' || doc.ingestStatus === 'PROCESSING');

  useEffect(() => {
    let active = true;
    Promise.allSettled([
      kbApi.getDocumentChunks(kbId, doc.docUid, 1, 100),
      kbApi.getDocumentDom(kbId, doc.docUid),
      kbApi.listTables(kbId, doc.docUid),
      kbApi.getDocumentDocpack(kbId, doc.docUid),
    ]).then(([chunkRes, domRes, tblRes, dpRes]) => {
      if (!active) return;
      if (chunkRes.status === 'fulfilled') {
        const mapped = mapChunkRecords(chunkRes.value.records);
        setChunks(mapped);
        setTotalChunks(typeof chunkRes.value.total === 'number' ? chunkRes.value.total : mapped.length);
        setChunkPage(1);
        if (mapped.length > 0) setSelectedChunkUid(mapped[0].chunkUid);
      } else if (!isLiveMode) {
        setChunks(INITIAL_DOC_CHUNKS);
        setTotalChunks(INITIAL_DOC_CHUNKS.length);
        setSelectedChunkUid('chk-02');
      }

      if (domRes.status === 'fulfilled') {
        const treeObj = domRes.value.tree as Record<string, unknown> | undefined;
        if (Array.isArray(treeObj?.root_nodes)) {
          setOutline(mapDomOutlineNodes(treeObj.root_nodes as Array<Record<string, unknown>>));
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
    });
    return () => {
      active = false;
    };
  }, [doc.docUid, doc.ingestStatus, doc.version, kbId, isLiveMode]);

  useEffect(() => {
    const controller = new AbortController();
    let createdUrl: string | null = null;
    const reqKey = `${kbId}:${doc.docUid}:${pageNo}`;

    fetchPagePreviewObjectUrl(kbId, doc.docUid, pageNo, controller.signal)
      .then((objectUrl) => {
        if (controller.signal.aborted) {
          URL.revokeObjectURL(objectUrl);
          return;
        }
        createdUrl = objectUrl;
        setPreviewState({ key: reqKey, url: objectUrl, failed: false });
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setPreviewState({ key: reqKey, url: null, failed: true });
        }
      });

    return () => {
      controller.abort();
      if (createdUrl) URL.revokeObjectURL(createdUrl);
    };
  }, [kbId, doc.docUid, doc.ingestStatus, doc.version, pageNo]);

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

  const filteredChunks = chunks.filter((c) => {
    if (!search.trim()) return true;
    const q = search.trim().toLowerCase();
    return c.chunkText.toLowerCase().includes(q) || c.headingPath.toLowerCase().includes(q);
  });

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

  const totalPages = Math.max(
    1,
    doc.pageCount,
    pageNo,
    domProbePages,
    ...chunks.map((c) => c.pageStart),
  );

  const activeBoxes = chunks
    .flatMap((c) => c.provBoxes.map((box) => ({ ...box, chunkUid: c.chunkUid })))
    .filter((b) => b.pageNo === pageNo && layers[b.layer]);

  return (
    <div className="flex-1 min-h-0 flex overflow-hidden">
      <section className="flex-1 min-w-0 bg-page-bg border-r border-nw-line flex flex-col overflow-hidden">
        <div className="h-[46px] shrink-0 bg-canvas border-b border-nw-line px-4 flex items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <span className="text-[13px] font-semibold text-nw-ink">电子原件页</span>
            <div className="inline-flex items-center border border-border-control rounded-[8px] h-7 px-1 gap-1 bg-surface-subtle">
              <button
                type="button"
                aria-label="上一页"
                onClick={() => setPageNo((p) => Math.max(1, p - 1))}
                className="w-5 h-5 inline-flex items-center justify-center rounded-[4px] [@media(hover:hover)_and_(pointer:fine)]:hover:bg-canvas"
              >
                <ChevronLeft className="w-3.5 h-3.5" strokeWidth={1.75} />
              </button>
              <span className="text-[12px] font-medium tabular-nums px-1.5">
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
          </div>

          <div className="flex items-center gap-1.5">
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

        <div className="flex-1 overflow-auto scrollbar-thin p-6 flex items-start justify-center">
          <div
            style={{ width: `${Math.round(520 * (zoom / 100))}px` }}
            className="relative bg-canvas border border-border-control rounded-[8px] shadow-[0_6px_24px_rgba(16,31,69,0.06)] overflow-hidden shrink-0"
          >
            {previewObjectUrl && !previewFailed ? (
              <img
                src={previewObjectUrl}
                alt={`${doc.title} 第 ${pageNo} 页预览`}
                decoding="async"
                className="w-full h-auto block"
              />
            ) : (
              <div className="p-7 flex flex-col gap-5 min-h-[680px]">
                <div className="border-b border-nw-line pb-3 flex flex-col gap-1">
                  <span className={cn('text-[11px] font-medium', isParsing ? 'text-nw-type-accent' : 'text-semantic-danger-ink')}>
                    {isParsing
                      ? '文档正在后台解析与构建索引，完成后将自动加载原页预览...'
                      : isLiveMode
                        ? '暂未获取原页图像预览'
                        : '离线演示版面预览'}
                  </span>
                  <h2 className="text-[17px] font-semibold text-nw-ink leading-snug">{doc.title}</h2>
                  <span className="text-[11px] text-nw-muted font-mono">
                    文号 {doc.stdCode} 第 {pageNo} 页 共 {doc.pageCount} 页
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

            {previewObjectUrl && !previewFailed && activeBoxes.length > 0 && (
              <svg viewBox="0 0 1000 1000" preserveAspectRatio="none" className="absolute inset-0 w-full h-full pointer-events-none">
                {activeBoxes.map((b, i) => (
                  <rect
                    key={`${b.chunkUid}-${i}`}
                    x={b.bbox[0]}
                    y={b.bbox[1]}
                    width={b.bbox[2] - b.bbox[0]}
                    height={b.bbox[3] - b.bbox[1]}
                    fill={b.chunkUid === selectedChunkUid ? 'rgba(34, 100, 229, 0.14)' : 'rgba(34, 100, 229, 0.05)'}
                    stroke={b.layer === 'NOTES' ? '#C62828' : b.layer === 'FURNITURE' ? '#65758C' : '#2264E5'}
                    strokeWidth={b.chunkUid === selectedChunkUid ? 4 : 2}
                    strokeDasharray={b.precision === 'PrecExactElement' ? undefined : '10 6'}
                    rx="8"
                  />
                ))}
              </svg>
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
                      onClick={() => {
                        setSelectedChunkUid(chunk.chunkUid);
                        setPageNo(chunk.pageStart);
                      }}
                      onKeyDown={(e) => {
                        if (e.key === 'Enter' || e.key === ' ') {
                          e.preventDefault();
                          setSelectedChunkUid(chunk.chunkUid);
                          setPageNo(chunk.pageStart);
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

                      <p className="text-[12px] text-nw-body leading-[1.6]">{chunk.chunkText}</p>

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
              outline.map((node) => (
                <Collapsible.Root key={node.nodeId} defaultOpen>
                  <div className="border border-nw-line rounded-[10px] overflow-hidden bg-canvas">
                    <Collapsible.Trigger className="w-full px-3.5 py-2.5 flex items-center justify-between gap-2 text-left bg-surface-subtle [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-muted transition-colors">
                      <span className="flex items-center gap-2 text-[13px] font-semibold text-nw-ink">
                        <ChevronDown className="w-3.5 h-3.5 text-nw-muted" strokeWidth={1.75} />
                        {node.title}
                      </span>
                      <span className="text-[11px] text-nw-muted tabular-nums whitespace-nowrap">{node.pageRange}</span>
                    </Collapsible.Trigger>
                    <Collapsible.Panel>
                      <div className="p-2 flex flex-col gap-1">
                        {(node.children ?? []).map((ch) => (
                          <button
                            key={ch.nodeId}
                            type="button"
                            onClick={() => {
                              const matched = String(ch.pageRange ?? '').match(/\d+/);
                              setPageNo(matched ? Math.max(1, Number(matched[0])) : 1);
                            }}
                            className="h-8 px-3 rounded-[6px] flex items-center justify-between text-[12px] text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-nw-soft [@media(hover:hover)_and_(pointer:fine)]:hover:text-nw-type-accent"
                          >
                            <span className="truncate">{ch.title}</span>
                            <span className="text-nw-muted tabular-nums">{ch.tokenCount} 字</span>
                          </button>
                        ))}
                      </div>
                    </Collapsible.Panel>
                  </div>
                </Collapsible.Root>
              ))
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
              <span className="text-[13px] font-semibold text-nw-ink">页面级自动探针摘要</span>
              <span className="text-[12px] text-nw-body">
                {domProbePages > 0
                  ? `已完成 ${domProbePages} 页版面与文字层探针检测，共提取 ${chunks.length} 条切块、${tables.length} 张结构化表格。`
                  : `已提取 ${chunks.length} 条切块、${tables.length} 张结构化表格，无乱码偏移。`}
              </span>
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
