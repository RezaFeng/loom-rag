import { setDefaultFileViewerAssetBaseUrl } from '@file-viewer/core';
import liteRenderers from '@file-viewer/preset-lite';
import officeRenderers from '@file-viewer/preset-office';
import {
  FileViewer,
  useFileViewerState,
  type FileViewerHandle,
  type ViewerOptions,
} from '@file-viewer/react';
import {
  AlertTriangle,
  ChevronDown,
  ChevronUp,
  RefreshCw,
  Search,
  X,
} from 'lucide-react';
import {
  useEffect,
  useImperativeHandle,
  useRef,
  useState,
  type Ref,
} from 'react';
import { AppButton } from '@/components/ui/button';
import {
  ensureAllOfficeFonts,
  ensureOfficeFonts,
  ensureOfficeFontsForDocxNames,
  isDocxFile,
  needsAllOfficeFonts,
} from '@/lib/office-fonts';
import {
  anchorChunkInStage,
  clearChunkDomHighlight,
  detectViewerFormat,
  queryAllAcrossShadow,
  type ChunkDomTarget,
} from './file-viewer-dom-anchor';

// 离线 Worker / WASM / 字体由 assets:viewer 预置在 public/file-viewer 下
setDefaultFileViewerAssetBaseUrl(`${import.meta.env.BASE_URL}file-viewer/`);

const filteredOfficeRenderers = {
  ...officeRenderers,
  renderers: officeRenderers.renderers.filter(
    (renderer) => (renderer.definitions?.length ?? 0) > 0,
  ),
};

const viewerOptions: ViewerOptions = {
  preset: [filteredOfficeRenderers, liteRenderers],
  autoRenderers: false,
  theme: 'light',
  locale: 'zh-CN',
  toolbar: false,
  search: true,
  docx: {
    worker: false,
    awaitLayout: false,
    reviewMode: 'final',
    progressive: false,
    renderYieldEveryMs: 0,
  },
  pdf: { toolbar: false, zoomToolbar: false },
  image: { rotation: false },
};

export interface FileViewerJumpRequest {
  tick: number;
  pageNo: number;
  pageNumbers?: number[];
  target: ChunkDomTarget;
}

export interface FileViewerMeta {
  ready: boolean;
  loading: boolean;
  page?: number;
  zoomPercent: number;
  canZoomIn: boolean;
  canZoomOut: boolean;
  canResetZoom: boolean;
  searchTotal: number;
  searchIndex: number;
  fullscreen: boolean;
  error: string | null;
}

export interface FileViewerPaneControls {
  zoomIn: () => void;
  zoomOut: () => void;
  resetZoom: () => void;
  goToPage: (page: number) => void;
  toggleSearch: () => void;
  toggleFullscreen: () => void;
  reload: () => void;
}

export interface FileViewerPaneProps {
  file: File;
  jumpRequest: FileViewerJumpRequest | null;
  onMetaChange?: (meta: FileViewerMeta) => void;
  onRetry?: () => void;
  controlRef?: Ref<FileViewerPaneControls>;
}

export default function FileViewerPane({
  file,
  jumpRequest,
  onMetaChange,
  onRetry,
  controlRef,
}: FileViewerPaneProps) {
  const stageRef = useRef<HTMLDivElement>(null);
  const viewerRef = useRef<FileViewerHandle>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const { state, onStateChange } = useFileViewerState();
  const [searching, setSearching] = useState(false);
  const [searchQuery, setSearchQuery] = useState('');
  const [fullscreen, setFullscreen] = useState(false);

  const format = detectViewerFormat(file.name, file.type);

  useEffect(() => {
    const syncFullscreen = () => {
      setFullscreen(document.fullscreenElement === stageRef.current);
    };
    document.addEventListener('fullscreenchange', syncFullscreen);
    return () => {
      document.removeEventListener('fullscreenchange', syncFullscreen);
      clearChunkDomHighlight();
    };
  }, []);

  useEffect(() => {
    clearChunkDomHighlight();
  }, [file]);

  // 按需注入自托管公文字体表：DOCX 通过补丁派发的 nw-docx-fonts 精确按需加载，PDF/XLSX/PPTX/OFD 等全量注册
  useEffect(() => {
    const el = stageRef.current;
    if (isDocxFile(file.name)) {
      ensureOfficeFonts(['times-new-roman']);
      if (!el) return;
      const onDocxFonts = (event: Event) => {
        const detail = (event as CustomEvent<{ fonts?: string[] }>).detail;
        if (Array.isArray(detail?.fonts)) {
          ensureOfficeFontsForDocxNames(detail.fonts);
        }
      };
      el.addEventListener('nw-docx-fonts', onDocxFonts);
      return () => el.removeEventListener('nw-docx-fonts', onDocxFonts);
    }
    if (needsAllOfficeFonts(file.name)) {
      ensureAllOfficeFonts();
    }
    return undefined;
  }, [file.name]);

  useEffect(() => {
    if (searching) {
      window.requestAnimationFrame(() => searchInputRef.current?.focus());
    }
  }, [searching]);

  useEffect(() => {
    if (!onMetaChange) return;
    const rawPage = state.viewState?.page;
    const page = typeof rawPage === 'number' && Number.isInteger(rawPage) && rawPage >= 1 ? rawPage : undefined;
    const zoomPercent = state.zoom ? Math.round(state.zoom.scale * 100) : 100;
    onMetaChange({
      ready: state.ready,
      loading: state.loading,
      page,
      zoomPercent,
      canZoomIn: state.zoom?.canZoomIn ?? false,
      canZoomOut: state.zoom?.canZoomOut ?? false,
      canResetZoom: state.zoom?.canReset ?? false,
      searchTotal: state.search?.total ?? 0,
      searchIndex: state.search?.currentIndex ?? -1,
      fullscreen,
      error: state.error ? (state.error instanceof Error ? state.error.message : String(state.error)) : null,
    });
  }, [state, fullscreen, onMetaChange]);

  useImperativeHandle(
    controlRef,
    () => ({
      zoomIn: () => {
        void viewerRef.current?.zoomIn();
      },
      zoomOut: () => {
        void viewerRef.current?.zoomOut();
      },
      resetZoom: () => {
        void viewerRef.current?.resetZoom();
      },
      goToPage: (page: number) => {
        const target = Math.max(1, page);
        void viewerRef.current?.applyViewState({ page: target }).catch(() => {
          const stage = stageRef.current;
          if (!stage) return;
          const pageEl = queryAllAcrossShadow<HTMLElement>(
            stage,
            `.pdfViewer .page[data-page-number="${target}"]`,
          )[0];
          pageEl?.scrollIntoView({ behavior: 'smooth', block: 'start' });
        });
      },
      toggleSearch: () => {
        setSearching((prev) => {
          if (prev) {
            void viewerRef.current?.clearDocumentSearch();
            setSearchQuery('');
          }
          return !prev;
        });
      },
      toggleFullscreen: () => {
        if (document.fullscreenElement === stageRef.current) {
          void document.exitFullscreen();
        } else {
          void stageRef.current?.requestFullscreen?.();
        }
      },
      reload: () => {
        void viewerRef.current?.reload();
      },
    }),
    [],
  );

  // 响应右侧切片 / 大纲点击：跳转页码 + Shadow DOM 全量切片文本精确高亮
  useEffect(() => {
    if (!state.ready || !jumpRequest || jumpRequest.tick <= 0) return;
    const stage = stageRef.current;
    if (!stage) return;

    let cancelled = false;
    const timers: number[] = [];

    const runJump = async () => {
      const targetPage = Math.max(1, jumpRequest.pageNo);
      const pageNumbers =
        jumpRequest.pageNumbers && jumpRequest.pageNumbers.length > 0
          ? jumpRequest.pageNumbers
          : [targetPage];

      if ((format === 'pdf' || format === 'ofd' || format === 'pptx') && viewerRef.current) {
        try {
          await viewerRef.current.applyViewState({ page: targetPage });
        } catch {
          const pageEl = queryAllAcrossShadow<HTMLElement>(
            stage,
            `.pdfViewer .page[data-page-number="${targetPage}"]`,
          )[0];
          pageEl?.scrollIntoView({ behavior: 'smooth', block: 'start' });
        }
      }

      if (cancelled) return;

      let hasScrolled = false;
      let hasMatched = false;

      const tryAnchor = (attempt: number) => {
        if (cancelled) return;
        const result = anchorChunkInStage(
          stage,
          format,
          pageNumbers,
          jumpRequest.target,
          !hasScrolled,
        );
        if (result.matched) {
          hasMatched = true;
          hasScrolled = true;
          if (result.coverage >= 0.9) return;
        }

        if (attempt === 0) {
          timers.push(window.setTimeout(() => tryAnchor(1), 160));
        } else if (attempt === 1) {
          timers.push(window.setTimeout(() => tryAnchor(2), 380));
        } else if (!hasMatched && viewerRef.current) {
          const fallbackQuery = jumpRequest.target.fallbackSearchQuery;
          if (fallbackQuery.length >= 2) {
            void viewerRef.current.searchDocument(fallbackQuery).catch(() => undefined);
          }
        }
      };

      tryAnchor(0);
    };

    void runJump();

    return () => {
      cancelled = true;
      for (const t of timers) window.clearTimeout(t);
    };
  }, [state.ready, jumpRequest, format]);

  const searchTotal = state.search?.total ?? 0;
  const searchIndex = state.search?.currentIndex ?? -1;

  return (
    <div ref={stageRef} className="relative flex-1 min-h-0 w-full h-full bg-page-bg overflow-hidden">
      <FileViewer
        ref={viewerRef}
        className="w-full h-full"
        file={file}
        options={viewerOptions}
        onStateChange={onStateChange}
      />

      {state.loading && !state.ready && state.error === null && (
        <div
          data-viewer-overlay="true"
          className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-2 bg-page-bg/85 backdrop-blur-[1px]"
        >
          <span className="text-[13px] font-medium text-nw-ink">正在使用 File Viewer 渲染原件 DOM...</span>
          <span className="text-[11px] text-nw-muted">{file.name}</span>
        </div>
      )}

      {state.error !== null && (
        <div
          data-viewer-overlay="true"
          className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-3 bg-page-bg p-6 text-center"
        >
          <AlertTriangle className="w-7 h-7 text-semantic-warning-ink" strokeWidth={1.75} />
          <div className="flex flex-col gap-1">
            <span className="text-[14px] font-semibold text-nw-ink">原件渲染失败</span>
            <span className="text-[12px] text-nw-muted max-w-[360px]">
              {state.error instanceof Error ? state.error.message : '可点击重试，或切换至「解析结构」查看正文与切片'}
            </span>
          </div>
          <div className="flex items-center gap-2">
            <AppButton
              variant="outline"
              size="sm"
              onClick={() => {
                if (onRetry) onRetry();
                else void viewerRef.current?.reload();
              }}
            >
              <RefreshCw className="w-3.5 h-3.5 mr-1" />
              重新加载
            </AppButton>
          </div>
        </div>
      )}

      {searching && state.ready && (
        <div
          data-viewer-overlay="true"
          className="absolute top-3 right-3 z-20 flex h-10 w-[min(320px,calc(100%-24px))] items-center gap-1 rounded-[10px] border border-border-control bg-canvas/95 px-2.5 shadow-[0_6px_20px_rgba(16,31,69,0.12)] backdrop-blur-sm"
        >
          <Search className="w-3.5 h-3.5 shrink-0 text-nw-muted" strokeWidth={1.75} />
          <input
            ref={searchInputRef}
            type="text"
            value={searchQuery}
            placeholder="在原件中搜索..."
            aria-label="在原件中搜索"
            onChange={(e) => {
              const q = e.target.value;
              setSearchQuery(q);
              if (q.trim()) void viewerRef.current?.searchDocument(q.trim());
              else void viewerRef.current?.clearDocumentSearch();
            }}
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                if (e.shiftKey) void viewerRef.current?.previousSearchResult();
                else void viewerRef.current?.nextSearchResult();
              } else if (e.key === 'Escape') {
                void viewerRef.current?.clearDocumentSearch();
                setSearchQuery('');
                setSearching(false);
              }
            }}
            className="h-7 min-w-0 flex-1 bg-transparent px-1 text-[12px] text-nw-ink outline-none placeholder:text-nw-muted"
          />
          <span className="min-w-9 shrink-0 text-center text-[11px] text-nw-muted tabular-nums">
            {searchTotal ? `${searchIndex + 1}/${searchTotal}` : '0/0'}
          </span>
          <button
            type="button"
            disabled={!searchTotal}
            onClick={() => void viewerRef.current?.previousSearchResult()}
            aria-label="上一个匹配"
            className="w-6 h-6 inline-flex items-center justify-center rounded-[5px] text-nw-body disabled:opacity-40 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle"
          >
            <ChevronUp className="w-3.5 h-3.5" strokeWidth={1.75} />
          </button>
          <button
            type="button"
            disabled={!searchTotal}
            onClick={() => void viewerRef.current?.nextSearchResult()}
            aria-label="下一个匹配"
            className="w-6 h-6 inline-flex items-center justify-center rounded-[5px] text-nw-body disabled:opacity-40 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle"
          >
            <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.75} />
          </button>
          <button
            type="button"
            onClick={() => {
              void viewerRef.current?.clearDocumentSearch();
              setSearchQuery('');
              setSearching(false);
            }}
            aria-label="关闭原件搜索"
            className="w-6 h-6 inline-flex items-center justify-center rounded-[5px] text-nw-body [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle"
          >
            <X className="w-3.5 h-3.5" strokeWidth={1.75} />
          </button>
        </div>
      )}
    </div>
  );
}
