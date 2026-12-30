import {
  setDefaultFileViewerAssetBaseUrl,
  type FileRenderHandler,
  type FileViewerRenderedInstance,
  type FileViewerRendererPlugin,
} from '@file-viewer/core';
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
  useCallback,
  useEffect,
  useImperativeHandle,
  useMemo,
  useRef,
  useState,
  type Ref,
} from 'react';
import { AppButton } from '@/components/ui/button';
import {
  ensureOfficeFonts,
  ensureOfficeFontsForDocxNames,
  isDocxFile,
  observeOfficeFontFallbacks,
  supportsOnDemandOfficeFonts,
} from '@/lib/office-fonts';
import {
  anchorChunkInStage,
  clearChunkDomHighlight,
  detectViewerFormat,
  queryAllAcrossShadow,
  type ChunkDomTarget,
  type ViewerFormat,
} from './file-viewer-dom-anchor';

// 离线 Worker / WASM / 字体由 assets:viewer 预置在 public/file-viewer 下
setDefaultFileViewerAssetBaseUrl(`${import.meta.env.BASE_URL}file-viewer/`);

type RendererPlugin = FileViewerRendererPlugin<
  FileRenderHandler<FileViewerRenderedInstance, HTMLDivElement>
>;

const rendererCache = new Map<ViewerFormat, Promise<RendererPlugin>>();

function isNativeTextFormat(format: ViewerFormat): boolean {
  return format === 'text' || format === 'markdown';
}

function loadRendererForFormat(format: ViewerFormat): Promise<RendererPlugin> {
  const cached = rendererCache.get(format);
  if (cached) return cached;

  const loader = (async (): Promise<RendererPlugin> => {
    switch (format) {
      case 'pdf': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-pdf');
        return (mod.pdfRenderer ?? mod.default) as RendererPlugin;
      }
      case 'ofd': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-ofd');
        return (mod.ofdRenderer ?? mod.default) as RendererPlugin;
      }
      case 'docx': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-word');
        return (mod.wordRenderer ?? mod.default) as RendererPlugin;
      }
      case 'pptx': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-presentation');
        return (mod.presentationRenderer ?? mod.default) as RendererPlugin;
      }
      case 'spreadsheet': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-spreadsheet');
        return (mod.spreadsheetRenderer ?? mod.default) as RendererPlugin;
      }
      case 'image': {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-lite
        const mod = await import('@file-viewer/renderer-image');
        return (mod.imageRenderer ?? mod.default) as RendererPlugin;
      }
      default: {
        // @ts-expect-error Resolved by Vite alias from @file-viewer/preset-office
        const mod = await import('@file-viewer/renderer-pdf');
        return (mod.pdfRenderer ?? mod.default) as RendererPlugin;
      }
    }
  })();

  rendererCache.set(format, loader);
  loader.catch(() => {
    rendererCache.delete(format);
  });
  return loader;
}

const SEARCH_DEBOUNCE_MS = 250;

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

function readFileAsText(file: File): Promise<string> {
  if (typeof file.text === 'function') {
    return file.text();
  }
  return new Promise<string>((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(typeof reader.result === 'string' ? reader.result : '');
    reader.onerror = () => reject(reader.error ?? new Error('文本原件读取失败'));
    reader.readAsText(file);
  });
}

function findTextMatchIndices(text: string, query: string): number[] {
  const needle = query.trim().toLowerCase();
  if (!needle) return [];
  const hay = text.toLowerCase();
  const hits: number[] = [];
  let pos = 0;
  while (pos <= hay.length - needle.length) {
    const idx = hay.indexOf(needle, pos);
    if (idx < 0) break;
    hits.push(idx);
    pos = idx + needle.length;
    if (hits.length >= 1000) break;
  }
  return hits;
}

export default function FileViewerPane({
  file,
  jumpRequest,
  onMetaChange,
  onRetry,
  controlRef,
}: FileViewerPaneProps) {
  const stageRef = useRef<HTMLDivElement>(null);
  const nativeScrollRef = useRef<HTMLDivElement>(null);
  const viewerRef = useRef<FileViewerHandle>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const searchDebounceRef = useRef<number | null>(null);
  const isComposingRef = useRef(false);

  const { state, onStateChange } = useFileViewerState();
  const [searching, setSearching] = useState(false);
  const [searchQuery, setSearchQuery] = useState('');
  const [debouncedNativeQuery, setDebouncedNativeQuery] = useState('');
  const [nativeSearchIndex, setNativeSearchIndex] = useState(-1);
  const [fullscreen, setFullscreen] = useState(false);

  const format = detectViewerFormat(file.name, file.type);
  const useNativePreview = isNativeTextFormat(format);

  const [nativeState, setNativeState] = useState<{
    file: File | null;
    text: string;
    loading: boolean;
    error: string | null;
  }>({
    file: null,
    text: '',
    loading: false,
    error: null,
  });
  const [nativeZoom, setNativeZoom] = useState(100);
  const [nativeReloadTick, setNativeReloadTick] = useState(0);

  const [rendererState, setRendererState] = useState<{
    format: ViewerFormat | null;
    plugin: RendererPlugin | null;
    error: string | null;
  }>({
    format: null,
    plugin: null,
    error: null,
  });

  const activeRenderer = !useNativePreview && rendererState.format === format ? rendererState.plugin : null;
  const rendererError = !useNativePreview && rendererState.format === format ? rendererState.error : null;

  useEffect(() => {
    if (useNativePreview) return;
    let cancelled = false;
    loadRendererForFormat(format)
      .then((plugin) => {
        if (!cancelled) {
          setRendererState({ format, plugin, error: null });
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setRendererState({
            format,
            plugin: null,
            error: err instanceof Error ? err.message : '渲染器模块加载失败',
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [format, useNativePreview]);

  useEffect(() => {
    if (!useNativePreview) return;
    let cancelled = false;
    readFileAsText(file)
      .then((text) => {
        if (!cancelled) {
          setNativeState({ file, text, loading: false, error: null });
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setNativeState({
            file,
            text: '',
            loading: false,
            error: err instanceof Error ? err.message : '文本原件读取失败',
          });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [file, useNativePreview, nativeReloadTick]);

  const nativeReady = useNativePreview && nativeState.file === file && nativeState.error === null;
  const nativeLoading = useNativePreview && nativeState.file !== file;
  const nativeError = useNativePreview && nativeState.file === file ? nativeState.error : null;

  const nativeMatches = useMemo(
    () => (nativeReady && debouncedNativeQuery ? findTextMatchIndices(nativeState.text, debouncedNativeQuery) : []),
    [nativeReady, nativeState.text, debouncedNativeQuery],
  );

  const viewerOptions = useMemo<ViewerOptions | null>(() => {
    if (!activeRenderer) return null;
    return {
      renderers: [activeRenderer],
      autoRenderers: false,
      theme: 'light',
      locale: 'zh-CN',
      toolbar: false,
      search: true,
      docx: {
        worker: true,
        awaitLayout: false,
        reviewMode: 'final',
        progressive: true,
        renderYieldEveryMs: 16,
      },
      pdf: { toolbar: false, zoomToolbar: false },
      image: { rotation: false },
    };
  }, [activeRenderer]);

  const clearPendingSearchTimer = useCallback(() => {
    if (searchDebounceRef.current !== null) {
      window.clearTimeout(searchDebounceRef.current);
      searchDebounceRef.current = null;
    }
  }, []);

  const executeSearch = useCallback(
    (rawQuery: string) => {
      const trimmed = rawQuery.trim();
      if (useNativePreview) {
        setDebouncedNativeQuery(trimmed);
        setNativeSearchIndex(trimmed ? 0 : -1);
        return;
      }
      if (trimmed) {
        void viewerRef.current?.searchDocument(trimmed);
      } else {
        void viewerRef.current?.clearDocumentSearch();
      }
    },
    [useNativePreview],
  );

  const scheduleDebouncedSearch = useCallback(
    (rawQuery: string) => {
      clearPendingSearchTimer();
      searchDebounceRef.current = window.setTimeout(() => {
        searchDebounceRef.current = null;
        executeSearch(rawQuery);
      }, SEARCH_DEBOUNCE_MS);
    },
    [clearPendingSearchTimer, executeSearch],
  );

  useEffect(() => {
    const syncFullscreen = () => {
      setFullscreen(document.fullscreenElement === stageRef.current);
    };
    document.addEventListener('fullscreenchange', syncFullscreen);
    return () => {
      document.removeEventListener('fullscreenchange', syncFullscreen);
      clearPendingSearchTimer();
      clearChunkDomHighlight();
    };
  }, [clearPendingSearchTimer]);

  useEffect(() => {
    clearChunkDomHighlight();
  }, [file]);

  // 按需注入自托管公文字体表：DOCX 通过补丁派发的 nw-docx-fonts 精确按需加载，
  // PDF/XLSX/PPTX/OFD 等不再预注入全量 12 套字体，仅在缺失回退族触发时按需注入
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
    if (supportsOnDemandOfficeFonts(file.name)) {
      observeOfficeFontFallbacks();
    }
    return undefined;
  }, [file.name]);

  useEffect(() => {
    if (searching) {
      window.requestAnimationFrame(() => searchInputRef.current?.focus());
    }
  }, [searching]);

  const effectiveReady = useNativePreview ? nativeReady : state.ready;
  const effectiveLoading = useNativePreview ? nativeLoading : (!activeRenderer && !rendererError) || state.loading;
  const effectiveError = useNativePreview
    ? nativeError
    : rendererError ?? (state.error ? (state.error instanceof Error ? state.error.message : String(state.error)) : null);

  const searchTotal = useNativePreview ? nativeMatches.length : (state.search?.total ?? 0);
  const searchIndex = useNativePreview
    ? (nativeMatches.length > 0 ? Math.min(Math.max(0, nativeSearchIndex), nativeMatches.length - 1) : -1)
    : (state.search?.currentIndex ?? -1);

  useEffect(() => {
    if (!onMetaChange) return;
    if (useNativePreview) {
      onMetaChange({
        ready: nativeReady,
        loading: nativeLoading,
        page: 1,
        zoomPercent: nativeZoom,
        canZoomIn: nativeZoom < 200,
        canZoomOut: nativeZoom > 60,
        canResetZoom: nativeZoom !== 100,
        searchTotal,
        searchIndex,
        fullscreen,
        error: nativeError,
      });
      return;
    }
    const rawPage = state.viewState?.page;
    const page = typeof rawPage === 'number' && Number.isInteger(rawPage) && rawPage >= 1 ? rawPage : undefined;
    const zoomPercent = state.zoom ? Math.round(state.zoom.scale * 100) : 100;
    onMetaChange({
      ready: state.ready,
      loading: effectiveLoading,
      page,
      zoomPercent,
      canZoomIn: state.zoom?.canZoomIn ?? false,
      canZoomOut: state.zoom?.canZoomOut ?? false,
      canResetZoom: state.zoom?.canReset ?? false,
      searchTotal,
      searchIndex,
      fullscreen,
      error: effectiveError,
    });
  }, [
    useNativePreview,
    nativeReady,
    nativeLoading,
    nativeZoom,
    nativeError,
    state,
    effectiveLoading,
    effectiveError,
    searchTotal,
    searchIndex,
    fullscreen,
    onMetaChange,
  ]);

  const stepNativeSearch = useCallback(
    (delta: number) => {
      if (nativeMatches.length === 0) return;
      setNativeSearchIndex((prev) => {
        const base = prev < 0 ? 0 : prev;
        return (base + delta + nativeMatches.length) % nativeMatches.length;
      });
    },
    [nativeMatches.length],
  );

  useEffect(() => {
    if (!useNativePreview || searchIndex < 0) return;
    const mark = stageRef.current?.querySelector<HTMLElement>(`[data-native-match-index="${searchIndex}"]`);
    if (mark && typeof mark.scrollIntoView === 'function') {
      mark.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
  }, [useNativePreview, searchIndex, debouncedNativeQuery]);

  useImperativeHandle(
    controlRef,
    () => ({
      zoomIn: () => {
        if (useNativePreview) {
          setNativeZoom((z) => Math.min(200, z + 10));
          return;
        }
        void viewerRef.current?.zoomIn();
      },
      zoomOut: () => {
        if (useNativePreview) {
          setNativeZoom((z) => Math.max(60, z - 10));
          return;
        }
        void viewerRef.current?.zoomOut();
      },
      resetZoom: () => {
        if (useNativePreview) {
          setNativeZoom(100);
          return;
        }
        void viewerRef.current?.resetZoom();
      },
      goToPage: (page: number) => {
        if (useNativePreview) {
          nativeScrollRef.current?.scrollTo({ top: 0, behavior: 'smooth' });
          return;
        }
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
            clearPendingSearchTimer();
            if (useNativePreview) {
              setDebouncedNativeQuery('');
              setNativeSearchIndex(-1);
            } else {
              void viewerRef.current?.clearDocumentSearch();
            }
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
        if (useNativePreview) {
          setNativeReloadTick((n) => n + 1);
          return;
        }
        void viewerRef.current?.reload();
      },
    }),
    [useNativePreview, clearPendingSearchTimer],
  );

  // 响应右侧切片 / 大纲点击：跳转页码 + Shadow DOM / 原生文本全量切片精确高亮
  useEffect(() => {
    if (!effectiveReady || !jumpRequest || jumpRequest.tick <= 0) return;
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
        } else if (!hasMatched && !useNativePreview && viewerRef.current) {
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
  }, [effectiveReady, jumpRequest, format, useNativePreview]);

  const renderedNativeContent = useMemo(() => {
    if (!nativeReady) return null;
    const text = nativeState.text;
    const qLen = debouncedNativeQuery.length;
    if (!qLen || nativeMatches.length === 0) {
      return text;
    }
    const parts: Array<string | { key: number; value: string; active: boolean }> = [];
    let cursor = 0;
    for (let i = 0; i < nativeMatches.length; i += 1) {
      const start = nativeMatches[i];
      if (start > cursor) {
        parts.push(text.slice(cursor, start));
      }
      parts.push({ key: i, value: text.slice(start, start + qLen), active: i === searchIndex });
      cursor = start + qLen;
    }
    if (cursor < text.length) {
      parts.push(text.slice(cursor));
    }
    return parts.map((part, idx) =>
      typeof part === 'string' ? (
        part
      ) : (
        <mark
          key={idx}
          data-native-match-index={part.key}
          className={part.active ? 'bg-nw-accent/30 text-nw-ink rounded-[2px]' : 'bg-semantic-warning-bg text-nw-ink rounded-[2px]'}
        >
          {part.value}
        </mark>
      ),
    );
  }, [nativeReady, nativeState.text, debouncedNativeQuery, nativeMatches, searchIndex]);

  const closeSearch = () => {
    clearPendingSearchTimer();
    if (useNativePreview) {
      setDebouncedNativeQuery('');
      setNativeSearchIndex(-1);
    } else {
      void viewerRef.current?.clearDocumentSearch();
    }
    setSearchQuery('');
    setSearching(false);
  };

  return (
    <div ref={stageRef} className="relative flex-1 min-h-0 w-full h-full bg-page-bg overflow-hidden">
      {useNativePreview ? (
        <div
          ref={nativeScrollRef}
          className="w-full h-full overflow-auto scrollbar-thin p-4 sm:p-6 flex justify-center"
        >
          <div
            style={{ fontSize: `${Math.round((13 * nativeZoom) / 100)}px` }}
            className="w-full max-w-[820px] min-h-full bg-canvas border border-border-control rounded-[8px] shadow-[0_6px_24px_rgba(16,31,69,0.06)] p-5 sm:p-8"
          >
            <pre className="m-0 font-sans leading-[1.75] text-nw-ink whitespace-pre-wrap break-words">
              {renderedNativeContent}
            </pre>
          </div>
        </div>
      ) : viewerOptions ? (
        <FileViewer
          ref={viewerRef}
          className="w-full h-full"
          file={file}
          options={viewerOptions}
          onStateChange={onStateChange}
        />
      ) : null}

      {effectiveLoading && !effectiveReady && effectiveError === null && (
        <div
          data-viewer-overlay="true"
          className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-2 bg-page-bg/85 backdrop-blur-[1px]"
        >
          <span className="text-[13px] font-medium text-nw-ink">
            {useNativePreview ? '正在读取纯文本/Markdown 原件...' : '正在使用 File Viewer 渲染原件 DOM...'}
          </span>
          <span className="text-[11px] text-nw-muted">{file.name}</span>
        </div>
      )}

      {effectiveError !== null && (
        <div
          data-viewer-overlay="true"
          className="absolute inset-0 z-10 flex flex-col items-center justify-center gap-3 bg-page-bg p-6 text-center"
        >
          <AlertTriangle className="w-7 h-7 text-semantic-warning-ink" strokeWidth={1.75} />
          <div className="flex flex-col gap-1">
            <span className="text-[14px] font-semibold text-nw-ink">原件渲染失败</span>
            <span className="text-[12px] text-nw-muted max-w-[360px]">
              {effectiveError || '可点击重试，或切换至「解析结构」查看正文与切片'}
            </span>
          </div>
          <div className="flex items-center gap-2">
            <AppButton
              variant="outline"
              size="sm"
              onClick={() => {
                if (onRetry) onRetry();
                else if (useNativePreview) setNativeReloadTick((n) => n + 1);
                else void viewerRef.current?.reload();
              }}
            >
              <RefreshCw className="w-3.5 h-3.5 mr-1" />
              重新加载
            </AppButton>
          </div>
        </div>
      )}

      {searching && effectiveReady && (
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
            onCompositionStart={() => {
              isComposingRef.current = true;
              clearPendingSearchTimer();
            }}
            onCompositionEnd={(e) => {
              isComposingRef.current = false;
              const q = e.currentTarget.value;
              setSearchQuery(q);
              scheduleDebouncedSearch(q);
            }}
            onChange={(e) => {
              const q = e.target.value;
              setSearchQuery(q);
              const nativeEvt = e.nativeEvent as InputEvent | undefined;
              if (isComposingRef.current || nativeEvt?.isComposing) {
                clearPendingSearchTimer();
                return;
              }
              scheduleDebouncedSearch(q);
            }}
            onKeyDown={(e) => {
              if (isComposingRef.current || e.nativeEvent.isComposing) return;
              if (e.key === 'Enter') {
                if (useNativePreview) {
                  stepNativeSearch(e.shiftKey ? -1 : 1);
                } else if (e.shiftKey) {
                  void viewerRef.current?.previousSearchResult();
                } else {
                  void viewerRef.current?.nextSearchResult();
                }
              } else if (e.key === 'Escape') {
                closeSearch();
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
            onClick={() => {
              if (useNativePreview) stepNativeSearch(-1);
              else void viewerRef.current?.previousSearchResult();
            }}
            aria-label="上一个匹配"
            className="w-6 h-6 inline-flex items-center justify-center rounded-[5px] text-nw-body disabled:opacity-40 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle"
          >
            <ChevronUp className="w-3.5 h-3.5" strokeWidth={1.75} />
          </button>
          <button
            type="button"
            disabled={!searchTotal}
            onClick={() => {
              if (useNativePreview) stepNativeSearch(1);
              else void viewerRef.current?.nextSearchResult();
            }}
            aria-label="下一个匹配"
            className="w-6 h-6 inline-flex items-center justify-center rounded-[5px] text-nw-body disabled:opacity-40 [@media(hover:hover)_and_(pointer:fine)]:hover:bg-surface-subtle"
          >
            <ChevronDown className="w-3.5 h-3.5" strokeWidth={1.75} />
          </button>
          <button
            type="button"
            onClick={closeSearch}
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
